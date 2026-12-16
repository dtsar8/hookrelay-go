// hookrelay (Go implementation): config, migrations, HTTP server.
// Delivery workers run in goroutines (worker.go), one claim each per loop.
package main

import (
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

type Config struct {
	DatabaseURL     string
	BindAddr        string
	Workers         int
	PollInterval    time.Duration
	RequestTimeout  time.Duration
	AllowPrivate    bool
	APIKey          string
	MaxPayloadBytes int
	RetryDelays     []time.Duration
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envBool(key string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(key))) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

func envInt(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return v
	}
	return def
}

func loadConfig() *Config {
	return &Config{
		DatabaseURL:     envOr("DATABASE_URL", "postgres://rusthook:rusthook@localhost:5432/rusthook"),
		BindAddr:        envOr("BIND_ADDR", "0.0.0.0:8080"),
		Workers:         envInt("WORKERS", 10),
		PollInterval:    time.Duration(envInt("POLL_INTERVAL_MS", 500)) * time.Millisecond,
		RequestTimeout:  time.Duration(envInt("REQUEST_TIMEOUT_SECS", 10)) * time.Second,
		AllowPrivate:    envBool("ALLOW_PRIVATE_ENDPOINTS"),
		APIKey:          os.Getenv("API_KEY"),
		MaxPayloadBytes: envInt("MAX_PAYLOAD_BYTES", 262144),
		RetryDelays:     DefaultRetryDelays,
	}
}

func (c *Config) MaxAttempts() int { return len(c.RetryDelays) + 1 }

func runMigrations(db *sql.DB) error {
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS hookrelay_migrations (name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for _, name := range names {
		var count int
		if err := db.QueryRow(`SELECT count(*) FROM hookrelay_migrations WHERE name=$1`, name).Scan(&count); err != nil {
			return err
		}
		if count > 0 {
			continue
		}
		content, err := migrationsFS.ReadFile("migrations/" + name)
		if err != nil {
			return err
		}
		if _, err := db.Exec(string(content)); err != nil {
			return fmt.Errorf("migration %s: %w", name, err)
		}
		if _, err := db.Exec(`INSERT INTO hookrelay_migrations (name) VALUES ($1)`, name); err != nil {
			return err
		}
	}
	return nil
}

func openDB(dsn string) (*sql.DB, error) {
	var lastErr error
	for attempt := 1; attempt <= 30; attempt++ {
		db, err := sql.Open("pgx", dsn)
		if err == nil {
			db.SetMaxOpenConns(20)
			if err = db.Ping(); err == nil {
				return db, nil
			}
		}
		lastErr = err
		log.Printf("database not ready (attempt %d): %v", attempt, err)
		time.Sleep(2 * time.Second)
	}
	return nil, fmt.Errorf("cannot connect to database after retries: %w", lastErr)
}

func newHTTPClient(cfg *Config) *http.Client {
	return &http.Client{
		Timeout: cfg.RequestTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 3 {
				return fmt.Errorf("too many redirects")
			}
			if !cfg.AllowPrivate && HostBlocked(req.URL.Hostname()) {
				return fmt.Errorf("redirect to blocked host %q", req.URL.Hostname())
			}
			return nil
		},
	}
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	cfg := loadConfig()
	if cfg.APIKey == "" {
		log.Println("WARNING: API_KEY not set: API is open")
	}
	if cfg.AllowPrivate {
		log.Println("WARNING: ALLOW_PRIVATE_ENDPOINTS=1: SSRF protection disabled (local dev only)")
	}
	db, err := openDB(cfg.DatabaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	if err := runMigrations(db); err != nil {
		log.Fatal(err)
	}
	log.Println("database migrated")

	app := &App{store: &Store{db: db}, cfg: cfg, metrics: NewMetrics(), httpClient: newHTTPClient(cfg), limiter: NewRateLimiter()}
	for i := 0; i < cfg.Workers; i++ {
		go app.runWorker(i)
	}
	srv := &http.Server{Addr: cfg.BindAddr, Handler: app.routes()}
	log.Printf("hookrelay-go listening on %s (workers=%d)", cfg.BindAddr, cfg.Workers)
	log.Fatal(srv.ListenAndServe())
}
