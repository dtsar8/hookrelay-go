// End-to-end integration test against a real Postgres (DATABASE_URL).
// Without DATABASE_URL the test skips. Flow mirrors the Rust reference:
// deliver with valid HMAC -> idempotent replay is a no-op -> 500s exhaust
// retries -> DLQ -> replay -> delivered; double replay conflicts.
package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type recordedReq struct {
	body   []byte
	header http.Header
}

type mockReceiver struct {
	mu     sync.Mutex
	reqs   []recordedReq
	status atomic.Int32
}

func (m *mockReceiver) handler(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	m.mu.Lock()
	m.reqs = append(m.reqs, recordedReq{body: body, header: r.Header.Clone()})
	m.mu.Unlock()
	w.WriteHeader(int(m.status.Load()))
}

func (m *mockReceiver) countFor(eventID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, r := range m.reqs {
		if r.header.Get("X-Event-Id") == eventID {
			n++
		}
	}
	return n
}

type eventDetail struct {
	ID         string `json:"id"`
	Deliveries []struct {
		Status       string `json:"status"`
		AttemptCount int    `json:"attempt_count"`
		Attempts     []struct {
			ResponseCode *int `json:"response_code"`
		} `json:"attempts"`
	} `json:"deliveries"`
}

func waitStatus(t *testing.T, base, eventID, want string) eventDetail {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := http.Get(base + "/events/" + eventID)
		if err != nil {
			t.Fatalf("GET event: %v", err)
		}
		var d eventDetail
		_ = json.NewDecoder(resp.Body).Decode(&d)
		resp.Body.Close()
		if len(d.Deliveries) > 0 {
			if d.Deliveries[0].Status == want {
				return d
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting %q, last %q", want, d.Deliveries[0].Status)
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func postJSON(t *testing.T, url string, payload string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(payload))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	var m map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&m)
	return resp.StatusCode, m
}

func getJSON(t *testing.T, url string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	var m map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&m)
	return resp.StatusCode, m
}

func TestFullDeliveryFlow(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set (integration needs a real Postgres, e.g. a created hookrelay_go_test database)")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := runMigrations(db); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`TRUNCATE attempts,dlq,deliveries,events,endpoints RESTART IDENTITY CASCADE`); err != nil {
		t.Fatal(err)
	}

	cfg := &Config{
		DatabaseURL: dsn, Workers: 1,
		PollInterval: 20 * time.Millisecond, RequestTimeout: 2 * time.Second,
		AllowPrivate: true, MaxPayloadBytes: 1 << 20,
		RetryDelays: []time.Duration{20 * time.Millisecond, 50 * time.Millisecond},
	}
	app := &App{store: &Store{db: db}, cfg: cfg, metrics: NewMetrics(), httpClient: newHTTPClient(cfg), limiter: NewRateLimiter()}
	go app.runWorker(0)
	apiSrv := httptest.NewServer(app.routes())
	defer apiSrv.Close()
	base := apiSrv.URL

	mock := &mockReceiver{}
	mock.status.Store(200)
	recvSrv := httptest.NewServer(http.HandlerFunc(mock.handler))
	defer recvSrv.Close()
	hookURL := recvSrv.URL + "/hook"

	// 1) endpoint
	code, ep := postJSON(t, base+"/endpoints", fmt.Sprintf(`{"url":%q,"secret":"test-secret-123"}`, hookURL))
	if code != 201 || ep["secret"] != "test-secret-123" {
		t.Fatalf("create endpoint: code=%d body=%v", code, ep)
	}
	epID := ep["id"].(string)

	// 2) event -> delivered with valid signature
	code, ev := postJSON(t, base+"/events", fmt.Sprintf(
		`{"type":"user.created","payload":{"hello":"world"},"idempotency_key":"evt-1","endpoint_ids":[%q]}`, epID))
	if code != 201 {
		t.Fatalf("create event: code=%d", code)
	}
	evID := ev["id"].(string)
	waitStatus(t, base, evID, StatusDelivered)

	mock.mu.Lock()
	if len(mock.reqs) != 1 {
		t.Fatalf("mock requests = %d, want 1", len(mock.reqs))
	}
	r0 := mock.reqs[0]
	mock.mu.Unlock()
	ts := r0.header.Get("X-Timestamp")
	wantSig := "v1=" + Sign("test-secret-123", ts, r0.body)
	if r0.header.Get("X-Signature") != wantSig {
		t.Fatalf("signature mismatch: %s vs %s", r0.header.Get("X-Signature"), wantSig)
	}
	// Postgres jsonb normalizes whitespace; compare payload semantically.
	var payload map[string]any
	if err := json.Unmarshal(r0.body, &payload); err != nil || payload["hello"] != "world" {
		t.Fatalf("unexpected body %s (err=%v)", r0.body, err)
	}

	// 3) idempotent replay: same id, no second delivery
	code, dup := postJSON(t, base+"/events", fmt.Sprintf(
		`{"type":"user.created","payload":{"hello":"world"},"idempotency_key":"evt-1","endpoint_ids":[%q]}`, epID))
	if code != 200 || dup["id"] != evID {
		t.Fatalf("idempotent replay: code=%d id=%v", code, dup["id"])
	}
	time.Sleep(300 * time.Millisecond)
	if mock.countFor(evID) != 1 {
		t.Fatalf("duplicate delivered again: %d", mock.countFor(evID))
	}

	// 4) receiver 500 -> 3 tries -> DLQ -> replay -> delivered
	mock.status.Store(500)
	code, ep2 := postJSON(t, base+"/endpoints", fmt.Sprintf(`{"url":%q,"secret":"test-secret-456"}`, hookURL))
	if code != 201 {
		t.Fatalf("create endpoint2: code=%d", code)
	}
	ep2ID := ep2["id"].(string)
	code, ev2 := postJSON(t, base+"/events", fmt.Sprintf(
		`{"type":"user.deleted","payload":{"id":7},"endpoint_ids":[%q]}`, ep2ID))
	if code != 201 {
		t.Fatalf("create event2: code=%d", code)
	}
	ev2ID := ev2["id"].(string)
	detail := waitStatus(t, base, ev2ID, StatusDLQ)
	if detail.Deliveries[0].AttemptCount != 3 {
		t.Fatalf("attempt_count=%d want 3", detail.Deliveries[0].AttemptCount)
	}
	if mock.countFor(ev2ID) != 3 {
		t.Fatalf("mock tries=%d want 3", mock.countFor(ev2ID))
	}

	_, dlqAny := getJSON(t, base+"/dlq")
	// GET /dlq returns an array; getJSON decodes into map, so re-fetch raw:
	resp, _ := http.Get(base + "/dlq")
	var dlqList []map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&dlqList)
	resp.Body.Close()
	_ = dlqAny
	if len(dlqList) != 1 {
		t.Fatalf("dlq entries=%d want 1", len(dlqList))
	}
	dlqID := dlqList[0]["id"].(string)

	mock.status.Store(200)
	code, replayed := postJSON(t, base+"/dlq/"+dlqID+"/replay", "")
	if code != 200 || replayed["status"] != StatusPending {
		t.Fatalf("replay: code=%d body=%v", code, replayed)
	}
	waitStatus(t, base, ev2ID, StatusDelivered)
	if mock.countFor(ev2ID) != 4 {
		t.Fatalf("after replay tries=%d want 4", mock.countFor(ev2ID))
	}
	code, _ = postJSON(t, base+"/dlq/"+dlqID+"/replay", "")
	if code != 409 {
		t.Fatalf("double replay code=%d want 409", code)
	}

	// 5) metrics
	resp, _ = http.Get(base + "/metrics")
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), "webhook_delivery_total") || !strings.Contains(string(body), ep2ID) {
		t.Fatalf("metrics missing endpoint counter:\n%s", body)
	}
}
