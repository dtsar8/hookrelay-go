// hookrelay (Go implementation) — skeleton.
// Later stages add: domain (retry/HMAC/SSRF) -> store+api -> worker -> tests/deploy.
package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
)

func main() {
	addr := os.Getenv("BIND_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"status":"ok"}`)
	})
	log.Printf("hookrelay-go skeleton listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
