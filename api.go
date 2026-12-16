// HTTP API: REST handlers, auth middleware, SSE stream, /metrics.
package main

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type App struct {
	store      *Store
	cfg        *Config
	metrics    *Metrics
	httpClient *http.Client
	limiter    *RateLimiter
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]string{"code": code, "message": msg},
	})
}

func writeInternal(w http.ResponseWriter, err error) {
	log.Printf("internal error: %v", err)
	writeErr(w, http.StatusInternalServerError, "internal", "internal error")
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any, maxBytes int64) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		writeErr(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error())
		return false
	}
	return true
}

func clampPage(r *http.Request) (int, int) {
	limit, offset := 50, 0
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			limit = n
		}
	}
	if v := r.URL.Query().Get("offset"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			offset = n
		}
	}
	if limit < 1 {
		limit = 1
	}
	if limit > 200 {
		limit = 200
	}
	if offset < 0 {
		offset = 0
	}
	return limit, offset
}

// --- DTOs ---

type endpointResp struct {
	ID              string    `json:"id"`
	URL             string    `json:"url"`
	Description     *string   `json:"description,omitempty"`
	Active          bool      `json:"active"`
	RateLimitPerMin *int      `json:"rate_limit_per_min"`
	CreatedAt       time.Time `json:"created_at"`
	Secret          *string   `json:"secret,omitempty"`
}

func epResp(e Endpoint, secret *string) endpointResp {
	return endpointResp{e.ID, e.URL, e.Description, e.Active, e.RateLimitPerMin, e.CreatedAt, secret}
}

type deliveryResp struct {
	ID            string    `json:"id"`
	EndpointID    string    `json:"endpoint_id"`
	Status        string    `json:"status"`
	AttemptCount  int       `json:"attempt_count"`
	NextAttemptAt time.Time `json:"next_attempt_at"`
	LastError     *string   `json:"last_error"`
	Attempts      []Attempt `json:"attempts,omitempty"`
}

func delResp(d Delivery) deliveryResp {
	return deliveryResp{d.ID, d.EndpointID, d.Status, d.AttemptCount, d.NextAttemptAt, d.LastError, nil}
}

type eventResp struct {
	ID             string          `json:"id"`
	EventType      string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey *string         `json:"idempotency_key"`
	CreatedAt      time.Time       `json:"created_at"`
	Deliveries     []deliveryResp  `json:"deliveries,omitempty"`
}

func evResp(e Event, deliveries []deliveryResp) eventResp {
	return eventResp{e.ID, e.EventType, e.Payload, e.IdempotencyKey, e.CreatedAt, deliveries}
}

// --- Meta ---

func (a *App) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]string{"status": "ok"})
}

func (a *App) root(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{
		"name": "hookrelay", "implementation": "go",
		"endpoints": []string{"/events", "/endpoints", "/dlq", "/health", "/metrics"},
	})
}

func (a *App) metricsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprint(w, a.metrics.Render())
}

func (a *App) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if a.cfg.APIKey == "" {
			next(w, r)
			return
		}
		provided := ""
		if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
			provided = strings.TrimPrefix(h, "Bearer ")
		} else if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "bearer ") {
			provided = strings.TrimPrefix(h, "bearer ")
		} else {
			provided = r.Header.Get("X-Api-Key")
		}
		if subtle.ConstantTimeCompare([]byte(provided), []byte(a.cfg.APIKey)) != 1 {
			writeErr(w, http.StatusUnauthorized, "unauthorized", "missing or invalid API key")
			return
		}
		next(w, r)
	}
}

func (a *App) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", a.health)
	mux.HandleFunc("GET /metrics", a.metricsHandler)
	mux.HandleFunc("GET /", a.root)
	mux.HandleFunc("POST /endpoints", a.withAuth(a.createEndpoint))
	mux.HandleFunc("GET /endpoints", a.withAuth(a.listEndpoints))
	mux.HandleFunc("GET /endpoints/{id}", a.withAuth(a.getEndpoint))
	mux.HandleFunc("DELETE /endpoints/{id}", a.withAuth(a.deleteEndpoint))
	mux.HandleFunc("PATCH /endpoints/{id}", a.withAuth(a.patchEndpoint))
	mux.HandleFunc("POST /events", a.withAuth(a.createEvent))
	mux.HandleFunc("GET /events", a.withAuth(a.listEvents))
	mux.HandleFunc("GET /events/{id}", a.withAuth(a.getEvent))
	mux.HandleFunc("GET /events/{id}/attempts", a.withAuth(a.eventAttemptsSSE))
	mux.HandleFunc("GET /dlq", a.withAuth(a.listDLQ))
	mux.HandleFunc("POST /dlq/{id}/replay", a.withAuth(a.replayDLQ))
	mux.HandleFunc("DELETE /dlq/{id}", a.withAuth(a.purgeDLQ))
	return mux
}

// --- Endpoints ---

type createEndpointReq struct {
	URL             string  `json:"url"`
	Secret          *string `json:"secret"`
	Description     *string `json:"description"`
	RateLimitPerMin *int    `json:"rate_limit_per_min"`
}

func (a *App) createEndpoint(w http.ResponseWriter, r *http.Request) {
	var req createEndpointReq
	if !decodeJSON(w, r, &req, 1<<20) {
		return
	}
	if _, err := ValidateEndpointURL(req.URL, a.cfg.AllowPrivate); err != nil {
		writeErr(w, 400, "bad_request", err.Error())
		return
	}
	if req.Secret != nil && len(*req.Secret) < 8 {
		writeErr(w, 400, "bad_request", "secret must be at least 8 characters")
		return
	}
	if req.RateLimitPerMin != nil && *req.RateLimitPerMin <= 0 {
		writeErr(w, 400, "bad_request", "rate_limit_per_min must be positive")
		return
	}
	secret := GenerateSecret()
	if req.Secret != nil {
		secret = *req.Secret
	}
	ep, err := a.store.CreateEndpoint(r.Context(), req.URL, secret, req.Description, req.RateLimitPerMin)
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, epResp(ep, &secret))
}

func (a *App) listEndpoints(w http.ResponseWriter, r *http.Request) {
	rows, err := a.store.ListEndpoints(r.Context())
	if err != nil {
		writeInternal(w, err)
		return
	}
	out := make([]endpointResp, 0, len(rows))
	for i := range rows {
		out = append(out, epResp(rows[i], nil))
	}
	writeJSON(w, 200, out)
}

func (a *App) getEndpoint(w http.ResponseWriter, r *http.Request) {
	ep, err := a.store.GetEndpoint(r.Context(), r.PathValue("id"))
	if errors.Is(err, ErrNotFound) {
		writeErr(w, 404, "not_found", "endpoint not found")
		return
	}
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, 200, epResp(ep, nil))
}

func (a *App) deleteEndpoint(w http.ResponseWriter, r *http.Request) {
	f := false
	ep, err := a.store.UpdateEndpoint(r.Context(), r.PathValue("id"), &f, nil)
	if errors.Is(err, ErrNotFound) {
		writeErr(w, 404, "not_found", "endpoint not found")
		return
	}
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, 200, epResp(ep, nil))
}

func (a *App) patchEndpoint(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Active *bool   `json:"active"`
		URL    *string `json:"url"`
	}
	if !decodeJSON(w, r, &req, 1<<20) {
		return
	}
	if req.Active == nil && req.URL == nil {
		writeErr(w, 400, "bad_request", "nothing to update: send active and/or url")
		return
	}
	if req.URL != nil {
		if _, err := ValidateEndpointURL(*req.URL, a.cfg.AllowPrivate); err != nil {
			writeErr(w, 400, "bad_request", err.Error())
			return
		}
	}
	ep, err := a.store.UpdateEndpoint(r.Context(), r.PathValue("id"), req.Active, req.URL)
	if errors.Is(err, ErrNotFound) {
		writeErr(w, 404, "not_found", "endpoint not found")
		return
	}
	if err != nil {
		writeInternal(w, err)
		return
	}
	writeJSON(w, 200, epResp(ep, nil))
}

// --- Events ---

type createEventReq struct {
	EventType      string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	EndpointIDs    []string        `json:"endpoint_ids"`
	IdempotencyKey *string         `json:"idempotency_key"`
}

func (a *App) createEvent(w http.ResponseWriter, r *http.Request) {
	var req createEventReq
	if !decodeJSON(w, r, &req, int64(a.cfg.MaxPayloadBytes)+1024*1024) {
		return
	}
	eventType := strings.TrimSpace(req.EventType)
	if eventType == "" || len(eventType) > 128 {
		writeErr(w, 400, "bad_request", "type must be 1..128 characters")
		return
	}
	if req.Payload == nil {
		writeErr(w, 400, "bad_request", "payload is required")
		return
	}
	var idemKey *string
	if h := strings.TrimSpace(r.Header.Get("Idempotency-Key")); h != "" {
		idemKey = &h
	} else if req.IdempotencyKey != nil && strings.TrimSpace(*req.IdempotencyKey) != "" {
		v := strings.TrimSpace(*req.IdempotencyKey)
		idemKey = &v
	}

	var endpointIDs []string
	if len(req.EndpointIDs) > 0 {
		seen := map[string]bool{}
		for _, id := range req.EndpointIDs {
			if seen[id] {
				continue
			}
			seen[id] = true
			ep, err := a.store.GetEndpoint(r.Context(), id)
			if errors.Is(err, ErrNotFound) {
				writeErr(w, 400, "bad_request", fmt.Sprintf("unknown endpoint %s", id))
				return
			}
			if err != nil {
				writeInternal(w, err)
				return
			}
			if !ep.Active {
				writeErr(w, 400, "bad_request", fmt.Sprintf("endpoint %s is inactive", id))
				return
			}
			endpointIDs = append(endpointIDs, id)
		}
	} else {
		rows, err := a.store.ListEndpoints(r.Context())
		if err != nil {
			writeInternal(w, err)
			return
		}
		for _, ep := range rows {
			if ep.Active {
				endpointIDs = append(endpointIDs, ep.ID)
			}
		}
	}
	if len(endpointIDs) == 0 {
		writeErr(w, 400, "bad_request", "no target endpoints: register an endpoint first (POST /endpoints)")
		return
	}

	ev, deliveries, replay, err := a.store.CreateEventWithDeliveries(r.Context(), eventType, req.Payload, idemKey, endpointIDs)
	if err != nil {
		// MaxBytesError surfaces as decode error above; payload cap also enforced here by size.
		writeInternal(w, err)
		return
	}
	dresps := make([]deliveryResp, 0, len(deliveries))
	for _, d := range deliveries {
		dresps = append(dresps, delResp(d))
	}
	if replay {
		w.Header().Set("Idempotency-Replayed", "true")
		writeJSON(w, 200, evResp(ev, dresps))
		return
	}
	writeJSON(w, http.StatusCreated, evResp(ev, dresps))
}

func (a *App) listEvents(w http.ResponseWriter, r *http.Request) {
	limit, offset := clampPage(r)
	rows, err := a.store.ListEvents(r.Context(), limit, offset)
	if err != nil {
		writeInternal(w, err)
		return
	}
	out := make([]eventResp, 0, len(rows))
	for _, e := range rows {
		out = append(out, evResp(e, nil))
	}
	writeJSON(w, 200, out)
}

func (a *App) getEvent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ev, err := a.store.GetEvent(r.Context(), id)
	if errors.Is(err, ErrNotFound) {
		writeErr(w, 404, "not_found", "event not found")
		return
	}
	if err != nil {
		writeInternal(w, err)
		return
	}
	deliveries, err := a.store.DeliveriesForEvent(r.Context(), id)
	if err != nil {
		writeInternal(w, err)
		return
	}
	attempts, err := a.store.AttemptsForEvent(r.Context(), id)
	if err != nil {
		writeInternal(w, err)
		return
	}
	byDelivery := map[string][]Attempt{}
	for _, at := range attempts {
		byDelivery[at.DeliveryID] = append(byDelivery[at.DeliveryID], at)
	}
	dresps := make([]deliveryResp, 0, len(deliveries))
	for _, d := range deliveries {
		dr := delResp(d)
		dr.Attempts = byDelivery[d.ID]
		dresps = append(dresps, dr)
	}
	writeJSON(w, 200, evResp(ev, dresps))
}

// eventAttemptsSSE streams new attempts as they appear (polling), then a
// final "done" frame once every delivery is terminal. Mirrors the Rust impl.
func (a *App) eventAttemptsSSE(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := a.store.GetEvent(r.Context(), id); errors.Is(err, ErrNotFound) {
		writeErr(w, 404, "not_found", "event not found")
		return
	} else if err != nil {
		writeInternal(w, err)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, 500, "internal", "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	interval := a.cfg.PollInterval
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	sent := map[string]bool{}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		attempts, _ := a.store.AttemptsForEvent(r.Context(), id)
		for _, at := range attempts {
			if !sent[at.ID] {
				sent[at.ID] = true
				data, _ := json.Marshal(at)
				fmt.Fprintf(w, "event: attempt\ndata: %s\n\n", data)
				flusher.Flush()
			}
		}
		deliveries, _ := a.store.DeliveriesForEvent(r.Context(), id)
		allTerminal := len(deliveries) > 0
		for _, d := range deliveries {
			if !IsTerminal(d.Status) {
				allTerminal = false
			}
		}
		if allTerminal {
			summary := make([]map[string]any, 0, len(deliveries))
			for _, d := range deliveries {
				summary = append(summary, map[string]any{
					"delivery_id": d.ID, "endpoint_id": d.EndpointID,
					"status": d.Status, "attempt_count": d.AttemptCount,
				})
			}
			data, _ := json.Marshal(summary)
			fmt.Fprintf(w, "event: done\ndata: %s\n\n", data)
			flusher.Flush()
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
		}
	}
}

// --- DLQ ---

func (a *App) listDLQ(w http.ResponseWriter, r *http.Request) {
	includeReplayed, _ := strconv.ParseBool(r.URL.Query().Get("include_replayed"))
	limit, _ := clampPage(r)
	rows, err := a.store.ListDLQ(r.Context(), includeReplayed, limit)
	if err != nil {
		writeInternal(w, err)
		return
	}
	if rows == nil {
		rows = []DLQEntry{}
	}
	writeJSON(w, 200, rows)
}

func (a *App) replayDLQ(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	deliveryID, code, err := a.store.ReplayDLQ(r.Context(), id)
	if err != nil {
		writeInternal(w, err)
		return
	}
	switch code {
	case ReplayOK:
		writeJSON(w, 200, map[string]any{"dlq_id": id, "delivery_id": deliveryID, "status": StatusPending})
	case ReplayAlready:
		writeErr(w, 409, "conflict", "DLQ entry already replayed")
	default:
		writeErr(w, 404, "not_found", "DLQ entry not found")
	}
}

func (a *App) purgeDLQ(w http.ResponseWriter, r *http.Request) {
	code, err := a.store.PurgeDLQ(r.Context(), r.PathValue("id"))
	if err != nil {
		writeInternal(w, err)
		return
	}
	switch code {
	case ReplayOK:
		w.WriteHeader(http.StatusNoContent)
	case ReplayAlready:
		writeErr(w, 409, "conflict", "DLQ entry already replayed")
	default:
		writeErr(w, 404, "not_found", "DLQ entry not found")
	}
}
