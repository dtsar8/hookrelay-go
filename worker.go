// Delivery workers: poll Postgres for due deliveries, POST with HMAC,
// record the attempt, then retry / DLQ per policy.
// Delivery is at-least-once: receivers dedupe on X-Event-Id.
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

// RateLimiter: per-endpoint fixed window (in-memory; single-process assumption).
type RateLimiter struct {
	mu   sync.Mutex
	hits map[string][]time.Time
}

func NewRateLimiter() *RateLimiter {
	return &RateLimiter{hits: map[string][]time.Time{}}
}

func (l *RateLimiter) TryAcquire(endpointID string, perMin int) bool {
	if perMin <= 0 {
		return true
	}
	now := time.Now()
	cutoff := now.Add(-60 * time.Second)
	l.mu.Lock()
	defer l.mu.Unlock()
	q := l.hits[endpointID]
	kept := q[:0]
	for _, t := range q {
		if !t.Before(cutoff) {
			kept = append(kept, t)
		}
	}
	if len(kept) >= perMin {
		l.hits[endpointID] = kept
		return false
	}
	l.hits[endpointID] = append(kept, now)
	return true
}

func (a *App) runWorker(id int) {
	for {
		batch, err := a.store.ClaimDeliveries(context.Background(), 1)
		if err != nil {
			log.Printf("worker %d claim failed: %v", id, err)
			time.Sleep(time.Second)
			continue
		}
		if len(batch) == 0 {
			time.Sleep(a.cfg.PollInterval)
			continue
		}
		for _, d := range batch {
			a.processDelivery(d)
		}
	}
}

func elapsedMs(started time.Time) int {
	ms := time.Since(started).Milliseconds()
	if ms > 1<<31-1 {
		return 1<<31 - 1
	}
	return int(ms)
}

func strPtr(s string) *string { return &s }

func (a *App) failOutcome(d ClaimedDelivery, o AttemptOutcome, retryable bool) {
	a.metrics.Inc(d.EndpointID, "failed")
	if delay, ok := RetryDelay(a.cfg.RetryDelays, o.AttemptNumber); retryable && ok {
		when := time.Now().Add(Jittered(delay, RandomJitterFactor()))
		if err := a.store.RecordFailure(context.Background(), o, &when, nil); err != nil {
			log.Printf("record_failure(retry) delivery=%s: %v", d.ID, err)
		}
		return
	}
	reason := ""
	if retryable {
		reason = fmt.Sprintf("max attempts exhausted (%d/%d)", o.AttemptNumber, a.cfg.MaxAttempts())
	} else {
		errStr := "unknown"
		if o.Error != nil {
			errStr = *o.Error
		}
		reason = "permanent failure: " + errStr
	}
	a.metrics.Inc(d.EndpointID, "dlq")
	log.Printf("delivery moved to DLQ delivery=%s attempt=%d reason=%s", d.ID, o.AttemptNumber, reason)
	if err := a.store.RecordFailure(context.Background(), o, nil, &reason); err != nil {
		log.Printf("record_failure(dlq) delivery=%s: %v", d.ID, err)
	}
}

func (a *App) processDelivery(d ClaimedDelivery) {
	attemptNumber := d.AttemptCount + 1
	started := time.Now()
	failFast := func(errText string, retryable bool) {
		o := AttemptOutcome{
			DeliveryID: d.ID, EventID: d.EventID, EndpointID: d.EndpointID,
			AttemptNumber: attemptNumber, Error: strPtr(errText), LatencyMs: elapsedMs(started),
		}
		a.failOutcome(d, o, retryable)
	}

	if !d.EndpointActive {
		_ = a.store.CancelDelivery(context.Background(), d.ID, "endpoint disabled")
		return
	}
	if _, err := ValidateEndpointURL(d.EndpointURL, a.cfg.AllowPrivate); err != nil {
		failFast(err.Error(), false)
		return
	}
	if d.RateLimitPerMin != nil && !a.limiter.TryAcquire(d.EndpointID, *d.RateLimitPerMin) {
		_ = a.store.Reschedule(context.Background(), d.ID, time.Now().Add(time.Second))
		return
	}

	body := []byte(d.Payload)
	timestamp := fmt.Sprintf("%d", time.Now().Unix())
	req, err := http.NewRequest(http.MethodPost, d.EndpointURL, bytes.NewReader(body))
	if err != nil {
		failFast(err.Error(), false)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", "v1="+Sign(d.EndpointSecret, timestamp, body))
	req.Header.Set("X-Timestamp", timestamp)
	req.Header.Set("X-Event-Id", d.EventID)
	req.Header.Set("X-Event-Type", d.EventType)
	req.Header.Set("X-Delivery-Id", d.ID)
	req.Header.Set("X-Attempt", fmt.Sprintf("%d", attemptNumber))
	if d.IdempotencyKey != nil {
		req.Header.Set("X-Idempotency-Key", *d.IdempotencyKey)
	}

	resp, err := a.httpClient.Do(req)
	if err != nil {
		// Transport errors (DNS/connect/timeout, redirect policy) are retryable.
		failFast("transport error: "+err.Error(), true)
		return
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	excerpt := strings.Map(func(r rune) rune { return r }, string(raw))
	if len([]rune(excerpt)) > 1024 {
		excerpt = string([]rune(excerpt)[:1024])
	}
	code := resp.StatusCode
	o := AttemptOutcome{
		DeliveryID: d.ID, EventID: d.EventID, EndpointID: d.EndpointID,
		AttemptNumber: attemptNumber, ResponseCode: &code, LatencyMs: elapsedMs(started),
	}
	if excerpt != "" {
		o.ResponseExcerpt = &excerpt
	}
	a.metrics.Observe(time.Since(started))
	if IsSuccess(code) {
		a.metrics.Inc(d.EndpointID, "delivered")
		if err := a.store.RecordSuccess(context.Background(), o); err != nil {
			log.Printf("record_success delivery=%s: %v (will redeliver)", d.ID, err)
		} else {
			log.Printf("delivered delivery=%s attempt=%d code=%d", d.ID, attemptNumber, code)
		}
		return
	}
	o.Error = strPtr(fmt.Sprintf("HTTP %d", code))
	a.failOutcome(d, o, IsRetryableStatus(code))
}
