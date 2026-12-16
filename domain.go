// Pure domain logic: delivery state machine, retry policy, response
// classification, HMAC signing, SSRF validation. No DB/HTTP I/O here
// (except DNS lookup in ValidateEndpointURL), so everything is unit-testable.
//
// [SDLC: Design] Same decisions as the Rust reference implementation
// (see ../docs/COMPARISON.md): 6-interval schedule = 7 attempts total;
// permanent 4xx (except 408/429) goes straight to DLQ.
package main

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"math"
	mrand "math/rand"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

// Delivery lifecycle: pending -> in_flight -> delivered
// in_flight -> retry_scheduled -> in_flight -> ... -> dlq (terminal, replayable)
const (
	StatusPending        = "pending"
	StatusInFlight       = "in_flight"
	StatusRetryScheduled = "retry_scheduled"
	StatusDelivered      = "delivered"
	StatusDLQ            = "dlq"
	StatusCancelled      = "cancelled"
	OutcomeSuccess       = "success"
	OutcomeFailed        = "failed"
)

// DefaultRetryDelays: 5s -> 5m -> 30m -> 2h -> 5h -> 10h between attempts.
var DefaultRetryDelays = []time.Duration{
	5 * time.Second,
	300 * time.Second,
	1800 * time.Second,
	7200 * time.Second,
	18000 * time.Second,
	36000 * time.Second,
}

// RetryDelay returns the wait before the next try after 1-based attempt failed.
func RetryDelay(schedule []time.Duration, attempt int) (time.Duration, bool) {
	idx := attempt - 1
	if idx < 0 || idx >= len(schedule) {
		return 0, false
	}
	return schedule[idx], true
}

// Jittered applies a factor clamped to [0.8, 1.2] (thundering-herd guard).
func Jittered(d time.Duration, factor float64) time.Duration {
	factor = math.Max(0.8, math.Min(1.2, factor))
	return time.Duration(float64(d) * factor)
}

func RandomJitterFactor() float64 { return 0.8 + mrand.Float64()*0.4 }

func IsSuccess(code int) bool { return code >= 200 && code < 300 }

// Retryable: 408, 429, 5xx. Other 4xx/3xx are permanent.
func IsRetryableStatus(code int) bool {
	return code == 408 || code == 429 || (code >= 500 && code < 600)
}

func IsTerminal(status string) bool {
	return status == StatusDelivered || status == StatusDLQ || status == StatusCancelled
}

// Sign computes hex(HMAC-SHA256(secret, "{timestamp}.{body}")) — Svix-style.
func Sign(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func Verify(secret, timestamp string, body []byte, sigHex string) bool {
	expected := Sign(secret, timestamp, body)
	return subtle.ConstantTimeCompare([]byte(expected), []byte(sigHex)) == 1
}

func GenerateSecret() string {
	var buf [32]byte
	_, _ = rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}

func addrBlocked(addr netip.Addr) bool {
	if addr.Is4In6() {
		return addrBlocked(addr.Unmap())
	}
	return addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast() ||
		addr.IsMulticast() || addr.IsUnspecified()
}

// HostBlocked is the synchronous check (literal IPs, localhost names).
func HostBlocked(host string) bool {
	h := strings.TrimSuffix(strings.ToLower(host), ".")
	if h == "localhost" || strings.HasSuffix(h, ".localhost") ||
		strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".internal") {
		return true
	}
	if addr, err := netip.ParseAddr(h); err == nil {
		return addrBlocked(addr)
	}
	return false
}

// ValidateEndpointURL: scheme, no credentials-in-URL, literal-IP and DNS
// resolution checks unless allowPrivate (local dev).
// [SDLC: Verification] Known residual risk: DNS-rebinding TOCTOU between
// this check and the HTTP client's own resolution.
func ValidateEndpointURL(raw string, allowPrivate bool) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("unsupported scheme %q (http/https only)", u.Scheme)
	}
	if u.User != nil {
		return nil, fmt.Errorf("credentials in URL are not allowed")
	}
	host := u.Hostname()
	if host == "" {
		return nil, fmt.Errorf("URL has no host")
	}
	if allowPrivate {
		return u, nil
	}
	if HostBlocked(host) {
		return nil, fmt.Errorf("host %q is not a public address (SSRF protection; set ALLOW_PRIVATE_ENDPOINTS=1 for local dev)", host)
	}
	if _, err := netip.ParseAddr(host); err != nil {
		ips, err := net.LookupIP(host)
		if err != nil {
			return nil, fmt.Errorf("cannot resolve host %q: %w", host, err)
		}
		for _, ip := range ips {
			addr, ok := netipxFromStd(ip)
			if ok && addrBlocked(addr) {
				return nil, fmt.Errorf("host %q resolves to a non-public address %s (SSRF protection)", host, ip)
			}
		}
	}
	return u, nil
}

func netipxFromStd(ip net.IP) (netip.Addr, bool) {
	addr, err := netip.ParseAddr(ip.String())
	return addr, err == nil
}
