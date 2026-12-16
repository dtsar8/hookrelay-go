package main

import (
	"testing"
	"time"
)

func TestScheduleMatchesSpec(t *testing.T) {
	want := []time.Duration{5, 300, 1800, 7200, 18000, 36000}
	for i, w := range want {
		if got := DefaultRetryDelays[i]; got != w*time.Second {
			t.Fatalf("delay[%d] = %v, want %v", i, got, w*time.Second)
		}
	}
	for n := 1; n <= 6; n++ {
		if _, ok := RetryDelay(DefaultRetryDelays, n); !ok {
			t.Fatalf("attempt %d should be retryable", n)
		}
	}
	if _, ok := RetryDelay(DefaultRetryDelays, 7); ok {
		t.Fatal("attempt 7 must exhaust the schedule (7 tries total)")
	}
}

func TestJitterStaysInBounds(t *testing.T) {
	d := 100 * time.Second
	if Jittered(d, 1.0) != d {
		t.Fatal("factor 1.0 must be identity")
	}
	if Jittered(d, 0.8) != 80*time.Second || Jittered(d, 1.2) != 120*time.Second {
		t.Fatal("bounds 0.8/1.2 violated")
	}
	if Jittered(d, 0.0) != 80*time.Second || Jittered(d, 99.0) != 120*time.Second {
		t.Fatal("out-of-range factors must clamp")
	}
}

func TestClassification(t *testing.T) {
	for _, c := range []int{200, 204, 299} {
		if !IsSuccess(c) {
			t.Fatalf("%d must be success", c)
		}
	}
	for _, c := range []int{408, 429, 500, 503} {
		if !IsRetryableStatus(c) {
			t.Fatalf("%d must be retryable", c)
		}
	}
	for _, c := range []int{200, 301, 400, 401, 404, 422} {
		if IsRetryableStatus(c) {
			t.Fatalf("%d must not be retryable", c)
		}
	}
}

func TestHMACVector(t *testing.T) {
	// Same independently computed vector as the Rust implementation (Python hmac).
	body := []byte(`{"a":1}`)
	sig := Sign("secret", "1700000000", body)
	const want = "49f24e537407743fa4a0242bb63b94b9a47ee99cbbe071ccd8a22550ae411686"
	if sig != want {
		t.Fatalf("sig = %s, want %s", sig, want)
	}
	if !Verify("secret", "1700000000", body, sig) {
		t.Fatal("verify must accept")
	}
	if Verify("wrong", "1700000000", body, sig) || Verify("secret", "1700000001", body, sig) {
		t.Fatal("verify must reject wrong secret/timestamp")
	}
}

func TestBlockedHosts(t *testing.T) {
	for _, h := range []string{
		"127.0.0.1", "10.0.0.5", "172.16.0.1", "192.168.1.1", "169.254.169.254",
		"0.0.0.0", "localhost", "api.localhost", "service.internal",
		"::1", "fe80::1", "fd00::1", "::ffff:10.0.0.1",
	} {
		if !HostBlocked(h) {
			t.Fatalf("%s must be blocked", h)
		}
	}
	for _, h := range []string{"example.com", "hooks.example.com", "93.184.216.34"} {
		if HostBlocked(h) {
			t.Fatalf("%s must not be blocked", h)
		}
	}
}
