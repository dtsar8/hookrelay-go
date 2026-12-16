// Minimal Prometheus exposition (hand-rolled, same semantics as the Rust impl).
package main

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var metricBuckets = []float64{0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0}

type Metrics struct {
	mu            sync.Mutex
	counters      map[[2]string]uint64
	bucketCounts  [7]uint64
	durationSum   float64
	durationCount uint64
}

func NewMetrics() *Metrics {
	return &Metrics{counters: map[[2]string]uint64{}}
}

func (m *Metrics) Inc(endpointID, status string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.counters[[2]string{endpointID, status}]++
}

func (m *Metrics) Observe(d time.Duration) {
	secs := d.Seconds()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.durationSum += secs
	m.durationCount++
	for i, le := range metricBuckets {
		if secs <= le {
			m.bucketCounts[i]++
			break
		}
	}
}

func (m *Metrics) Render() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var b strings.Builder
	b.WriteString("# HELP webhook_delivery_total Deliveries by endpoint and outcome\n")
	b.WriteString("# TYPE webhook_delivery_total counter\n")
	keys := make([][2]string, 0, len(m.counters))
	for k := range m.counters {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i][0] != keys[j][0] {
			return keys[i][0] < keys[j][0]
		}
		return keys[i][1] < keys[j][1]
	})
	for _, k := range keys {
		fmt.Fprintf(&b, "webhook_delivery_total{endpoint_id=\"%s\",status=\"%s\"} %d\n", k[0], k[1], m.counters[k])
	}
	b.WriteString("# HELP webhook_delivery_duration_seconds Duration of delivery HTTP calls\n")
	b.WriteString("# TYPE webhook_delivery_duration_seconds histogram\n")
	var cumulative uint64
	for i, le := range metricBuckets {
		cumulative += m.bucketCounts[i]
		fmt.Fprintf(&b, "webhook_delivery_duration_seconds_bucket{le=\"%v\"} %d\n", le, cumulative)
	}
	fmt.Fprintf(&b, "webhook_delivery_duration_seconds_bucket{le=\"+Inf\"} %d\n", m.durationCount)
	fmt.Fprintf(&b, "webhook_delivery_duration_seconds_sum %v\n", m.durationSum)
	fmt.Fprintf(&b, "webhook_delivery_duration_seconds_count %d\n", m.durationCount)
	return b.String()
}
