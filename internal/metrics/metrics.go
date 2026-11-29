package metrics

import (
	"fmt"
	"io"
	"sync/atomic"
)

// Registry stores lightweight atomic counters and gauges exposed on /metrics
// in Prometheus text exposition format without external heavy dependencies.
type Registry struct {
	ProcessedTotal        atomic.Int64
	SentTotal             atomic.Int64
	FailedTotal           atomic.Int64
	DLQTotal              atomic.Int64
	RetriedTotal          atomic.Int64
	AmbiguousTimeoutTotal atomic.Int64
	StatusRetryQueued     atomic.Int64
	SMSSimulatedTotal     atomic.Int64
	StreamLag             atomic.Int64
	DelayedQueueDepth     atomic.Int64
	RedisConnected        atomic.Int64
}

// NewRegistry initializes a clean metrics registry.
func NewRegistry() *Registry {
	return &Registry{}
}

// WritePrometheus writes all gauges and counters in text/plain Prometheus 0.0.4 format.
func (r *Registry) WritePrometheus(w io.Writer) {
	fmt.Fprintf(w, "# TYPE certischolar_notify_processed_total counter\ncertischolar_notify_processed_total %d\n", r.ProcessedTotal.Load())
	fmt.Fprintf(w, "# TYPE certischolar_notify_sent_total counter\ncertischolar_notify_sent_total %d\n", r.SentTotal.Load())
	fmt.Fprintf(w, "# TYPE certischolar_notify_failed_total counter\ncertischolar_notify_failed_total %d\n", r.FailedTotal.Load())
	fmt.Fprintf(w, "# TYPE certischolar_notify_dlq_total counter\ncertischolar_notify_dlq_total %d\n", r.DLQTotal.Load())
	fmt.Fprintf(w, "# TYPE certischolar_notify_retried_total counter\ncertischolar_notify_retried_total %d\n", r.RetriedTotal.Load())
	fmt.Fprintf(w, "# TYPE certischolar_notify_ambiguous_timeout_total counter\ncertischolar_notify_ambiguous_timeout_total %d\n", r.AmbiguousTimeoutTotal.Load())
	fmt.Fprintf(w, "# TYPE certischolar_notify_status_retry_queued_total counter\ncertischolar_notify_status_retry_queued_total %d\n", r.StatusRetryQueued.Load())
	fmt.Fprintf(w, "# TYPE certischolar_notify_sms_simulated_total counter\ncertischolar_notify_sms_simulated_total %d\n", r.SMSSimulatedTotal.Load())
	fmt.Fprintf(w, "# TYPE certischolar_notify_stream_lag gauge\ncertischolar_notify_stream_lag %d\n", r.StreamLag.Load())
	fmt.Fprintf(w, "# TYPE certischolar_notify_delayed_depth gauge\ncertischolar_notify_delayed_depth %d\n", r.DelayedQueueDepth.Load())
	fmt.Fprintf(w, "# TYPE certischolar_notify_redis_connected gauge\ncertischolar_notify_redis_connected %d\n", r.RedisConnected.Load())
}
