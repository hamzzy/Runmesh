package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	SandboxCreateTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sandbox_create_total",
		Help: "Total sandbox create requests accepted by the control plane.",
	})
	SandboxDestroyTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sandbox_destroy_total",
		Help: "Total sandbox destroy operations completed by the control plane.",
	})
	SandboxStartupDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "sandbox_startup_duration_seconds",
		Help:    "Observed time from scheduler dispatch to sandbox running.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0},
	})
	SandboxActiveCount = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "sandbox_active_count",
		Help: "Current number of control-plane sandboxes tracked as active.",
	})
	WarmPoolSize = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "warm_pool_size",
		Help: "Current number of warm sandboxes indexed by the control plane.",
	})
	SchedulingLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "scheduling_latency_seconds",
		Help:    "Observed time to make a placement decision and dispatch it.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5},
	})
)

func init() {
	prometheus.MustRegister(
		SandboxCreateTotal,
		SandboxDestroyTotal,
		SandboxStartupDuration,
		SandboxActiveCount,
		WarmPoolSize,
		SchedulingLatency,
	)
}

// Timer helps measure durations for histograms.
type Timer struct {
	start    time.Time
	observer prometheus.Observer
}

// NewTimer starts a timer that will observe into the given histogram.
func NewTimer(observer prometheus.Observer) *Timer {
	return &Timer{start: time.Now(), observer: observer}
}

// ObserveDuration records the elapsed time.
func (t *Timer) ObserveDuration() float64 {
	d := time.Since(t.start).Seconds()
	t.observer.Observe(d)
	return d
}

// Handler returns a Prometheus-compatible metrics handler.
func Handler() http.Handler {
	return promhttp.Handler()
}
