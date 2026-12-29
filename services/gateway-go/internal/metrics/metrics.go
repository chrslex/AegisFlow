package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	Registry *prometheus.Registry

	HTTPRequests      *prometheus.CounterVec
	HTTPDuration      *prometheus.HistogramVec
	CacheHits         prometheus.Counter
	CacheMisses       prometheus.Counter
	RateLimitRejected *prometheus.CounterVec
	BreakerState      *prometheus.GaugeVec

	OutboxPublished     *prometheus.CounterVec
	WorkflowTransitions *prometheus.CounterVec
}

func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		HTTPRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aegis_http_requests_total",
			Help: "Total HTTP requests.",
		}, []string{"method", "path", "status"}),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "aegis_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
		}, []string{"method", "path"}),
		CacheHits: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "aegis_semantic_cache_hits_total",
			Help: "Semantic cache hits.",
		}),
		CacheMisses: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "aegis_semantic_cache_misses_total",
			Help: "Semantic cache misses.",
		}),
		RateLimitRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aegis_ratelimit_rejected_total",
			Help: "Requests rejected by the rate limiter.",
		}, []string{"tenant_id", "reason"}),
		BreakerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "aegis_circuit_breaker_state",
			Help: "Circuit breaker state: 0=Closed, 1=Half-Open, 2=Open.",
		}, []string{"provider"}),
		OutboxPublished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aegis_outbox_events_published_total",
			Help: "Outbox events published to Kafka.",
		}, []string{"topic"}),
		WorkflowTransitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aegis_workflow_transitions_total",
			Help: "Compliance workflow state transitions.",
		}, []string{"from_status", "to_status"}),
	}
	m.Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.HTTPRequests, m.HTTPDuration, m.CacheHits, m.CacheMisses, m.RateLimitRejected, m.BreakerState,
		m.OutboxPublished, m.WorkflowTransitions,
	)
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
