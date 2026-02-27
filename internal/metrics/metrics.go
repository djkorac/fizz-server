package metrics

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"

	"fizz-server/internal/hub"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds the Prometheus collectors and exposes the /metrics HTTP handler
// and a chi-compatible middleware for instrumenting HTTP endpoints.
type Metrics struct {
	handler  http.Handler
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// RegisterMetrics creates a Prometheus registry, registers all collectors, and
// returns a *Metrics. Use Handler() for the /metrics endpoint and Middleware()
// to instrument HTTP routes.
func RegisterMetrics(h *hub.Hub) *Metrics {
	reg := prometheus.NewRegistry()

	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "fizz_websocket_connections",
		Help: "Current number of connected WebSocket clients.",
	}, func() float64 { return float64(h.ConnectedCount()) }))

	reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "fizz_broadcast_total",
		Help: "Total number of messages broadcast.",
	}, func() float64 { return float64(h.BroadcastCount()) }))

	reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "fizz_dropped_messages_total",
		Help: "Total number of messages dropped due to slow consumers.",
	}, func() float64 { return float64(h.DroppedMsgs()) }))

	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "fizz_http_requests_total",
		Help: "Total number of HTTP requests by route and status code.",
	}, []string{"route", "status"})
	reg.MustRegister(requests)

	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "fizz_http_request_duration_seconds",
		Help:    "HTTP request latency by route and status code.",
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1},
	}, []string{"route", "status"})
	reg.MustRegister(duration)

	return &Metrics{
		handler:  promhttp.HandlerFor(reg, promhttp.HandlerOpts{}),
		requests: requests,
		duration: duration,
	}
}

// Handler returns the http.Handler that serves Prometheus metrics.
func (m *Metrics) Handler() http.Handler { return m.handler }

// Middleware returns a chi-compatible middleware that records request count and
// latency for every HTTP route. The route label uses chi's matched route
// pattern (e.g. "/groups/{id}/join") so URL path parameters do not inflate
// label cardinality.
func (m *Metrics) Middleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := &statusWriter{ResponseWriter: w}
			next.ServeHTTP(ww, r)

			route := chi.RouteContext(r.Context()).RoutePattern()
			if route == "" {
				route = "unknown"
			}
			status := strconv.Itoa(ww.statusCode())
			elapsed := time.Since(start).Seconds()

			m.requests.WithLabelValues(route, status).Inc()
			m.duration.WithLabelValues(route, status).Observe(elapsed)
		})
	}
}

// statusWriter wraps http.ResponseWriter to capture the HTTP status code
// written by the handler. It forwards Hijack so WebSocket upgrades work.
type statusWriter struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (sw *statusWriter) WriteHeader(status int) {
	if !sw.wrote {
		sw.status = status
		sw.wrote = true
		sw.ResponseWriter.WriteHeader(status)
	}
}

// Write mirrors net/http's implicit WriteHeader(200) on first Write call so
// that statusCode() returns the correct value for metrics even when the handler
// never calls WriteHeader explicitly (the common case for 200 responses).
func (sw *statusWriter) Write(b []byte) (int, error) {
	if !sw.wrote {
		sw.status = http.StatusOK
		sw.wrote = true
	}
	return sw.ResponseWriter.Write(b)
}

func (sw *statusWriter) statusCode() int {
	if sw.status != 0 {
		return sw.status
	}
	return http.StatusOK
}

func (sw *statusWriter) Unwrap() http.ResponseWriter {
	return sw.ResponseWriter
}

func (sw *statusWriter) Flush() {
	if f, ok := sw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Hijack records status 101 synthetically on success. After Hijack, net/http
// no longer owns the connection and will never call WriteHeader, so without
// this the status would remain 0 and WebSocket upgrades would be mis-reported
// in Prometheus metrics.
func (sw *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := sw.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("underlying ResponseWriter does not implement http.Hijacker")
	}
	conn, rw, err := h.Hijack()
	if err == nil && !sw.wrote {
		sw.status = http.StatusSwitchingProtocols
		sw.wrote = true
	}
	return conn, rw, err
}
