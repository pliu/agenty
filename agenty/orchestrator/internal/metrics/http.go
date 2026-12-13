package metrics

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// HTTPRoute forwards only the UI and public API to this service.
func (m *Metrics) Handler(store session.Store, public http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}))
	if store != nil {
		mux.HandleFunc("POST /internal/turns/{id}", m.receive(store))
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &response{ResponseWriter: w}
		defer func() {
			route := r.Pattern
			// Only ServeMux method patterns are bounded. Redirects can contain raw paths.
			if !strings.Contains(route, " ") {
				route = "unmatched"
			}
			m.requests.WithLabelValues(route, strconv.Itoa(rw.code)).Inc()
			if rw.stream {
				m.streams.Dec()
			} else {
				m.latency.WithLabelValues(route).Observe(time.Since(start).Seconds())
			}
		}()
		rw.open = m.streams.Inc
		public.ServeHTTP(rw, r)
		if rw.code == 0 {
			rw.code = http.StatusOK
		}
	})
	return mux
}

type response struct {
	http.ResponseWriter
	code   int
	stream bool
	open   func()
}

// Preserve ResponseController flushing, including reverse-proxied SSE.
func (w *response) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *response) WriteHeader(code int) {
	if w.code == 0 && code >= 200 {
		w.code = code
		if code == http.StatusOK && strings.HasPrefix(w.Header().Get("Content-Type"), "text/event-stream") {
			w.stream = true
			w.open()
		}
	}
	w.ResponseWriter.WriteHeader(code)
}
func (w *response) Write(data []byte) (int, error) {
	if w.code == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(data)
}
