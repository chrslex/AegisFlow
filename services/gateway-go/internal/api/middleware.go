package api

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// middleware records request metrics, logs 5xx responses and converts panics
// into 500s. The path label is the matched route pattern (bounded cardinality).
func (h *handler) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}

		defer func() {
			if p := recover(); p != nil {
				h.Logger.Error("panic in handler", "panic", p, "path", r.URL.Path)
				if rec.status == http.StatusOK {
					writeError(rec, http.StatusInternalServerError, "internal", "internal error")
				}
			}
			path := r.Pattern
			if path == "" {
				path = "unmatched"
			} else if _, after, ok := strings.Cut(path, " "); ok {
				path = after
			}
			h.Metrics.HTTPRequests.WithLabelValues(r.Method, path, strconv.Itoa(rec.status)).Inc()
			h.Metrics.HTTPDuration.WithLabelValues(r.Method, path).Observe(time.Since(start).Seconds())
		}()

		next.ServeHTTP(rec, r)
	})
}
