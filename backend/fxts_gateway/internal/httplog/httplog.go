// Package httplog records request metadata. The request body is never read or logged.
package httplog

import (
	"net/http"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

// statusRecorder is how the line knows the status a handler actually wrote. The
// stdlib does not report it, and a wrapper that guessed 200 would make every
// failure look like a success in the one log an operator reads.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// Wrap logs one line per request: method, path, status, duration.
func Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		logger.L.Info(r.Method+" "+r.URL.Path,
			"status", rec.status,
			"duration", time.Since(start),
		)
	})
}
