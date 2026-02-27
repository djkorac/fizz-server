package httputil

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
)

// SetJSONHeaders sets Content-Type: application/json and
// X-Content-Type-Options: nosniff on the response writer.
func SetJSONHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("X-Content-Type-Options", "nosniff")
}

// WriteJSON sets JSON headers, writes the given status code, and encodes v
// into the response. Marshaling happens before any headers are written so that
// errors can still produce a proper 500, and Content-Length can be set to
// avoid chunked transfer encoding on HTTP/1.1.
func WriteJSON(w http.ResponseWriter, v any, status int) {
	data, err := json.Marshal(v)
	if err != nil {
		slog.Error("json marshal failed", "error", err)
		const body = `{"error":"internal server error"}`
		SetJSONHeaders(w)
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(body)) //nolint:errcheck
		return
	}
	h := w.Header()
	SetJSONHeaders(w)
	h.Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(status)
	w.Write(data) //nolint:errcheck // write to http.ResponseWriter is best-effort
}

// WriteJSONError writes a JSON error response of the form {"error": msg}.
func WriteJSONError(w http.ResponseWriter, msg string, status int) {
	WriteJSON(w, map[string]string{"error": msg}, status)
}

// NoCacheMiddleware sets Cache-Control: no-store on every response to prevent
// intermediary proxies from caching API responses.
func NoCacheMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}
