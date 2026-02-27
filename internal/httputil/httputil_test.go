package httputil_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"fizz-server/internal/httputil"
)

func TestNoCacheMiddleware(t *testing.T) {
	handler := httputil.NoCacheMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want %q", got, "no-store")
	}
}
