package metrics

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestStatusWriter_CapturesExplicitStatus(t *testing.T) {
	rec := httptest.NewRecorder()
	sw := &statusWriter{ResponseWriter: rec}
	sw.WriteHeader(http.StatusTeapot)
	if got := sw.statusCode(); got != http.StatusTeapot {
		t.Errorf("statusCode() = %d, want %d", got, http.StatusTeapot)
	}
	if rec.Code != http.StatusTeapot {
		t.Errorf("underlying recorder Code = %d, want %d", rec.Code, http.StatusTeapot)
	}
}

func TestStatusWriter_WriteHeader_Idempotent(t *testing.T) {
	rec := httptest.NewRecorder()
	sw := &statusWriter{ResponseWriter: rec}
	sw.WriteHeader(http.StatusCreated)
	sw.WriteHeader(http.StatusInternalServerError) // must be ignored
	if got := sw.statusCode(); got != http.StatusCreated {
		t.Errorf("statusCode() = %d after second WriteHeader, want %d", got, http.StatusCreated)
	}
}

func TestStatusWriter_Write_SetsImplicit200(t *testing.T) {
	rec := httptest.NewRecorder()
	sw := &statusWriter{ResponseWriter: rec}
	sw.Write([]byte("hello"))
	if got := sw.statusCode(); got != http.StatusOK {
		t.Errorf("statusCode() = %d after Write without WriteHeader, want 200", got)
	}
}

// TestStatusWriter_DefaultStatusCode_Is200 covers the case where a handler
// writes nothing at all (the net/http default is 200).
func TestStatusWriter_DefaultStatusCode_Is200(t *testing.T) {
	rec := httptest.NewRecorder()
	sw := &statusWriter{ResponseWriter: rec}
	if got := sw.statusCode(); got != http.StatusOK {
		t.Errorf("default statusCode() = %d, want 200", got)
	}
}
