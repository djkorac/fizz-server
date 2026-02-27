package handler

import "testing"

func TestIsWebOrigin(t *testing.T) {
	cases := []struct {
		origin string
		want   bool
	}{
		{"https://evil.com", true},
		{"http://evil.com", true},
		{"https://", true},
		{"http://", true},
		{"", false},
		{"file:///etc/passwd", false},
		{"app://mydesktopapp", false},
		{"ftp://old-school.net", false},
	}
	for _, tc := range cases {
		if got := isWebOrigin(tc.origin); got != tc.want {
			t.Errorf("isWebOrigin(%q) = %v, want %v", tc.origin, got, tc.want)
		}
	}
}
