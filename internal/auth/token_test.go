package auth

import (
	"testing"
)

func TestGenerateToken_Format(t *testing.T) {
	for range 20 {
		tok, err := GenerateToken()
		if err != nil {
			t.Fatalf("GenerateToken: %v", err)
		}
		if len(tok) != 16 {
			t.Errorf("token length = %d, want 16: %q", len(tok), tok)
		}
		for _, c := range tok {
			if c < '0' || c > '9' {
				t.Errorf("token contains non-digit %q in %q", c, tok)
			}
		}
	}
}

func TestHashToken_Deterministic(t *testing.T) {
	SetPepper("test-pepper-for-auth-tests-32ch!")
	h1 := HashToken("1234567890123456")
	h2 := HashToken("1234567890123456")
	if h1 != h2 {
		t.Errorf("HashToken not deterministic: %q != %q", h1, h2)
	}
}

func TestHashToken_DifferentInputsDifferentHashes(t *testing.T) {
	SetPepper("test-pepper-for-auth-tests-32ch!")
	h1 := HashToken("1234567890123456")
	h2 := HashToken("0000000000000000")
	if h1 == h2 {
		t.Error("HashToken returned same hash for different tokens")
	}
}

func TestHashToken_IsHex(t *testing.T) {
	SetPepper("test-pepper-for-auth-tests-32ch!")
	h := HashToken("1234567890123456")
	if len(h) == 0 {
		t.Fatal("HashToken returned empty string")
	}
	for _, c := range h {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			t.Errorf("HashToken output contains non-hex char %q in %q", c, h)
		}
	}
}

func TestIsValidTokenFormat(t *testing.T) {
	tests := []struct {
		token string
		valid bool
	}{
		{"1234567890123456", true},   // exactly 16 digits
		{"0000000000000000", true},   // all zeros
		{"9999999999999999", true},   // all nines
		{"", false},                  // empty
		{"123456789012345", false},   // 15 digits
		{"12345678901234567", false}, // 17 digits
		{"123456789012345a", false},  // letter at end
		{"a234567890123456", false},  // letter at start
		{"1234567890 23456", false},  // space
		{"1234567890-23456", false},  // dash
	}
	for _, tc := range tests {
		got := isValidTokenFormat(tc.token)
		if got != tc.valid {
			t.Errorf("isValidTokenFormat(%q) = %v, want %v", tc.token, got, tc.valid)
		}
	}
}
