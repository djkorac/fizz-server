package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/big"
	"sync"
)

const (
	// tokenLen is the number of decimal digits in a generated token.
	// 16 decimal digits ≈ 53 bits of entropy. Numeric-only (base 10) is used
	// so the auth frame can transmit the token as 16 raw ASCII digits in a
	// fixed 18-byte frame ([version:1][type:1][token:16]).
	tokenLen = 16
	// tokenBase is the numeric base used to compute the token ceiling (10^tokenLen).
	tokenBase = 10
	// minPepperLen is the minimum acceptable pepper length (bytes).
	minPepperLen = 32
)

var (
	maxToken   = new(big.Int).Exp(big.NewInt(tokenBase), big.NewInt(tokenLen), nil) // tokenBase^tokenLen
	pepper     []byte
	pepperOnce sync.Once
)

// SetPepper sets the HMAC pepper used by HashToken. Idempotent for the same
// value; panics if called again with a different secret.

func SetPepper(secret string) {
	if len(secret) < minPepperLen {
		panic(fmt.Sprintf("auth: SetPepper requires at least %d bytes, got %d", minPepperLen, len(secret)))
	}
	pepperOnce.Do(func() {
		pepper = []byte(secret)
	})
	if !hmac.Equal(pepper, []byte(secret)) {
		panic("auth: SetPepper called twice with different secrets")
	}
}

// GenerateToken returns a zero-padded 16-digit numeric string.
func GenerateToken() (string, error) {
	n, err := rand.Int(rand.Reader, maxToken)
	if err != nil {
		return "", fmt.Errorf("generate token: %w", err)
	}
	return fmt.Sprintf("%0*d", tokenLen, n), nil
}

// HashToken returns the hex-encoded HMAC-SHA256 of the token, keyed with
// the pepper. This prevents brute-force reversal of token hashes if the
// database is compromised — the attacker cannot compute hashes without
// knowing the pepper.
//
// Panics if SetPepper has not been called first.
func HashToken(token string) string {
	if len(pepper) == 0 {
		panic("auth: HashToken called before SetPepper")
	}
	h := hmac.New(sha256.New, pepper)
	h.Write([]byte(token))
	return hex.EncodeToString(h.Sum(nil))
}
