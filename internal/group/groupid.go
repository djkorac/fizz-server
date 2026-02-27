package group

import (
	"crypto/rand"
	"fmt"
	"math/big"
	"regexp"
)

var (
	validGroupID = regexp.MustCompile(`^[a-z]+-[a-z]+-[a-z]+$`)
	wordCount    *big.Int
)

// ValidateGroupID reports whether s looks like a well-formed group ID.
func ValidateGroupID(s string) bool {
	return validGroupID.MatchString(s)
}

// GenerateGroupID returns a group ID in "word-word-word" format.
// With 7776 words, this provides ~470 billion combinations.
func GenerateGroupID() (string, error) {
	// We need 3 random words
	indexes := make([]int, 3)
	for i := 0; i < 3; i++ {
		idx, err := randIndex()
		if err != nil {
			return "", err
		}
		indexes[i] = idx
	}

	return fmt.Sprintf("%s-%s-%s",
		words[indexes[0]],
		words[indexes[1]],
		words[indexes[2]]), nil
}

func randIndex() (int, error) {
	v, err := rand.Int(rand.Reader, wordCount)
	if err != nil {
		return 0, fmt.Errorf("rand index: %w", err)
	}
	return int(v.Int64()), nil
}
