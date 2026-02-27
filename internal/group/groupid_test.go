package group

import (
	"testing"
)

func TestGenerateGroupID_Format(t *testing.T) {
	for range 10 {
		id, err := GenerateGroupID()
		if err != nil {
			t.Fatalf("GenerateGroupID: %v", err)
		}
		if !ValidateGroupID(id) {
			t.Errorf("generated ID %q failed ValidateGroupID", id)
		}
	}
}

func TestValidateGroupID(t *testing.T) {
	valid := []string{
		"apple-banana-cherry",
		"a-b-c",
		"word-word-word",
	}
	invalid := []string{
		"",
		"single",
		"one-two",            // only 2 words
		"one-two-three-four", // 4 words
		"One-two-three",      // uppercase
		"one-two-three-",     // trailing dash
		"-one-two-three",     // leading dash
		"one-two-thr3e",      // digit in word
		"one-two-thr ee",     // space
	}
	for _, id := range valid {
		if !ValidateGroupID(id) {
			t.Errorf("ValidateGroupID(%q) = false, want true", id)
		}
	}
	for _, id := range invalid {
		if ValidateGroupID(id) {
			t.Errorf("ValidateGroupID(%q) = true, want false", id)
		}
	}
}
