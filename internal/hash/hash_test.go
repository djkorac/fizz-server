package hash

import (
	"hash/fnv"
	"testing"
)

// TestFNV32a_MatchesStdlib verifies that our zero-allocation implementation
// produces the same output as the standard library for a range of inputs.
// This pins the algorithm against accidental drift — hub shard routing
// depends on consistent hash values across builds.
func TestFNV32a_MatchesStdlib(t *testing.T) {
	cases := []string{"", "a", "hello", "some-group-id", "fizz-server", "word-word-word"}
	for _, s := range cases {
		h := fnv.New32a()
		h.Write([]byte(s))
		want := h.Sum32()
		if got := FNV32a(s); got != want {
			t.Errorf("FNV32a(%q) = %d, want %d (stdlib)", s, got, want)
		}
	}
}
