package group

import (
	_ "embed"
	"math/big"
	"strings"
)

//go:embed words.txt
var wordsRaw string

// words is parsed once at init from the embedded words.txt file.
// EFF Large Word List (stripped dice numbers)
//
//	curl https://www.eff.org/files/2016/07/18/eff_large_wordlist.txt | awk '{print $2}' > internal/group/words.txt
var words []string

func init() {
	for _, w := range strings.Split(strings.TrimSpace(wordsRaw), "\n") {
		w = strings.TrimSpace(w)
		if w != "" {
			words = append(words, w)
		}
	}
	if len(words) == 0 {
		panic("group: words.txt is empty")
	}
	wordCount = big.NewInt(int64(len(words)))
}
