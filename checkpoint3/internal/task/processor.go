package task

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxInputBytes is the largest accepted input (after trimming).
const MaxInputBytes = 100_000

// Language codes stored in Result.Language.
const (
	LangKazakh  = "kk"
	LangRussian = "ru"
	LangEnglish = "en" // any text written in Latin script
	LangMixed   = "mixed"
	LangUnknown = "unknown"
)

const (
	// TopN is how many most frequent words are stored in the result.
	TopN = 3
	// dominantShare: a script is dominant when it has at least this share of letters.
	dominantShare = 0.9
	// kazakhShare: Cyrillic text is Kazakh when at least this share of its
	// letters are Kazakh-only letters.
	kazakhShare = 0.05
)

// Kazakh-only letters (lowercase): ә ғ қ ң ө ұ ү һ і (Cyrillic і, not Latin i).
// Written as code points so the Cyrillic і can never be confused with Latin i.
var kazakhOnly = map[rune]bool{
	'\u04d9': true, // ә
	'\u0493': true, // ғ
	'\u049b': true, // қ
	'\u04a3': true, // ң
	'\u04e9': true, // ө
	'\u04b1': true, // ұ
	'\u04af': true, // ү
	'\u04bb': true, // һ
	'\u0456': true, // і
}

// Vowel classes used for the vowel-harmony heuristic.
// hard: а о ұ ы    soft: ә ө ү і е э
const (
	hardVowels = "\u0430\u043e\u04b1\u044b"
	softVowels = "\u04d9\u04e9\u04af\u0456\u0435\u044d"
)

// Processor turns a text into a Result.
type Processor interface {
	Process(input string) (Result, error)
}

// ContextProcessor is an optional extension of Processor: a processor that can
// stop early when its context is canceled or its deadline expires. The
// Manager uses ProcessContext when a processor provides it.
type ContextProcessor interface {
	Processor
	ProcessContext(ctx context.Context, input string) (Result, error)
}

// ctxCheckEvery is how many words the analyzer handles between two checks of
// the context. Checking on every word would be wasteful, never checking would
// make a huge text impossible to cancel.
const ctxCheckEvery = 256

// ValidateInput trims the text and checks it. Empty or too long text is
// rejected with ErrInvalidInput. Invalid UTF-8 is NOT rejected here: it is
// accepted as a task and fails later, during processing (Failed state).
func ValidateInput(input string) (string, error) {
	text := strings.TrimSpace(input)
	if text == "" {
		return "", fmt.Errorf("%w: text is empty", ErrInvalidInput)
	}
	if len(text) > MaxInputBytes {
		return "", fmt.Errorf("%w: text is longer than %d bytes", ErrInvalidInput, MaxInputBytes)
	}
	return text, nil
}

// TextAnalyzer is the Processor of the Qazaq Text Lab.
type TextAnalyzer struct{}

// isSeparator reports whether r separates words.
func isSeparator(r rune) bool {
	return !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '-' || r == '\'')
}

// Process analyzes the text without cancellation (Checkpoint 1/2 behaviour).
func (a TextAnalyzer) Process(input string) (Result, error) {
	return a.ProcessContext(context.Background(), input)
}

// ProcessContext analyzes the text and returns ctx.Err() as soon as the
// context is canceled or its deadline passes. Invalid UTF-8 makes processing
// fail with ErrInvalidUTF8: this is the real reason for the Failed state.
func (TextAnalyzer) ProcessContext(ctx context.Context, input string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if !utf8.ValidString(input) {
		return Result{}, ErrInvalidUTF8
	}

	res := Result{
		Words: len(strings.Fields(input)),
		Runes: utf8.RuneCountInString(input),
		Bytes: len(input),
	}

	totalLetters := 0
	counts := make(map[string]int)

	for i, token := range strings.FieldsFunc(input, isSeparator) {
		if i%ctxCheckEvery == 0 {
			if err := ctx.Err(); err != nil {
				return Result{}, err
			}
		}
		var letters, cyr, lat, hard, soft int
		for _, r := range token {
			if !unicode.IsLetter(r) {
				continue
			}
			letters++
			lower := unicode.ToLower(r)
			switch {
			case unicode.Is(unicode.Cyrillic, r):
				cyr++
			case unicode.Is(unicode.Latin, r):
				lat++
			}
			if kazakhOnly[lower] {
				res.KazakhLetters++
			}
			if strings.ContainsRune(hardVowels, lower) {
				hard++
			}
			if strings.ContainsRune(softVowels, lower) {
				soft++
			}
		}
		if letters == 0 {
			continue // digits or punctuation only
		}

		totalLetters += letters
		res.CyrillicLetters += cyr
		res.LatinLetters += lat
		if cyr > 0 && lat > 0 {
			res.MixedScriptWords++
		}
		counts[strings.ToLower(token)]++

		if hard+soft > 0 {
			res.ClassifiedWords++
			if hard == 0 || soft == 0 {
				res.HarmonicWords++
			}
		}
	}

	res.Letters = totalLetters
	res.Language = detectLanguage(totalLetters, res.CyrillicLetters, res.LatinLetters, res.KazakhLetters)
	res.TopWords = topWords(counts, TopN)
	return res, nil
}

// detectLanguage is a simple heuristic based on scripts and Kazakh-only letters.
func detectLanguage(total, cyr, lat, kazakh int) string {
	if total == 0 {
		return LangUnknown
	}
	switch {
	case float64(cyr)/float64(total) >= dominantShare:
		if float64(kazakh)/float64(cyr) >= kazakhShare {
			return LangKazakh
		}
		return LangRussian
	case float64(lat)/float64(total) >= dominantShare:
		return LangEnglish
	default:
		return LangMixed
	}
}

// topWords returns the n most frequent words: by count (descending), then
// alphabetically, so the result is deterministic.
func topWords(counts map[string]int, n int) []WordCount {
	list := make([]WordCount, 0, len(counts))
	for w, c := range counts {
		list = append(list, WordCount{Word: w, Count: c})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].Count != list[j].Count {
			return list[i].Count > list[j].Count
		}
		return list[i].Word < list[j].Word
	})
	if len(list) > n {
		list = list[:n]
	}
	return list
}
