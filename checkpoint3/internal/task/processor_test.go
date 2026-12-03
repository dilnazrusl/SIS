package task

import (
	"errors"
	"strings"
	"testing"
)

// Checkpoint 1 examples: the Letters statistic must still be produced.
func TestAnalyzerCheckpoint1Letters(t *testing.T) {
	tests := []struct {
		input                        string
		words, letters, runes, bytes int
	}{
		{"Hello Go world", 3, 12, 14, 14},
		{"Привет мир", 2, 9, 10, 19},
		{"Go 123, go!", 3, 4, 11, 11},
	}
	for _, tt := range tests {
		res, err := TextAnalyzer{}.Process(tt.input)
		if err != nil {
			t.Fatalf("%q: %v", tt.input, err)
		}
		if res.Words != tt.words || res.Letters != tt.letters || res.Runes != tt.runes || res.Bytes != tt.bytes {
			t.Errorf("%q: got words=%d letters=%d runes=%d bytes=%d, want %d %d %d %d", tt.input,
				res.Words, res.Letters, res.Runes, res.Bytes, tt.words, tt.letters, tt.runes, tt.bytes)
		}
	}
}

func TestAnalyzerCheckpoint1Counts(t *testing.T) {
	tests := []struct {
		name                string
		input               string
		words, runes, bytes int
	}{
		{"english", "Hello Go world", 3, 14, 14},
		{"russian", "Привет мир", 2, 10, 19},
		{"kazakh", "Сәлем әлем", 2, 10, 19},
		{"single word", "Go", 1, 2, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := TextAnalyzer{}.Process(tt.input)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.Words != tt.words || res.Runes != tt.runes || res.Bytes != tt.bytes {
				t.Errorf("got words=%d runes=%d bytes=%d, want %d %d %d",
					res.Words, res.Runes, res.Bytes, tt.words, tt.runes, tt.bytes)
			}
		})
	}
}

func TestDetectLanguage(t *testing.T) {
	tests := []struct {
		name, input, want string
	}{
		{"kazakh", "Сәлем, әлем! Қазақстан — менің Отаным.", LangKazakh},
		{"russian", "Привет, мир! Сегодня хорошая погода.", LangRussian},
		{"english", "Hello Go world, concurrency is fun", LangEnglish},
		{"mixed", "Мен Go тілін үйренемін, goroutine өте ыңғайлы", LangMixed},
		{"no letters", "123 !!! 456", LangUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := TextAnalyzer{}.Process(tt.input)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.Language != tt.want {
				t.Errorf("language = %q, want %q", res.Language, tt.want)
			}
		})
	}
}

func TestKazakhLettersAreCounted(t *testing.T) {
	res, err := TextAnalyzer{}.Process("Қазақстан") // Қ and қ
	if err != nil {
		t.Fatal(err)
	}
	if res.KazakhLetters != 2 {
		t.Errorf("KazakhLetters = %d, want 2", res.KazakhLetters)
	}
	// Cyrillic і (U+0456) and І (U+0406) are Kazakh letters, Latin i is not.
	res, _ = TextAnalyzer{}.Process("\u0456 \u0406 i I")
	if res.KazakhLetters != 2 {
		t.Errorf("KazakhLetters = %d, want 2 (Latin i must not count)", res.KazakhLetters)
	}
}

func TestMixedScriptWordsAreDetected(t *testing.T) {
	// The second letter is Latin "a" (U+0061) inside a Cyrillic word.
	res, err := TextAnalyzer{}.Process("Қ\u0061зақстан біздің ел")
	if err != nil {
		t.Fatal(err)
	}
	if res.MixedScriptWords != 1 {
		t.Errorf("MixedScriptWords = %d, want 1", res.MixedScriptWords)
	}
}

func TestInvalidUTF8FailsProcessing(t *testing.T) {
	_, err := TextAnalyzer{}.Process("Сәлем \xff\xfe")
	if !errors.Is(err, ErrInvalidUTF8) {
		t.Fatalf("error = %v, want ErrInvalidUTF8", err)
	}
}

func TestTopWords(t *testing.T) {
	tests := []struct {
		name, input string
		want        []WordCount
	}{
		{"by count", "а а а б б в", []WordCount{{"а", 3}, {"б", 2}, {"в", 1}}},
		{"tie is alphabetical", "бір ай бір ай", []WordCount{{"ай", 2}, {"бір", 2}}},
		{"case insensitive", "ҚАЗАҚ қазақ Қазақ", []WordCount{{"қазақ", 3}}},
		{"cyrillic І lowercases to і", "\u0406С \u0456с", []WordCount{{"\u0456с", 2}}},
		{"only top 3", "a a a b b c c d", []WordCount{{"a", 3}, {"b", 2}, {"c", 2}}},
		{"punctuation ignored", "Сәлем, сәлем! Сәлем?", []WordCount{{"сәлем", 3}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := TextAnalyzer{}.Process(tt.input)
			if err != nil {
				t.Fatal(err)
			}
			if len(res.TopWords) != len(tt.want) {
				t.Fatalf("top = %v, want %v", res.TopWords, tt.want)
			}
			for i := range tt.want {
				if res.TopWords[i] != tt.want[i] {
					t.Errorf("top[%d] = %v, want %v", i, res.TopWords[i], tt.want[i])
				}
			}
		})
	}
}

func TestVowelHarmony(t *testing.T) {
	// қала (hard, hard) and әке (soft, soft) are harmonic; кітап (soft + hard) is not.
	res, err := TextAnalyzer{}.Process("қала \u04d9ке к\u0456тап")
	if err != nil {
		t.Fatal(err)
	}
	if res.ClassifiedWords != 3 || res.HarmonicWords != 2 {
		t.Fatalf("classified=%d harmonic=%d, want 3 and 2", res.ClassifiedWords, res.HarmonicWords)
	}
	if got := res.HarmonyIndex(); got < 0.66 || got > 0.67 {
		t.Errorf("HarmonyIndex = %v, want about 0.667", got)
	}
	if (Result{}).HarmonyIndex() != 0 {
		t.Error("HarmonyIndex of an empty result must be 0")
	}
}

func TestValidateInput(t *testing.T) {
	got, err := ValidateInput("  Сәлем әлем \n")
	if err != nil || got != "Сәлем әлем" {
		t.Fatalf("got %q, %v; want trimmed text", got, err)
	}
	for _, bad := range []string{"", "   ", "\n\t "} {
		if _, err := ValidateInput(bad); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("ValidateInput(%q) error = %v, want ErrInvalidInput", bad, err)
		}
	}
	if _, err := ValidateInput(strings.Repeat("a", MaxInputBytes+1)); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("too long input: error = %v, want ErrInvalidInput", err)
	}
	// Invalid UTF-8 is accepted here: it fails later, during processing.
	if _, err := ValidateInput("abc \xff"); err != nil {
		t.Errorf("invalid UTF-8 must be accepted by validation, got %v", err)
	}
}
