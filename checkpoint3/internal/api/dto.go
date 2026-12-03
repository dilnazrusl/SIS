package api

import (
	"strings"
	"time"
	"unicode/utf8"

	"sis/internal/task"
)

// previewRunes is the length of the text preview in task responses.
const previewRunes = 60

// createRequest is the body of POST /tasks. Exactly one of Text and
// TextBase64 must be present. TextBase64 carries raw bytes: JSON strings are
// always valid UTF-8, so this is the only way to send invalid UTF-8 and see the
// Failed state over HTTP. DelayMS is simulated extra work for demonstrating
// cancellation and timeouts.
type createRequest struct {
	Text       *string `json:"text"`
	TextBase64 *string `json:"text_base64"`
	DelayMS    int64   `json:"delay_ms"`
}

// taskResponse is the JSON view of a task.
type taskResponse struct {
	ID          int             `json:"id"`
	Status      string          `json:"status"`
	TextPreview string          `json:"text_preview,omitempty"`
	WorkerID    int             `json:"worker_id,omitempty"`
	ElapsedMS   float64         `json:"elapsed_ms,omitempty"`
	DelayMS     int64           `json:"delay_ms,omitempty"`
	Result      *resultResponse `json:"result,omitempty"`
	Error       string          `json:"error,omitempty"`
}

type wordCount struct {
	Word  string `json:"word"`
	Count int    `json:"count"`
}

// resultResponse is the JSON view of task.Result.
type resultResponse struct {
	Words            int         `json:"words"`
	Letters          int         `json:"letters"`
	Characters       int         `json:"characters"`
	Bytes            int         `json:"bytes"`
	Language         string      `json:"language"`
	CyrillicLetters  int         `json:"cyrillic_letters"`
	LatinLetters     int         `json:"latin_letters"`
	KazakhLetters    int         `json:"kazakh_letters"`
	MixedScriptWords int         `json:"mixed_script_words"`
	TopWords         []wordCount `json:"top_words"`
	HarmonicWords    int         `json:"harmonic_words"`
	ClassifiedWords  int         `json:"classified_words"`
	HarmonyIndex     float64     `json:"harmony_index"`
}

// statusOf converts a task state to the lowercase status used in the API.
func statusOf(s task.State) string { return strings.ToLower(string(s)) }

// newTaskResponse converts a task copy to its JSON view. The result is present
// only for Completed tasks, the error only for Failed and Canceled ones.
func newTaskResponse(t task.Task) taskResponse {
	r := taskResponse{
		ID:          t.ID,
		Status:      statusOf(t.State),
		TextPreview: preview(t.Input),
		WorkerID:    t.WorkerID,
		ElapsedMS:   float64(t.Elapsed) / float64(time.Millisecond),
		DelayMS:     t.Delay.Milliseconds(),
	}
	switch t.State {
	case task.Completed:
		res := t.Result
		top := make([]wordCount, len(res.TopWords))
		for i, w := range res.TopWords {
			top[i] = wordCount{Word: w.Word, Count: w.Count}
		}
		r.Result = &resultResponse{
			Words:            res.Words,
			Letters:          res.Letters,
			Characters:       res.Runes,
			Bytes:            res.Bytes,
			Language:         res.Language,
			CyrillicLetters:  res.CyrillicLetters,
			LatinLetters:     res.LatinLetters,
			KazakhLetters:    res.KazakhLetters,
			MixedScriptWords: res.MixedScriptWords,
			TopWords:         top,
			HarmonicWords:    res.HarmonicWords,
			ClassifiedWords:  res.ClassifiedWords,
			HarmonyIndex:     res.HarmonyIndex(),
		}
	case task.Failed, task.Canceled:
		r.Error = t.Err
	}
	return r
}

// preview returns the first runes of the text, safe to put into JSON.
func preview(s string) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	if utf8.RuneCountInString(s) <= previewRunes {
		return s
	}
	return string([]rune(s)[:previewRunes]) + "..."
}

// errorResponse is the body of every error: {"error":{"code":..,"message":..}}.
type errorResponse struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// statsResponse is the body of GET /stats.
type statsResponse struct {
	Pool  poolStats      `json:"pool"`
	Tasks map[string]int `json:"tasks"`
}

type poolStats struct {
	Workers        int     `json:"workers"`
	WorkersRunning int     `json:"workers_running"`
	QueueCapacity  int     `json:"queue_capacity"`
	QueueLength    int     `json:"queue_length"`
	Completed      int64   `json:"completed"`
	Failed         int64   `json:"failed"`
	Canceled       int64   `json:"canceled"`
	PerWorker      []int64 `json:"per_worker"`
	Closed         bool    `json:"closed"`
}
