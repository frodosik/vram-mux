package proxy

import (
	"bytes"
	"encoding/json"
	"strings"
)

// A tool result is only a hint that this caller can tolerate a short wait.
// Do not infer identity or priority from message content.
func toolResult(body []byte) bool {
	var req struct {
		Messages []struct{ Role string }
	}
	return json.Unmarshal(body, &req) == nil && len(req.Messages) > 0 &&
		req.Messages[len(req.Messages)-1].Role == "tool"
}

// Keep only a bounded suffix of the response, independent of HTTP chunking.
// Streaming replies can be much larger than the final event. A truncated
// non-streamed reply yields no hint.
const toolTailLimit = 32 << 10

type toolTail struct {
	data      []byte
	truncated bool
}

func (t *toolTail) add(b []byte) {
	if len(b) >= toolTailLimit {
		t.truncated = t.truncated || len(t.data) > 0 || len(b) > toolTailLimit
		t.data = append(t.data[:0], b[len(b)-toolTailLimit:]...)
		return
	}
	t.data = append(t.data, b...)
	if len(t.data) > toolTailLimit {
		t.truncated = true
		t.data = t.data[len(t.data)-toolTailLimit:]
	}
}

type chatFinish struct {
	Choices []struct {
		Reason string `json:"finish_reason"`
	}
	Usage json.RawMessage
}

func (f chatFinish) tools() bool {
	return len(f.Choices) == 1 && f.Choices[0].Reason == "tool_calls"
}

func (t *toolTail) requested(contentType string) bool {
	typ, _, _ := strings.Cut(contentType, ";")
	switch strings.TrimSpace(typ) {
	case "application/json":
		var reply chatFinish
		return !t.truncated && json.Unmarshal(t.data, &reply) == nil && reply.tools()
	case "text/event-stream":
		// Chat Completions sends one JSON object per data line, then
		// optionally a usage frame with no choices, then [DONE].
		data := t.data
		if t.truncated {
			_, data, _ = bytes.Cut(data, []byte("\n"))
		}
		lines := bytes.Split(bytes.TrimSpace(data), []byte("\n"))
		if !bytes.Equal(bytes.TrimSpace(lines[len(lines)-1]), []byte("data: [DONE]")) {
			return false
		}
		for i := len(lines) - 2; i >= 0; i-- {
			line := bytes.TrimSpace(lines[i])
			if len(line) == 0 || line[0] == ':' {
				continue
			}
			raw, ok := bytes.CutPrefix(line, []byte("data:"))
			if !ok {
				return false
			}
			var frame chatFinish
			if json.Unmarshal(raw, &frame) != nil {
				return false
			}
			if len(frame.Choices) == 0 && len(frame.Usage) > 0 {
				continue
			}
			return frame.tools()
		}
	}
	return false
}
