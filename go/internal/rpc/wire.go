package rpc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// The error codes `anfs rpc` answers with that the server makes itself (the rest are the CLI's).
const (
	codeUnauthorized = -32001
	codeTimedOut     = 124
	codeTerminal     = 77
)

// str is a JSON string as `anfs rpc` writes one (_rpc_str): \\ \" \n \r \t escaped, every other
// control character \u00XX, the rest the bytes as they are
func str(s string) []byte {
	b := make([]byte, 0, len(s)+2)
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '\\':
			b = append(b, '\\', '\\')
		case c == '"':
			b = append(b, '\\', '"')
		case c == '\n':
			b = append(b, '\\', 'n')
		case c == '\r':
			b = append(b, '\\', 'r')
		case c == '\t':
			b = append(b, '\\', 't')
		case c < 0x20:
			b = append(b, fmt.Sprintf("\\u%04x", c)...)
		default:
			b = append(b, c)
		}
	}
	return append(b, '"')
}

// arr is a JSON array of strings (_rpc_arr)
func arr(words []string) []byte {
	b := []byte{'['}
	for i, w := range words {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, str(w)...)
	}
	return append(b, ']')
}

func result(id []byte, res []byte) []byte {
	b := make([]byte, 0, len(res)+len(id)+40)
	b = append(b, `{"jsonrpc":"2.0","id":`...)
	b = append(b, id...)
	b = append(b, `,"result":`...)
	b = append(b, res...)
	return append(b, '}', '\n')
}

func rpcError(id []byte, code int, msg string, data []byte) []byte {
	b := []byte(`{"jsonrpc":"2.0","id":`)
	b = append(b, id...)
	b = append(b, `,"error":{"code":`...)
	b = strconv.AppendInt(b, int64(code), 10)
	b = append(b, `,"message":`...)
	b = append(b, str(msg)...)
	if data != nil {
		b = append(b, `,"data":`...)
		b = append(b, data...)
	}
	return append(b, '}', '}', '\n')
}

// exitError is a run's failure (_rpc_exit): the code its exit status, data {exit, command}, 77's
// needs: terminal
func exitError(id []byte, rc int, command []string, msg string) []byte {
	return exitErrorData(id, rc, command, msg, nil)
}

// StderrMax is how much of a failed run's stderr its error's data carries: its last 64 KiB
const StderrMax = 64 << 10

// failure is what a failed run's stderr says (anfs rpc's _rpc_failure, the same): the reason, the
// tool's own field error's members, and its next: hint. A field error ({"error", "field",
// "code"}: cli_field_err under --json) gives the reason and the two; else the reason is the last
// line that is not white space or a next:. The hint is the last next: line's command.
type failure struct {
	reason, field, code, next string
}

func failureOf(stderr []byte) failure {
	var f failure
	var jsonErr bool
	for _, l := range bytes.Split(stderr, []byte{'\n'}) {
		t := bytes.TrimSpace(l)
		switch {
		case len(t) == 0:
		case bytes.HasPrefix(t, []byte("next: ")):
			f.next = string(bytes.TrimSpace(t[len("next: "):]))
		case t[0] == '{' && t[len(t)-1] == '}':
			var e struct {
				Error *string         `json:"error"`
				Field json.RawMessage `json:"field"`
				Code  json.RawMessage `json:"code"`
			}
			if json.Unmarshal(t, &e) == nil && e.Error != nil {
				f.reason, f.field, f.code, jsonErr = *e.Error, jsonString(e.Field), jsonString(e.Code), true
				continue
			}
			fallthrough
		default:
			if !jsonErr {
				f.reason = string(l)
			}
		}
	}
	return f
}

// jsonString is a JSON string's value; "" for anything else
func jsonString(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return ""
	}
	return s
}

// exitErrorStderr is a run's failure from its stderr: the message its reason (failureOf), data
// its stderr whole (its last StderrMax bytes, one newline off its end), and the field error's
// field and code and the next: hint each a member, so a caller has the tool's own refusal
// (anfs rpc's _rpc_exit)
func exitErrorStderr(id []byte, rc int, command []string, stderr []byte) []byte {
	if len(stderr) > StderrMax {
		stderr = stderr[len(stderr)-StderrMax:]
	}
	stderr = bytes.TrimSuffix(stderr, []byte{'\n'})
	f := failureOf(stderr)
	extra := fmt.Appendf(nil, `,"stderr":%s`, str(string(stderr)))
	for _, m := range [][2]string{{"field", f.field}, {"code", f.code}, {"next", f.next}} {
		if m[1] != "" {
			extra = fmt.Appendf(extra, `,"%s":%s`, m[0], str(m[1]))
		}
	}
	return exitErrorData(id, rc, command, f.reason, extra)
}

// exitErrorData is a run's failure: data {exit, needs (77), command, then extra's members}
func exitErrorData(id []byte, rc int, command []string, msg string, extra []byte) []byte {
	needs := ""
	if rc == codeTerminal {
		needs = `,"needs":"terminal"`
		if msg == "" {
			msg = "needs a terminal"
		}
	}
	if msg == "" {
		msg = fmt.Sprintf("exit %d", rc)
	}
	data := fmt.Appendf(nil, `{"exit":%d%s,"command":%s`, rc, needs, arr(command))
	data = append(data, extra...)
	data = append(data, '}')
	return rpcError(id, rc, msg, data)
}

// output is a streaming call's line: its stream (stdout, stderr), then out (text) or data (an
// action's JSON object)
func output(id []byte, stream, member string, v []byte) []byte {
	b := []byte(`{"jsonrpc":"2.0","method":"call.output","params":{"id":`)
	b = append(b, id...)
	b = append(b, `,"stream":"`...)
	b = append(b, stream...)
	b = append(b, '"', ',', '"')
	b = append(b, member...)
	b = append(b, '"', ':')
	b = append(b, v...)
	return append(b, '}', '}', '\n')
}

// compact is one JSON value on one line (the response is a line); the value itself unchanged
func compact(raw []byte) ([]byte, bool) {
	if bytes.IndexByte(raw, '\n') < 0 && bytes.IndexByte(raw, '\r') < 0 {
		return bytes.TrimSpace(raw), true
	}
	var b bytes.Buffer
	if json.Compact(&b, raw) != nil {
		return nil, false
	}
	return b.Bytes(), true
}

// one is the single JSON value raw holds (white space around it only); false for none, several,
// or something that does not parse
func one(raw []byte) ([]byte, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	var v json.RawMessage
	if dec.Decode(&v) != nil {
		return nil, false
	}
	rest := raw[dec.InputOffset():]
	if len(bytes.TrimSpace(rest)) != 0 {
		return nil, false
	}
	return compact(v)
}
