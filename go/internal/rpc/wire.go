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
	data := fmt.Appendf(nil, `{"exit":%d%s,"command":%s}`, rc, needs, arr(command))
	return rpcError(id, rc, msg, data)
}

func output(id []byte, member string, v []byte) []byte {
	b := []byte(`{"jsonrpc":"2.0","method":"call.output","params":{"id":`)
	b = append(b, id...)
	b = append(b, ',', '"')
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
