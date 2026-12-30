package rpc

import (
	"bytes"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
)

var intRE = regexp.MustCompile(`^(0|-?[1-9][0-9]{0,14})$`)

// field is one member of a JSON object, in the order written.
type field struct {
	Key string
	Raw json.RawMessage
}

// object reads a JSON object's members in order; false when it is no object or a key repeats.
func object(raw []byte) ([]field, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return nil, false
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, false
	}
	var out []field
	seen := map[string]bool{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, false
		}
		k, ok := tok.(string)
		if !ok || seen[k] {
			return nil, false
		}
		seen[k] = true
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return nil, false
		}
		out = append(out, field{k, v})
	}
	if _, err := dec.Token(); err != nil {
		return nil, false
	}
	if _, err := dec.Token(); err == nil {
		return nil, false // something after the object
	}
	return out, true
}

// scalar is a string's or a number's text, as yq's tostring gives it; false for anything else
// (and for a string holding a NUL, which no argv word can)
func scalar(raw json.RawMessage) (string, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return "", false
	}
	switch c := raw[0]; {
	case c == '"':
		var s string
		if json.Unmarshal(raw, &s) != nil || strings.ContainsRune(s, 0) {
			return "", false
		}
		return s, true
	case c == '-' || (c >= '0' && c <= '9'):
		// an integer as written (yq's tostring of it); a fraction, an exponent or a long one yq
		// writes its own way (1.50 is 1.5): the CLI's
		if !intRE.Match(raw) {
			return "", false
		}
		return string(raw), true
	}
	return "", false
}

// values is one param's words: a scalar, or (when seq) an array of them
func values(raw json.RawMessage, one, seq bool) ([]string, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) > 0 && raw[0] == '[' {
		if !seq {
			return nil, false
		}
		var items []json.RawMessage
		if json.Unmarshal(raw, &items) != nil {
			return nil, false
		}
		out := make([]string, 0, len(items))
		for _, it := range items {
			s, ok := scalar(it)
			if !ok {
				return nil, false
			}
			out = append(out, s)
		}
		return out, true
	}
	if !one {
		return nil, false
	}
	s, ok := scalar(raw)
	if !ok {
		return nil, false
	}
	return []string{s}, true
}

func isNull(raw json.RawMessage) bool { return string(bytes.TrimSpace(raw)) == "null" }

// Argv maps params (streaming taken out) to the command's argv after the tool, as `<tool> __argv`
// does (methods.sh, cli_method_argv): the tool's other words and the command's, the options in
// the order given, a -- when an argument starts with - (a passthrough command's: before the first
// argument with such a value, unless it is the first, so `exec s -- wget -qO- url`), the
// arguments in the order declared,
// the passthrough words. It also says the grant of this run (a read with its
// --grant-write-if param given is a write). false: not as __argv would map it (an unknown param,
// a wrong type, a missing or out-of-order argument): the CLI answers that request.
func (m *Method) Argv(params []field) (argv []string, grant string, ok bool) {
	var opts, pass []string
	given := map[string]bool{}
	args := map[string][]string{}
	for _, f := range params {
		i, known := m.byName[f.Key]
		if !known {
			return nil, "", false
		}
		if isNull(f.Raw) {
			continue
		}
		p := m.Params[i]
		given[p.Name] = true
		switch p.Kind {
		case "flag", "yes":
			switch string(bytes.TrimSpace(f.Raw)) {
			case "true":
				if p.Kind == "yes" {
					opts = append(opts, "-y")
				} else {
					opts = append(opts, p.Option)
				}
			case "false":
			default:
				return nil, "", false
			}
		case "value":
			vs, ok := values(f.Raw, true, p.Many)
			if !ok {
				return nil, "", false
			}
			for _, v := range vs {
				if strings.HasPrefix(p.Option, "--") {
					opts = append(opts, p.Option+"="+v)
				} else {
					opts = append(opts, p.Option, v)
				}
			}
		case "filter":
			vs, ok := values(f.Raw, true, true)
			if !ok {
				return nil, "", false
			}
			for _, v := range vs {
				opts = append(opts, p.Option+"="+v)
			}
		case "list":
			vs, ok := values(f.Raw, true, true)
			if !ok {
				return nil, "", false
			}
			opts = append(opts, p.Option+"="+strings.Join(vs, ","))
		case "passthrough":
			vs, ok := values(f.Raw, false, true)
			if !ok {
				return nil, "", false
			}
			pass = vs
		case "arg":
			vs, ok := values(f.Raw, true, p.Many)
			if !ok || len(vs) == 0 {
				return nil, "", false
			}
			args[p.Name] = vs
		default:
			return nil, "", false
		}
	}
	var pos []string
	dash := false
	gap := false
	for _, p := range m.Params {
		if p.Kind != "arg" {
			continue
		}
		if !given[p.Name] {
			if p.Required {
				return nil, "", false
			}
			gap = true
			continue
		}
		if gap {
			return nil, "", false
		}
		for i, v := range args[p.Name] {
			if strings.HasPrefix(v, "-") && !dash {
				dash = true
				if at := len(pos) - i; m.pass && at > 0 {
					// before this argument's values, after the command's own first ones: what
					// follows is the passed command's (exec s -- wget -qO- url)
					pos = slices.Insert(pos, at, "--")
				}
			}
			pos = append(pos, v)
		}
	}
	// a read whose --grant-write-if param is given at all is taken as a write (__argv makes it one
	// when the flag is set): under the read grant the CLI answers it
	grant = m.Grant
	if grant == "read" && m.WriteIf != "" && given[m.WriteIf] {
		grant = "write"
	}
	argv = append(argv, m.Prefix...)
	argv = append(argv, m.Command...)
	argv = append(argv, opts...)
	if dash && !m.pass {
		argv = append(argv, "--")
	}
	argv = append(argv, pos...)
	argv = append(argv, pass...)
	return argv, grant, true
}
