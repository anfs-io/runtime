// Package rpc is the toolkit API served by anfsd (anfs-rgori): `anfs rpc`'s wire (JSON-RPC 2.0, a
// request per line, the token line first on TCP; the kernel's AGENTS.md, "The toolkit API"), from
// one resident process instead of one `anfs rpc` per connection.
//
// The CLI keeps the logic. The method table is the CLI's own (`anfs __rpctable`: rpc.discover's
// OpenRPC document, each tool's executable, the files whose change makes it stale), loaded once
// and again when one of those files changed or on Reload (SIGHUP). A request the table answers
// (a tool's method, its params mapped as the declaration says, under a grant that allows it) runs
// exactly one process, the tool with --json and its argv, and the tool's JSON is passed through;
// every other line (the built-ins, a refusal, a param that does not map, a malformed request, a
// method the table lacks) goes to `anfs rpc --grant <the connection's>` as it is, its lines
// relayed. So the server only runs what `anfs rpc` would run, as it would run it, and every
// refusal and message is still the CLI's.
//
// A connection serves many requests, several at once (each in its own goroutine; a response is
// one line, written whole); at most Max runs at once over all connections.
package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

// Param is how one param maps to the argv (methods.sh's x-anfs-param, x-anfs-option).
type Param struct {
	Name     string
	Kind     string // flag, value, filter, list, arg, yes, passthrough
	Option   string // --dry-run, -n (flag, value), --key (filter, list)
	Many     bool   // a repeatable value option, an argument with ...
	Required bool   // an argument not in [..]
}

// Method is one method the server runs itself.
type Method struct {
	Name    string
	Bin     string   // the executable of the tool's first word
	Tool    string   // that word (anfs for anfs work's methods): the command's first word in an error
	Prefix  []string // the tool's other words (work), before the command's
	Command []string // the command's words as declared (test-notify)
	Grant   string   // read, write or terminal
	WriteIf string   // the param that makes a read a write (logs follow)
	Params  []Param
	byName  map[string]int
	pass    bool
}

// Table is the methods by name and what makes them stale.
type Table struct {
	Methods map[string]*Method
	Version string // info.version
	watch   map[string]stamp
}

type stamp struct {
	mod  time.Time
	size int64
	ok   bool
}

func stampOf(path string) stamp {
	fi, err := os.Stat(path)
	if err != nil {
		return stamp{}
	}
	return stamp{mod: fi.ModTime(), size: fi.Size(), ok: true}
}

// Stale says whether a file the table was made from changed since.
func (t *Table) Stale() bool {
	for p, s := range t.watch {
		if stampOf(p) != s {
			return true
		}
	}
	return false
}

type rawTable struct {
	Discover struct {
		Info struct {
			Version string `json:"version"`
		} `json:"info"`
		Methods []rawMethod `json:"methods"`
	} `json:"discover"`
	Bins  map[string]string `json:"bins"`
	Watch []string          `json:"watch"`
}

type rawMethod struct {
	Name    string     `json:"name"`
	Command string     `json:"x-anfs-command"`
	Tool    string     `json:"x-anfs-tool"`
	Grant   string     `json:"x-anfs-grant"`
	WriteIf string     `json:"x-anfs-write-if"`
	Params  []rawParam `json:"params"`
}

type rawParam struct {
	Name     string `json:"name"`
	Required bool   `json:"required"`
	Kind     string `json:"x-anfs-param"`
	Option   string `json:"x-anfs-option"`
	Schema   struct {
		Arg    string `json:"x-anfs-arg"`
		Repeat bool   `json:"x-anfs-repeat"`
	} `json:"schema"`
}

var kinds = map[string]bool{"flag": true, "value": true, "filter": true, "list": true, "arg": true, "yes": true, "passthrough": true}

// ParseTable reads `anfs __rpctable`'s object. A method whose params do not all say how they map
// (an older methods.sh), or whose tool has no executable, is left out: the CLI answers it.
func ParseTable(data []byte) (*Table, error) {
	var raw rawTable
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("the method table: %w", err)
	}
	if len(raw.Discover.Methods) == 0 {
		return nil, errors.New("the method table has no methods")
	}
	t := &Table{Methods: map[string]*Method{}, Version: raw.Discover.Info.Version, watch: map[string]stamp{}}
	for _, p := range raw.Watch {
		t.watch[p] = stampOf(p)
	}
	for _, rm := range raw.Discover.Methods {
		if m := method(rm, raw.Bins); m != nil {
			t.Methods[m.Name] = m
		}
	}
	return t, nil
}

func method(rm rawMethod, bins map[string]string) *Method {
	words := strings.Fields(rm.Tool)
	cmd := strings.Fields(rm.Command)
	if len(words) == 0 || len(cmd) == 0 || bins[words[0]] == "" || cmd[len(cmd)-1] == "implode" {
		return nil
	}
	if words[0] == "anfs" && len(words) == 1 && cmd[0] == "rpc" {
		return nil
	}
	switch rm.Grant {
	case "read", "write", "terminal":
	default:
		return nil
	}
	m := &Method{Name: rm.Name, Bin: bins[words[0]], Tool: words[0], Prefix: words[1:], Command: cmd,
		Grant: rm.Grant, WriteIf: rm.WriteIf, byName: map[string]int{}}
	for _, rp := range rm.Params {
		if rp.Name == "streaming" && rp.Kind == "" {
			continue // the API's, not the command's
		}
		if !kinds[rp.Kind] || rp.Name == "" {
			return nil
		}
		p := Param{Name: rp.Name, Kind: rp.Kind, Option: rp.Option, Required: rp.Required}
		switch rp.Kind {
		case "flag", "value", "filter", "list":
			if !strings.HasPrefix(rp.Option, "-") {
				return nil
			}
		}
		switch rp.Kind {
		case "value":
			p.Many = rp.Schema.Repeat
		case "arg":
			p.Many = strings.Contains(rp.Schema.Arg, "...")
		case "passthrough":
			m.pass = true
		}
		if _, dup := m.byName[p.Name]; dup {
			return nil
		}
		m.byName[p.Name] = len(m.Params)
		m.Params = append(m.Params, p)
	}
	if m.WriteIf != "" {
		i, ok := m.byName[m.WriteIf]
		if !ok || m.Params[i].Kind != "flag" {
			return nil
		}
	}
	return m
}

// LoadTable runs `<anfs> __rpctable` (within timeout) and parses what it prints.
func LoadTable(ctx context.Context, anfs string, env []string, timeout time.Duration) (*Table, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, anfs, "__rpctable")
	cmd.Env = env
	cmd.Stdin = nil
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	setGroup(cmd)
	cmd.Cancel = func() error { return killGroup(cmd, true) }
	cmd.WaitDelay = 2 * time.Second
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(lastLine(errb.Bytes()))
		if msg != "" {
			return nil, fmt.Errorf("%s __rpctable: %v: %s", anfs, err, msg)
		}
		return nil, fmt.Errorf("%s __rpctable: %v", anfs, err)
	}
	return ParseTable(out.Bytes())
}
