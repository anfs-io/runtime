// Package rpc is the toolkit API served by anfsd (anfs-rgori): `anfs rpc`'s wire (JSON-RPC 2.0, a
// request per line, the token line first on TCP; the kernel's AGENTS.md, "The toolkit API"), from
// one resident process instead of one `anfs rpc` per connection.
//
// The CLI keeps the logic. The method table is the CLI's own (`anfs __rpctable`: rpc.discover's
// OpenRPC document, each tool's executable, the files whose change makes it stale), loaded once
// and again when one of those files changed or on Reload (SIGHUP, a source pulled), and the
// answer to rpc.discover with no params. A request the table answers (a tool's method, its
// params mapped as the declaration says, under a grant that allows it) runs
// exactly one process, the tool with --json and its argv, and the tool's JSON is passed through;
// every other line (the built-ins, a refusal, a param that does not map, a malformed request, a
// method the table lacks) goes to `anfs rpc --grant <the connection's>` as it is, its lines
// relayed. So the server only runs what `anfs rpc` would run, as it would run it, and every
// refusal and message is still the CLI's.
//
// Two things the table declares change only where an answer comes from, never what it is
// (keel, anfs-klmu0; lifeboat Q4): a method a package declares served by a resident server
// (x-anfs-served-by, the table's servers: its socket) is forwarded there first, and the tool run
// when the server refuses it in any way (forward.go); a read declared cacheable by store
// (x-anfs-cache: store) is answered from what an earlier run gave while every store it names is at
// the version it was read at (cache.go). anfsd names no tool and no server: both are the
// packages' declarations.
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
	"path/filepath"
	"sort"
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
	Tool    string   // that word (agm for agm job's methods): the command's first word in an error
	Prefix  []string // the tool's other words (work), before the command's
	Command []string // the command's words as declared (test-notify)
	Grant   string   // read, write or terminal
	WriteIf string   // the param that makes a read a write (logs follow)
	Params  []Param
	// ServedBy is the resident server a package declares the method served by
	// (x-anfs-served-by): its read is forwarded to that server's socket, the tool run when the
	// server refuses it (forward.go)
	ServedBy string
	// Cache is how its read may be kept (x-anfs-cache): "store", by the versions of the stores it
	// names (cache.go)
	Cache string
	// ToolVersion is its tool's version (x-anfs-tools.<tool>.version): part of a kept read's key
	ToolVersion string
	// Timeout is the most a call of it may ask to run (x-anfs-timeout, cli_cmd --timeout); 0: the
	// table's default is its most
	Timeout time.Duration
	// Sensitive are the options whose value its command line masks wherever it leaves the server
	// (x-anfs-sensitive, cli_cmd --sensitive): every one its tool declares, whichever command, as
	// the tool's log masks them (cli.sh's _cli_log_argv; mask.go)
	Sensitive map[string]bool
	byName    map[string]int
	pass      bool
}

// Resident is a server a package keeps running, as the table names it (servers.<name>): its
// socket, resolved by core from the paths register.
type Resident struct {
	Socket string `json:"socket"`
}

// Table is the methods by name and what makes them stale.
type Table struct {
	Methods map[string]*Method
	Version string // info.version
	// Timeout is a call's limit unless it asks (info.x-anfs-timeout: the CLI's ANFS_RPC_TIMEOUT,
	// the one place the default is said)
	Timeout time.Duration
	// Commands are every method of the document, the ones the server leaves to the CLI too: the
	// command line each is (its tool's words, then the command's) and its grant
	Commands []Command
	// Aliases are anfs's forwarders, `anfs <noun>` for a tool (anfs package: ppm)
	Aliases map[string]string
	// Servers are the resident servers the table names (servers), by name
	Servers map[string]Resident
	// Discover is rpc.discover's document as the CLI gave it, byte for byte (`anfs __rpctable`'s
	// discover: what `anfs rpc` answers rpc.discover with no params, every tool's __schema
	// composed): the answer to that request while the table is current (server.go, discover)
	Discover json.RawMessage
	watch    map[string]stamp
}

// Command is one method as a command line says it, and the grant it needs.
type Command struct {
	Line    string // ppm install, agm job new
	Grant   string // read, write or terminal
	WriteIf string // the option that makes a read a write (logs follow)
}

// Writes are the command lines the read grant does not run (write, terminal, or any grant the
// table does not know), each also as anfs's forwarders say it (anfs package install), sorted:
// what a dispatched run is denied unless its rule names it (harness.Denied). A read that is a
// write only with an option (logs -f) is a read: it follows, it changes nothing. Every tool's
// implode too, which the document never lists.
func (t *Table) Writes() []string {
	tools := map[string]bool{}
	var base []string
	for _, c := range t.Commands {
		if w := strings.Fields(c.Line); len(w) > 0 {
			tools[w[0]] = true
		}
		if c.Grant != "read" {
			base = append(base, c.Line)
		}
	}
	// implode is never in the document (the API refuses it), and is every tool's
	for tool := range tools {
		base = append(base, tool+" implode")
	}
	seen := map[string]bool{}
	var out []string
	add := func(l string) {
		if !seen[l] {
			seen[l] = true
			out = append(out, l)
		}
	}
	for _, l := range base {
		add(l)
		w := strings.Fields(l)
		for noun, tool := range t.Aliases {
			if len(w) > 1 && w[0] == tool && tool != "anfs" {
				add("anfs " + noun + " " + strings.Join(w[1:], " "))
			}
		}
	}
	sort.Strings(out)
	return out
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
			Timeout *int   `json:"x-anfs-timeout"`
		} `json:"info"`
		Methods []rawMethod `json:"methods"`
		Tools   map[string]struct {
			Version string `json:"version"`
		} `json:"x-anfs-tools"`
	} `json:"discover"`
	Bins    map[string]string   `json:"bins"`
	Aliases map[string]string   `json:"aliases"`
	Servers map[string]Resident `json:"servers"`
	Watch   []string            `json:"watch"`
}

type rawMethod struct {
	Name     string     `json:"name"`
	Command  string     `json:"x-anfs-command"`
	Tool     string     `json:"x-anfs-tool"`
	Grant    string     `json:"x-anfs-grant"`
	WriteIf  string     `json:"x-anfs-write-if"`
	ServedBy string     `json:"x-anfs-served-by"`
	Cache    string     `json:"x-anfs-cache"`
	Timeout  int        `json:"x-anfs-timeout"`
	Params   []rawParam `json:"params"`
}

type rawParam struct {
	Name      string `json:"name"`
	Required  bool   `json:"required"`
	Kind      string `json:"x-anfs-param"`
	Option    string `json:"x-anfs-option"`
	Sensitive bool   `json:"x-anfs-sensitive"`
	Schema    struct {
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
	if raw.Discover.Info.Timeout == nil || *raw.Discover.Info.Timeout < 0 {
		return nil, errors.New("the method table says no default time limit (info.x-anfs-timeout)")
	}
	var doc struct {
		Discover json.RawMessage `json:"discover"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("the method table: %w", err)
	}
	t := &Table{Methods: map[string]*Method{}, Version: raw.Discover.Info.Version, Aliases: raw.Aliases, Discover: doc.Discover,
		Servers: map[string]Resident{}, watch: map[string]stamp{},
		Timeout: time.Duration(*raw.Discover.Info.Timeout) * time.Second}
	for name, r := range raw.Servers {
		if r.Socket != "" && filepath.IsAbs(r.Socket) {
			t.Servers[name] = r
		}
	}
	for _, p := range raw.Watch {
		t.watch[p] = stampOf(p)
	}
	// each tool's secrets (its words, anfs bus apart from anfs): the options any of its methods
	// declares sensitive, the ones the server leaves to the CLI too
	sensitive := map[string]map[string]bool{}
	for _, rm := range raw.Discover.Methods {
		for _, rp := range rm.Params {
			if rp.Sensitive && strings.HasPrefix(rp.Option, "--") {
				tool := strings.Join(strings.Fields(rm.Tool), " ")
				if sensitive[tool] == nil {
					sensitive[tool] = map[string]bool{}
				}
				sensitive[tool][rp.Option] = true
			}
		}
	}
	for _, rm := range raw.Discover.Methods {
		if m := method(rm, raw.Bins); m != nil {
			m.ToolVersion = raw.Discover.Tools[rm.Tool].Version
			m.Sensitive = sensitive[strings.Join(strings.Fields(rm.Tool), " ")]
			if _, ok := t.Servers[m.ServedBy]; !ok {
				m.ServedBy = "" // no socket for it: the tool's, as before
			}
			t.Methods[m.Name] = m
		}
		if line := strings.Join(append(strings.Fields(rm.Tool), strings.Fields(rm.Command)...), " "); rm.Tool != "" && rm.Command != "" {
			t.Commands = append(t.Commands, Command{Line: line, Grant: rm.Grant, WriteIf: rm.WriteIf})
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
		Grant: rm.Grant, WriteIf: rm.WriteIf, ServedBy: rm.ServedBy, Cache: rm.Cache, byName: map[string]int{}}
	if rm.Timeout > 0 {
		m.Timeout = time.Duration(rm.Timeout) * time.Second
	}
	for _, rp := range rm.Params {
		if (rp.Name == "streaming" || rp.Name == "rpc_timeout") && rp.Kind == "" {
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
