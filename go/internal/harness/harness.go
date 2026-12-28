// Package harness builds the command line, the extra environment and the files of one run for
// each agent CLI anfsd starts (one file each), and reads a run's output for its summary. Nothing
// here starts anything: the supervisor does.
//
// What a dispatched agent may reach is handed over as each CLI allows (anfs-io/docs,
// units/agents/02-daemon/plan.md, 5): claude enforces read and write per path and confines Bash
// writes with its sandbox; opencode has one permission for outside the project; antigravity a
// sandbox and directories, no read/write split; pi nothing. anfsd never passes a flag that skips
// permissions.
package harness

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Never are the commands no rule opens: outside the toolkit, so no grant says them (push is the
// person's, or anfsd's on an approval: 04). Denied to every harness that can deny, and said in
// every footer.
// `anfs rpc` is the toolkit API itself: a run that piped a request to it would run any method.
var Never = []string{"git push", "gh", "sudo", "launchctl", "systemctl", "anfs rpc"}

// Denied are the commands a dispatched agent may not run (anfs-x11ls): Never, then every command
// of the toolkit that needs more than the read grant (Spec.Writes, from the toolkit's method
// table: rpc.discover's x-anfs-grant), less those the rule's tools: open by name
// (Bash(wim new:*) opens `wim new`; a bare Bash opens none). So what an agent may run is derived
// from the commands' own declarations: a command renamed or added is denied until a rule names
// it, never opened by a list here falling behind. agm message answers approvals: a run never does
// (it also refuses with ANFS_RUN set).
func Denied(s Spec) []string {
	out := append([]string{}, Never...)
	for _, w := range s.Writes {
		if !opens(s.Tools, w) {
			out = append(out, w)
		}
	}
	return out
}

// opens says whether a tools: entry names the command: Bash(<cmd>) or Bash(<cmd>:*) for it or a
// prefix of its words (Bash(dsm notice:*) opens dsm notice post)
func opens(tools []string, cmd string) bool {
	for _, t := range tools {
		if !strings.HasPrefix(t, "Bash(") || !strings.HasSuffix(t, ")") {
			continue
		}
		p := strings.TrimSuffix(strings.TrimSuffix(strings.TrimPrefix(t, "Bash("), ")"), ":*")
		p = strings.TrimSpace(p)
		if p != "" && (cmd == p || strings.HasPrefix(cmd, p+" ")) {
			return true
		}
	}
	return false
}

// DefaultTools are what a run of a rule that declares no tools: gets (anfs-f03d): reading and
// searching, nothing that writes or runs a command. A run publishes nothing itself: anfsd says
// run.* for it, and a run's own events come from the anfs tools its Bash rules allow.
var DefaultTools = []string{"Read", "Grep", "Glob"}

// FileTools are the tools whose paths anfsd gives (the job, anfsd.access): a tools: entry names them
// bare; Read covers Grep and Glob, Edit covers NotebookEdit (Claude Code's permission rules).
var FileTools = map[string]bool{"Read": true, "Grep": true, "Glob": true, "Edit": true, "Write": true, "NotebookEdit": true}

// LimitsTools says whether a harness can be held to a declared tool set: claude only (--tools,
// --allowedTools). anfsd runs no other (space: unavailable) rather than one with every tool.
func LimitsTools(h string) bool { return h == "claude" }

// SummaryMax is the most bytes of the final answer run.completed carries.
const SummaryMax = 1500

// Spec is one run, as the supervisor knows it.
type Spec struct {
	Harness   string // claude, opencode, pi, antigravity
	Model     string
	BudgetUSD float64
	Name      string // <rule>:<run id's last 8>
	Prompt    string
	Cwd       string        // the job, or the space's directory
	RunDir    string        // where the run's files go
	Timeout   time.Duration // the rule's
	Write     []string      // absolute: the job, its TMPDIR, anfsd.access write paths
	Read      []string      // absolute: the space's directory, anfsd.access read paths
	Args      []string      // the rule's args:
	// Spool is the run's own events directory ($ANFS_EVENT_SPOOL_DIR, 02d): writable by its shell
	// only (anfs_event_log), never by a harness's file tools
	Spool string
	// Home is the HOME the run gets: claude's settings name the person's own files under it (the
	// user CLAUDE.md excluded, the credential files unreadable)
	Home string
	// Secrets are the files and directories the run's shell may not read (Secrets()): claude's
	// sandbox.filesystem.denyRead; the other harnesses cannot deny a read
	Secrets []string
	// Bare is ANFS_ANFSD_CLAUDE_BARE=on: claude --bare (API-key hosts only)
	Bare bool
	// Tools is what the run may use (the rule's tools:; nil: DefaultTools), DisallowedTools what
	// it may not besides Denied (anfs-f03d)
	Tools           []string
	DisallowedTools []string
	// Writes are the toolkit's commands the read grant does not run, as a command line says them
	// (ppm install, anfs package install): the method table's (rpc.Table.Writes). Denied(s)
	Writes []string
}

// ProtectedWrite are the person's files a run may never write (the machine's anfs settings:
// ~/.config/anfs, machine.yml and the sources' and organizations' lists among them). claude
// enforces it twice: sandbox.filesystem.denyWrite for its shell and Edit/Write deny rules for
// its file tools. KNOWN GAP: antigravity and pi have no way to deny a write path (as they cannot
// deny a read: Spec.Secrets), so a run of either could write there; recorded, not fixed.
func ProtectedWrite(home string) []string {
	if home == "" {
		return nil
	}
	return []string{home + "/.config/anfs"}
}

// Secrets are a host's credential files a run must not read (02d): the SSH keys, gh's and git's
// tokens, netrc, Claude Code's own credentials, the bus's passwords in STATE (a run with them
// could publish past anfsd's stamp), and the toolkit API's tokens (04: a run with one could
// answer through the ui's grant). state is XDG_STATE_HOME.
func Secrets(home, state string) []string {
	if state == "" {
		state = home + "/.local/state"
	}
	return []string{
		home + "/.ssh",
		home + "/.config/gh",
		home + "/.git-credentials",
		home + "/.netrc",
		home + "/.claude/.credentials.json",
		state + "/anfs/tools/nats",
		state + "/anfs/rpc",
	}
}

// Cmd is what to run: argv (argv[0] the program), more environment, files to write in RunDir.
type Cmd struct {
	Argv  []string
	Env   []string
	Files map[string][]byte
}

// Build is the command for the spec's harness.
func Build(s Spec) (Cmd, error) {
	switch s.Harness {
	case "claude":
		return claude(s)
	case "opencode":
		return opencode(s)
	case "pi":
		return pi(s)
	case "antigravity":
		return antigravity(s)
	}
	return Cmd{}, fmt.Errorf("no harness %q", s.Harness)
}

// Summary is the final answer in a run's output, cut to SummaryMax bytes.
func Summary(harness string, out []byte) string {
	var s string
	switch harness {
	case "claude":
		s = claudeSummary(out)
	case "opencode":
		s = opencodeSummary(out)
	case "pi":
		s = piSummary(out)
	default:
		s = string(out)
	}
	return Cut(strings.TrimSpace(s), SummaryMax)
}

// Cut keeps the last n bytes of s (the end of an answer is its summary), on a rune boundary.
func Cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	s = s[len(s)-n:]
	for i := 0; i < len(s) && i < 4; i++ {
		if s[i]&0xC0 != 0x80 {
			return s[i:]
		}
	}
	return s
}

// Render turns a run's output into text for a person (agm session logs): claude's stream-json,
// opencode's and pi's JSON events; anything that is not JSON as it is.
func Render(harness string, line []byte) string {
	line = bytes.TrimSpace(line)
	if len(line) == 0 || line[0] != '{' {
		return string(line)
	}
	var m map[string]any
	if json.Unmarshal(line, &m) != nil {
		return string(line)
	}
	switch harness {
	case "claude":
		return claudeRender(m)
	}
	if t := textOf(m); t != "" {
		return t
	}
	return ""
}

// textOf finds an assistant's text in the shapes opencode and pi print
func textOf(m map[string]any) string {
	if p, ok := m["part"].(map[string]any); ok {
		if t, _ := p["type"].(string); t == "text" {
			s, _ := p["text"].(string)
			return s
		}
	}
	if msg, ok := m["message"].(map[string]any); ok {
		if r, _ := msg["role"].(string); r == "assistant" {
			return contentText(msg["content"])
		}
	}
	return ""
}

func contentText(c any) string {
	switch v := c.(type) {
	case string:
		return v
	case []any:
		var b strings.Builder
		for _, e := range v {
			if em, ok := e.(map[string]any); ok {
				if t, _ := em["type"].(string); t == "text" {
					s, _ := em["text"].(string)
					if b.Len() > 0 {
						b.WriteString("\n")
					}
					b.WriteString(s)
				}
			}
		}
		return b.String()
	}
	return ""
}

// lastText is the last assistant text among JSON lines
func lastText(out []byte) string {
	last := ""
	for _, l := range bytes.Split(out, []byte("\n")) {
		l = bytes.TrimSpace(l)
		if len(l) == 0 || l[0] != '{' {
			continue
		}
		var m map[string]any
		if json.Unmarshal(l, &m) != nil {
			continue
		}
		if t := textOf(m); strings.TrimSpace(t) != "" {
			last = t
		}
	}
	return last
}

// writable and readable paths, deduplicated, sorted (golden files stay stable)
func uniq(ps []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, p := range ps {
		if p != "" && !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

func budget(f float64) string {
	return strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.2f", f), "0"), ".")
}
