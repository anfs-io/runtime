package space

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
)

// every program is found but the ones named missing
func env(t *testing.T, missing ...string) Env {
	home := t.TempDir()
	return Env{
		Home:   home,
		Getenv: func(k string) string { return map[string]string{"NOTES": "/srv/notes", "HOME": home}[k] },
		LookPath: func(p string) (string, error) {
			for _, m := range missing {
				if m == p {
					return "", os.ErrNotExist
				}
			}
			return "/bin/" + p, nil
		},
	}
}

const full = `id: abcde23456
---
repositories: []
wsm: {on_enter: ask}
psm: {skills: [anfs/dsm]}
agm:
  agents:
    maintainer:
      harness: claude
      model: opus
      concurrency: 2
      queue: 3
      budget_usd: 5
  hooks: {start: {read: [CONTEXT.md]}}
  mcp: []
anfsd:
  access:
    - {path: ~/.local/share/anfs/sources, mode: read}
    - {path: $NOTES/anfs, mode: write}
    - {path: shared, mode: read}
  rules:
    - name: fix-core-report
      on:
        type: report.created
        subject: "r-*"
        data: {to: file, package: "core/*"}
      wake: maintainer
      job: {name: "fix-{{subject}}", repos: [core]}
      prompt: |
        Fix {{subject}} ({{data.title}}) in {{job}}, run {{run}}, from {{space}} by {{actor}} at {{time}}: {{id}} {{type}}
      timeout: 2h
      rate: 5/m
      stale: 1h
      retries: 1
      args: [--effort, high]
      overflow: reject
      hold: 5
`

func TestEveryKey(t *testing.T) {
	e := env(t)
	s := Parse([]byte(full), "anfs-dev", "/spaces/anfs-dev", e)
	if s.Err != nil || s.ID != "abcde23456" {
		t.Fatalf("space: %v %q", s.Err, s.ID)
	}
	want := []Access{{e.Home + "/.local/share/anfs/sources", "read"}, {"/srv/notes/anfs", "write"}, {"/spaces/anfs-dev/shared", "read"}}
	if len(s.Access) != 3 {
		t.Fatalf("access %v", s.Access)
	}
	for i, a := range want {
		if s.Access[i] != a {
			t.Errorf("access[%d] = %v, want %v", i, s.Access[i], a)
		}
	}
	r := s.Rules[0]
	if r.Status != StatusOK || r.Reason != "" {
		t.Fatalf("status %s: %s", r.Status, r.Reason)
	}
	if r.Harness != "claude" || r.Model != "opus" || r.BudgetUSD != 5 || r.Role.Concurrency != 2 || r.Role.Queue != 3 {
		t.Errorf("role: %+v %+v", r, r.Role)
	}
	if r.Timeout != 2*time.Hour || r.Stale != time.Hour || r.Rate != (Rate{5, time.Minute}) || r.Retries != 1 || r.Overflow != "reject" || r.Hold != 5 {
		t.Errorf("limits: %v %v %v %v", r.Timeout, r.Stale, r.Rate, r.Retries)
	}
	if r.Job == nil || r.Job.Name != "fix-{{subject}}" || r.Job.Repos[0] != "core" || r.Address() != "anfs-dev/maintainer" {
		t.Errorf("job %+v address %s", r.Job, r.Address())
	}
	if len(r.Args) != 2 || r.Key() != "abcde23456/fix-core-report" || !r.Loaded() {
		t.Errorf("args %v key %s", r.Args, r.Key())
	}
}

func TestDefaults(t *testing.T) {
	s := Parse([]byte(`id: abcde23456
agm: {agents: {m: {harness: claude}}}
anfsd:
  rules:
    - {name: r, on: {type: report.created}, wake: m, prompt: hi}
`), "x", "/x", env(t))
	r := s.Rules[0]
	if r.Status != StatusOK || r.Timeout != time.Hour || r.Stale != 24*time.Hour || r.Rate != (Rate{20, time.Hour}) ||
		r.Retries != 0 || r.Job != nil || r.Role.Concurrency != 1 || r.Role.Queue != 10 || !r.Enabled || r.Overflow != "delay" || r.Hold != 20 {
		t.Errorf("%s %s %+v %+v", r.Status, r.Reason, r, r.Role)
	}
}

// agm's block is agm's: anfsd reads its agents only (hooks, mcp and any other key are agm's)
func TestAgmBlockAgentsOnly(t *testing.T) {
	s := Parse([]byte(`id: abcde23456
agm:
  agents:
    m: {harness: claude}
  hooks: {start: {read: [CONTEXT.md]}, before-edit: {guard: block}}
  mcp: [{name: x, command: y}]
anfsd:
  rules:
    - {name: r, on: {type: report.created}, wake: m, prompt: hi}
`), "x", "/x", env(t))
	if s.Err != nil {
		t.Fatal(s.Err)
	}
	if _, ok := s.Roles["hooks"]; ok || len(s.Roles) != 1 {
		t.Errorf("roles: %v", s.Roles)
	}
	if s.Rules[0].Status != StatusOK {
		t.Errorf("%s %s", s.Rules[0].Status, s.Rules[0].Reason)
	}
}

func rule(t *testing.T, extraTop, ruleYAML string, e Env) *Rule {
	t.Helper()
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "prompts"), 0o755)
	os.WriteFile(filepath.Join(dir, "prompts/p.md"), []byte("A report: {{subject}}\n"), 0o644)
	y := "id: abcde23456\nagm:\n  agents:\n    m: {harness: claude}\n    p: {harness: pi}\n    a: {harness: antigravity}\n    o: {harness: opencode, budget_usd: 3}\nanfsd:\n" + extraTop + "  rules:\n    - " + ruleYAML + "\n"
	s := Parse([]byte(y), "sp", dir, e)
	if len(s.Rules) == 0 {
		t.Fatalf("no rule from %s", y)
	}
	return s.Rules[0]
}

func TestInvalid(t *testing.T) {
	cases := []struct{ top, rule, reason string }{
		{"", `{on: {type: report.created}, wake: m, prompt: x}`, "name: is required"},
		{"", `{name: Bad_Name, on: {type: report.created}, wake: m, prompt: x}`, "a-z, 0-9 and -"},
		{"", `{name: r, wake: m, prompt: x}`, "on: is required"},
		{"", `{name: r, on: {subject: x}, wake: m, prompt: x}`, "on.type: is required"},
		{"", `{name: r, on: {type: run.completed}, wake: m, prompt: x}`, "anfsd's own run.completed"},
		{"", `{name: r, on: {type: "run.*"}, wake: m, prompt: x}`, "a run would start runs"},
		{"", `{name: r, on: {type: "*"}, wake: m, prompt: x}`, "a run would start runs"},
		{"", `{name: r, on: {type: report.created, colour: red}, wake: m, prompt: x}`, "unknown key colour"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, colour: red}`, "unknown key colour"},
		{"", `{name: r, on: {type: report.created}, prompt: x}`, "wake: is required"},
		{"", `{name: r, on: {type: report.created}, wake: m, as: m, prompt: x}`, "unknown key as"},
		{"", `{name: r, on: {type: report.created}, wake: nobody, prompt: x}`, "not a role of agm.agents"},
		{"", `{name: r, on: {type: report.created}, wake: m, harness: gpt, prompt: x}`, `harness "gpt" is not one of`},
		{"", `{name: r, on: {type: report.created}, wake: m}`, "prompt: or prompt_file: is required"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, prompt_file: prompts/p.md}`, "exactly one"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt_file: prompts/none.md}`, "prompt_file prompts/none.md: no such file"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: "{{colour}}"}`, "{{colour}} is not a template name"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, job: {name: "{{run}}", repos: [core]}}`, "job.name: {{run}} is not a template name"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, job: {name: x}}`, "job: needs a name and repos"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, job: always}`, "job: is {name, repos} or none"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, timeout: 13h}`, "not within 12h"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, timeout: soon}`, "timeout:"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, rate: lots}`, "starts per window"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, retries: 3}`, "retries: 3 is 0 to 2"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, overflow: drop}`, `overflow: "drop" is delay or reject`},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, hold: 201}`, "hold: 201 is 0 to 200"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, hold: -1}`, "hold: -1 is 0 to 200"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, args: [--dangerously-skip-permissions]}`, "anfsd never skips permissions"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, args: ["--permission-mode=bypassPermissions"]}`, "anfsd never skips permissions"},
		{"", `{name: r, on: {type: report.created}, wake: o, prompt: x, args: [--auto]}`, "anfsd never skips permissions"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, args: ["--mcp-config=/x.json"]}`, "anfsd never skips permissions"},
		{"", `{name: r, on: {type: report.created}, wake: m, prompt: x, args: [--plugin-dir, /p]}`, "anfsd never skips permissions"},
		{"  access: [{path: /, mode: read}]\n", `{name: r, on: {type: report.created}, wake: m, prompt: x}`, "not / or $HOME itself"},
		{"  access: [{path: \"~\", mode: write}]\n", `{name: r, on: {type: report.created}, wake: m, prompt: x}`, "not / or $HOME itself"},
		{"  access: [{path: $HOME/, mode: write}]\n", `{name: r, on: {type: report.created}, wake: m, prompt: x}`, "not / or $HOME itself"},
		{"  access: [{path: $NOPE/x, mode: read}]\n", `{name: r, on: {type: report.created}, wake: m, prompt: x}`, "$NOPE is not set"},
		{"  access: [{path: /srv, mode: rw}]\n", `{name: r, on: {type: report.created}, wake: m, prompt: x}`, "mode is read or write"},
	}
	for _, c := range cases {
		r := rule(t, c.top, c.rule, env(t))
		if r.Status != StatusInvalid || !strings.Contains(r.Reason, c.reason) {
			t.Errorf("%s %s: %s %q, want invalid %q", c.top, c.rule, r.Status, r.Reason, c.reason)
		}
		if r.Loaded() {
			t.Errorf("%s: loaded", c.rule)
		}
	}
}

// A program this machine lacks makes a valid rule unavailable, not invalid (anfs-f03d): the rule is
// right, this machine is not ready for it; the reason says what to install. A rule wrong in itself
// is still invalid when a program is missing too; a disabled one stays disabled, with a warning.
func TestMissingPrograms(t *testing.T) {
	r := rule(t, "", `{name: r, on: {type: report.created}, wake: m, prompt: x}`, env(t, "claude"))
	if r.Status != StatusUnavailable || !strings.Contains(r.Reason, "harness claude: claude is not on anfsd's PATH") || r.Loaded() {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: a, prompt: x}`, env(t, "agy"))
	if r.Status != StatusUnavailable || !strings.Contains(r.Reason, "agy is not on") {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: m, prompt: x, job: {name: j, repos: [core]}}`, env(t, "agm"))
	if r.Status != StatusUnavailable || !strings.Contains(r.Reason, "job: needs agm work") || !strings.Contains(r.Reason, "ppm install anfs/agm") {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	// both missing: both said
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: m, prompt: x, job: {name: j, repos: [core]}}`, env(t, "agm", "claude"))
	if r.Status != StatusUnavailable || !strings.Contains(r.Reason, "claude is not on") || !strings.Contains(r.Reason, "agm work") {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	// wrong in itself: invalid, whatever this machine has
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: m, job: {name: j, repos: [core]}}`, env(t, "agm"))
	if r.Status != StatusInvalid || !strings.Contains(r.Reason, "prompt") {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	// disabled: disabled, the missing program a warning
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: m, prompt: x, enabled: false, job: {name: j, repos: [core]}}`, env(t, "agm"))
	if r.Status != StatusDisabled || len(r.Warnings) != 1 || !strings.Contains(r.Warnings[0], "unavailable here: job: needs agm work") {
		t.Errorf("%s %v", r.Status, r.Warnings)
	}
	// job: none needs no agm work
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: m, prompt: x, job: none}`, env(t, "agm"))
	if r.Status != StatusOK || r.Job != nil {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
}

func TestStatuses(t *testing.T) {
	e := env(t)
	for _, c := range []struct{ rule, status string }{
		{`{name: r, on: {type: report.created}, wake: m, prompt_file: prompts/p.md, enabled: false}`, StatusDisabled},
		// no harness but claude can be held to a tool set (anfs-f03d): unavailable, not run unlimited
		{`{name: r, on: {type: report.created}, wake: p, prompt: x}`, StatusUnavailable},
		{`{name: r, on: {type: report.created}, wake: a, prompt: x}`, StatusUnavailable},
		{`{name: r, on: {type: report.created}, wake: m, harness: opencode, prompt: x}`, StatusUnavailable},
		{`{name: r, on: {type: report.created}, wake: m, prompt_file: prompts/p.md}`, StatusOK},
	} {
		r := rule(t, "", c.rule, e)
		if r.Status != c.status {
			t.Errorf("%s: %s (%s), want %s", c.rule, r.Status, r.Reason, c.status)
		}
	}
	r := rule(t, "", `{name: r, on: {type: report.created}, wake: p, prompt: x}`, e)
	if !strings.Contains(r.Reason, "tools: pi cannot be held to a tool set") || r.Loaded() {
		t.Errorf("pi: %s %s", r.Status, r.Reason)
	}
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: o, prompt: x}`, e)
	if len(r.Warnings) != 1 || !strings.Contains(r.Warnings[0], "budget_usd is claude's only") {
		t.Errorf("warnings %v", r.Warnings)
	}
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: m, prompt_file: prompts/p.md}`, e)
	if r.Prompt != "A report: {{subject}}\n" || !strings.HasSuffix(r.PromptFile, "/prompts/p.md") {
		t.Errorf("prompt %q from %s", r.Prompt, r.PromptFile)
	}
}

// tools: (anfs-f03d): the rule's, else its role's, else the read-only default; the file tools
// bare; never a skip
func TestTools(t *testing.T) {
	e := env(t)
	parse := func(roleTools, ruleTools string) *Rule {
		dir := t.TempDir()
		y := "id: abcde23456\nagm:\n  agents:\n    m: {harness: claude" + roleTools + "}\nanfsd:\n  rules:\n    - {name: r, on: {type: x.y}, wake: m, prompt: x" + ruleTools + "}\n"
		return Parse([]byte(y), "sp", dir, e).Rules[0]
	}
	r := parse("", "")
	if r.Status != StatusOK || strings.Join(r.Tools, " ") != "Read Grep Glob" || r.ToolsFrom != "default" || r.DisallowedTools != nil {
		t.Errorf("default: %s %v %s", r.Status, r.Tools, r.ToolsFrom)
	}
	r = parse(`, tools: [Read, Edit, "Bash(git commit:*)"], disallowed_tools: [WebFetch]`, "")
	if r.Status != StatusOK || strings.Join(r.Tools, " ") != "Read Edit Bash(git commit:*)" || r.ToolsFrom != "role" || strings.Join(r.DisallowedTools, " ") != "WebFetch" {
		t.Errorf("role: %s %s %v %s %v", r.Status, r.Reason, r.Tools, r.ToolsFrom, r.DisallowedTools)
	}
	// the rule's replace the role's, whole; tools: [] is no tool at all
	r = parse(`, tools: [Read, Edit], disallowed_tools: [WebFetch]`, `, tools: [Grep], disallowed_tools: []`)
	if strings.Join(r.Tools, " ") != "Grep" || r.ToolsFrom != "rule" || len(r.DisallowedTools) != 0 {
		t.Errorf("rule: %v %s %v", r.Tools, r.ToolsFrom, r.DisallowedTools)
	}
	r = parse("", `, tools: []`)
	if r.Status != StatusOK || r.Tools == nil || len(r.Tools) != 0 || r.ToolsFrom != "rule" {
		t.Errorf("none: %v %s", r.Tools, r.ToolsFrom)
	}
	for _, c := range []struct{ role, rule, reason string }{
		{"", `, tools: ["Edit(/etc/**)"]`, "Edit(/etc/**) takes no path"},
		{"", `, tools: ["Read(~/x)"]`, "takes no path"},
		{"", `, tools: ["Bash(git push"]`, "is not a tool rule"},
		{"", `, tools: ["rm -rf"]`, "is not a tool rule"},
		{"", `, tools: [""]`, "is not a tool rule"},
		{"", `, tools: Read`, "into []string"},
		{"", `, disallowed_tools: ["Bash()"]`, "disallowed_tools"},
		{"", `, tools: ["Bash(claude --dangerously-skip-permissions:*)"]`, "never skips permissions"},
		{`, tools: ["Write(/x)"]`, "", "agm.agents.m: tools: Write(/x) takes no path"},
	} {
		r := parse(c.role, c.rule)
		if r.Status != StatusInvalid || !strings.Contains(r.Reason, c.reason) {
			t.Errorf("%s%s: %s %q, want %q", c.role, c.rule, r.Status, r.Reason, c.reason)
		}
	}
}

func TestDuplicateAndOthersLoad(t *testing.T) {
	s := Parse([]byte(`id: abcde23456
agm: {agents: {m: {harness: claude}}}
anfsd:
  rules:
    - {name: r, on: {type: report.created}, wake: m, prompt: x}
    - {name: r, on: {type: report.closed}, wake: m, prompt: x}
    - {name: s, on: {type: report.closed}, wake: m, prompt: "{{bogus}}"}
    - {name: t, on: {type: source.updated, space: "*"}, wake: m, prompt: x}
`), "sp", "/sp", env(t))
	got := []string{}
	for _, r := range s.Rules {
		got = append(got, r.Name+"="+r.Status)
	}
	if strings.Join(got, " ") != "r=ok r=invalid s=invalid t=ok" {
		t.Errorf("%v", got)
	}
	if !strings.Contains(s.Rules[1].Reason, "named twice") {
		t.Error(s.Rules[1].Reason)
	}
	// no id: every rule invalid
	s = Parse([]byte("agm: {agents: {m: {harness: claude}}}\nanfsd: {rules: [{name: r, on: {type: x.y}, wake: m, prompt: x}]}\n"), "sp", "/sp", env(t))
	if s.Rules[0].Status != StatusInvalid || !strings.Contains(s.Rules[0].Reason, "no id:") {
		t.Errorf("%s %s", s.Rules[0].Status, s.Rules[0].Reason)
	}
	// a bad role makes only its rules invalid
	s = Parse([]byte("id: abcde23456\nagm: {agents: {m: {harness: claude}, b: {harness: claude, concurrency: 0}}}\nanfsd: {rules: [{name: r, on: {type: x.y}, wake: m, prompt: x}, {name: s, on: {type: x.y}, wake: b, prompt: x}]}\n"), "sp", "/sp", env(t))
	if s.Rules[0].Status != StatusOK || s.Rules[1].Status != StatusInvalid || !strings.Contains(s.Rules[1].Reason, "concurrency is at least 1") {
		t.Errorf("%s / %s %s", s.Rules[0].Status, s.Rules[1].Status, s.Rules[1].Reason)
	}
}

func ev(scope, typ, subject string, data map[string]string) cloudevent.Event {
	return cloudevent.Event{ID: "x", Type: "io.anfs." + typ, Subject: subject, Scope: scope, Data: data, Actor: "shell:t"}
}

func TestMatching(t *testing.T) {
	s := Parse([]byte(full), "anfs-dev", "/spaces/anfs-dev", env(t))
	r := s.Rules[0]
	ok := map[string]string{"to": "file", "package": "core/pcm", "title": "t"}
	cases := []struct {
		e    cloudevent.Event
		path string
		want bool
	}{
		{ev("abcde23456", "report.created", "r-20261023-1", ok), "anfs-dev", true},
		{ev("abcde23456", "report.closed", "r-20261023-1", ok), "anfs-dev", false},
		{ev("abcde23456", "report.created", "acme/core#1", ok), "anfs-dev", false},
		{ev("abcde23456", "report.created", "r-1", map[string]string{"to": "file", "package": "stack/go"}), "anfs-dev", false},
		{ev("abcde23456", "report.created", "r-1", map[string]string{"to": "file"}), "anfs-dev", false},
		{ev("zzzzz23456", "report.created", "r-1", ok), "other", false},
		{ev("machine", "report.created", "r-1", ok), "machine", false},
	}
	for i, c := range cases {
		if got := r.Matches(c.e, c.path); got != c.want {
			t.Errorf("case %d: %v, want %v", i, got, c.want)
		}
	}
	// space: another, a prefix, any
	for _, c := range []struct {
		spec, scope, path string
		want              bool
	}{
		{"", "abcde23456", "anfs-dev", true},
		{"lgat/", "zzzzz23456", "lgat/tech/web", true},
		{"lgat/", "zzzzz23456", "lgat", true},
		{"lgat/", "zzzzz23456", "lgatx", false},
		{"lgat", "zzzzz23456", "lgat/tech", false},
		{"lgat/tech", "zzzzz23456", "lgat/tech", true},
		{"zzzzz23456", "zzzzz23456", "", true},
		{"*", "machine", "machine", true},
	} {
		if got := SpecMatches(c.spec, s, c.scope, c.path); got != c.want {
			t.Errorf("spec %q on %s %s: %v", c.spec, c.scope, c.path, got)
		}
	}
}

func TestFilterSubject(t *testing.T) {
	s := &Space{ID: "abcde23456"}
	for _, c := range []struct{ typ, space, want string }{
		{"report.created", "", "anfs.abcde23456.anfs.report.created"},
		{"report.*", "", "anfs.abcde23456.anfs.report.>"},
		{"report.fil?d", "", "anfs.abcde23456.anfs.report.>"},
		{"*.filed", "", "anfs.abcde23456.>"},
		{"*", "", "anfs.abcde23456.>"},
		{"container.started", "lgat/", "anfs.*.anfs.container.started"},
		{"cnfs.*", "", "anfs.abcde23456.cnfs.>"},
		{"cnfs.partitia.report.filed", "", "anfs.abcde23456.cnfs.partitia.report.filed"},
		{"lgat.escrow.*.settled", "*", "anfs.*.lgat.escrow.>"},
	} {
		r := &Rule{Space: s, On: On{Type: c.typ, Space: c.space}}
		if got := r.FilterSubject(); got != c.want {
			t.Errorf("%s: %s, want %s", c.typ, got, c.want)
		}
	}
}

// Rules on other namespaces' types use the short type (SPEC.md §2): on.type in either form is
// held short, matches that namespace's events and no anfs one (gap 12)
func TestOtherNamespaces(t *testing.T) {
	for _, typ := range []string{"io.cnfs.partitia.report.*", "cnfs.partitia.report.*"} {
		r := rule(t, "", `{name: r, on: {type: "`+typ+`"}, wake: m, prompt: x}`, env(t))
		if r.Reason != "" || r.On.Type != "cnfs.partitia.report.*" {
			t.Fatalf("%s: %q %q", typ, r.On.Type, r.Reason)
		}
		cnfs := cloudevent.Event{Type: "io.cnfs.partitia.report.filed", Scope: "abcde23456", Data: map[string]string{}}
		anfs := ev("abcde23456", "report.created", "r-1", nil)
		if !r.Matches(cnfs, "sp") || r.Matches(anfs, "sp") {
			t.Errorf("%s: matches cnfs %v, anfs %v", typ, r.Matches(cnfs, "sp"), r.Matches(anfs, "sp"))
		}
		if r.FilterSubject() != "anfs.abcde23456.cnfs.partitia.report.>" {
			t.Errorf("%s: %s", typ, r.FilterSubject())
		}
	}
	for _, typ := range []string{"io.anfs.report.created", "anfs.report.created"} {
		if r := rule(t, "", `{name: r, on: {type: "`+typ+`"}, wake: m, prompt: x}`, env(t)); r.On.Type != "report.created" || r.FilterSubject() != "anfs.abcde23456.anfs.report.created" {
			t.Errorf("%s: %s %s", typ, r.On.Type, r.FilterSubject())
		}
	}
	// on.data and {{data.<key>}} read top-level strings: a number never matches, renders empty
	r := rule(t, "", `{name: r, on: {type: "cnfs.*", data: {n: "*"}}, wake: m, prompt: x}`, env(t))
	e := cloudevent.Event{Type: "io.cnfs.x.y", Scope: "abcde23456", Data: map[string]string{}, RawData: []byte(`{"n":1}`)}
	if r.Matches(e, "sp") || Render("[{{data.n}}]", Vars{Event: e}) != "[]" {
		t.Error("a number in data matched or rendered")
	}
}

func TestTemplates(t *testing.T) {
	v := Vars{Event: cloudevent.Event{ID: "01a", Type: "io.anfs.report.created", Subject: "R-2026/1 x", Time: "2026-10-23T00:00:00.000Z",
		Actor: "shell:me", Data: map[string]string{"title": "Bad thing"}}, Space: "anfs-dev", Run: "run1", Job: "fix-r"}
	if got := Render("{{subject}} {{ data.title }} {{data.none}}|{{space}} {{run}} {{job}} {{actor}} {{type}} {{id}} {{time}}", v); got != "R-2026/1 x Bad thing |anfs-dev run1 fix-r shell:me report.created 01a 2026-10-23T00:00:00.000Z" {
		t.Errorf("%q", got)
	}
	if got := JobName("fix-{{subject}}", v); got != "fix-r-2026-1-x" {
		t.Errorf("job name %q", got)
	}
}

// Discover (anfs-860hm Q5: commands only): each space from its wsm ls --json row, its anfsd and
// agm blocks from sections (the file is never read: here there is none), relative paths from its
// dir; a row without an id or a dir, or an invalid one, is left out
func TestDiscover(t *testing.T) {
	sp := filepath.Join(t.TempDir(), "anfs-dev")
	os.MkdirAll(filepath.Join(sp, "prompts"), 0o755)
	os.WriteFile(filepath.Join(sp, "prompts/p.md"), []byte("A report: {{subject}}\n"), 0o644)
	bin := t.TempDir()
	os.WriteFile(filepath.Join(bin, "wsm"), []byte(`#!/bin/sh
[ "$1" = policy ] && { echo '[]'; exit 0; }
cat <<EOF
[{"space":"anfs-dev","status":"ok","dir":"`+sp+`","id":"abcde23456","sections":{
   "psm":{"skills":["anfs/dsm"]},
   "agm":{"agents":{"maintainer":{"harness":"claude"},"coordinator":{"harness":"none","wake":["report.created"]}},"mcp":[]},
   "anfsd":{"access":[{"path":"shared","mode":"read"}],"approvals":{"merge":"auto"},
     "rules":[{"name":"fix","on":"report.created","wake":"maintainer","prompt_file":"prompts/p.md"},{"on":"run.failed","notify":"person"}],
     "post_merge":{"anfs/kernel":["make","test"]}}}},
 {"space":"bare","status":"ok","dir":"/bare","id":"bbbbb23456","sections":{}},
 {"space":"noid","status":"ok","dir":"/nowhere","id":null},
 {"space":"gone","status":null,"dir":null,"id":"zzzzz23456"},
 {"space":"bad","status":"invalid","dir":"/bad","id":"ccccc23456","sections":{}}]
EOF
`), 0o755)
	spaces, err := Discover(t.Context(), filepath.Join(bin, "wsm"), env(t))
	if err != nil || len(spaces) != 2 {
		t.Fatalf("%v %+v", err, spaces)
	}
	s := spaces[0]
	if s.Err != nil || s.Path != "anfs-dev" || s.ID != "abcde23456" || s.Dir != sp || s.File != filepath.Join(sp, "space.yml") {
		t.Fatalf("%v %s %s %s %s", s.Err, s.Path, s.ID, s.Dir, s.File)
	}
	if r := Rules(spaces); len(r) != 1 || r[0].Status != StatusOK || r[0].As != "maintainer" || r[0].Prompt != "A report: {{subject}}\n" {
		t.Fatalf("%+v", r)
	}
	if len(s.Access) != 1 || s.Access[0].Path != filepath.Join(sp, "shared") || len(s.NotifyRules) != 1 || s.Approvals.String() != "merge=auto,install=person,push=person" ||
		strings.Join(s.PostMerge["anfs/kernel"], " ") != "make test" {
		t.Errorf("%v %d %s %v", s.Access, len(s.NotifyRules), s.Approvals, s.PostMerge)
	}
	if _, ok := s.Roles["coordinator"]; ok || len(s.Roles) != 1 {
		t.Errorf("roles %v", s.Roles)
	}
	if b := spaces[1]; b.Err != nil || b.ID != "bbbbb23456" || len(b.Rules) != 0 || len(b.Roles) != 0 || b.Approvals.String() != "merge=person,install=person,push=person" {
		t.Errorf("bare: %v %+v", b.Err, b)
	}
	if _, err := Discover(t.Context(), filepath.Join(bin, "nope"), env(t)); err == nil {
		t.Error("no wsm: no error")
	}
}

// anfs-30w1u: anfsd.approvals down the spaces, tightened only, from wsm policy ls (the kernel's one
// cascade): a subspace under a root's person cannot loosen merge, inherits a step it leaves out,
// keeps a step wsm names no row for; no space stating a step is person; an invalid own anfsd.approvals
// stays all person; wsm failing leaves each space's own, said
func TestTightens(t *testing.T) {
	p := func(s string) Approvals { a, _ := ParseApprovals(s); return a }
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{"merge=person,install=person,push=person", "merge=auto,install=auto,push=auto", true},
		{"merge=person,install=auto,push=person", "merge=auto,install=auto,push=person", true},
		{"merge=auto,install=person,push=person", "merge=auto,install=person,push=person", true},
		{"merge=auto,install=person,push=person", "merge=person,install=person,push=person", false},
		{"merge=person,install=auto,push=person", "merge=auto,install=person,push=person", false},
	} {
		if got := p(c.a).Tightens(p(c.b)); got != c.want {
			t.Errorf("%s tightens %s: %v", c.a, c.b, got)
		}
	}
	if !(Approvals{}).Tightens(p("merge=auto,install=auto,push=auto")) {
		t.Error("unset steps are person")
	}
}

func TestApplyPolicies(t *testing.T) {
	e := env(t)
	root := Parse([]byte("id: rootroot22\nanfsd: {approvals: {merge: person, install: auto}}\n"), "acme", "/acme", e)
	sub := Parse([]byte("id: subsub2222\nanfsd: {approvals: {merge: auto, push: auto}}\n"), "acme/team", "/acme/team", e)
	deep := Parse([]byte("id: deepdeep22\n"), "acme/team/deep", "/acme/team/deep", e)
	bad := Parse([]byte("id: badbad2222\nanfsd: {approvals: {merge: maybe}}\n"), "acme/bad", "/acme/bad", e)
	row := func(sp, step, v, from, declared string) PolicyRow {
		return PolicyRow{Space: sp, Field: "anfsd.approvals." + step, Value: v, From: from, Declared: declared}
	}
	rows := []PolicyRow{
		row("acme", "merge", "person", "acme", "person"), row("acme", "install", "auto", "acme", "auto"), row("acme", "push", "", "", ""),
		{Space: "acme", Field: "agm.hooks.before-edit.guard.level", Value: "block", From: "acme", Declared: "block"},
		// the field before anfs-98gdy is no policy of anfsd's
		{Space: "acme", Field: "approvals.push", Value: "auto", From: "acme", Declared: "auto"},
		row("acme/team", "merge", "person", "acme", "auto"), row("acme/team", "install", "auto", "acme", ""), row("acme/team", "push", "auto", "acme/team", "auto"),
		// deep: no row for push (not a policy there): its own (person, the default)
		row("acme/team/deep", "merge", "person", "acme", ""), row("acme/team/deep", "install", "auto", "acme", ""),
		row("acme/bad", "merge", "maybe", "acme/bad", "maybe"), row("acme/bad", "install", "auto", "acme", ""),
	}
	ApplyPolicies([]*Space{root, sub, deep, bad}, rows, nil)
	for _, c := range []struct {
		s    *Space
		want string
	}{
		{root, "merge=person,install=auto,push=person"},
		{sub, "merge=person,install=auto,push=auto"},
		{deep, "merge=person,install=auto,push=person"},
		{bad, "merge=person,install=person,push=person"},
	} {
		if got := c.s.Approvals.String(); got != c.want {
			t.Errorf("%s: %s, wanted %s", c.s.Path, got, c.want)
		}
	}
	if len(sub.Warnings) != 1 || sub.Warnings[0] != "anfsd.approvals.merge: auto is looser than acme's person: not applied, person stands (a policy is tightened only; wsm policy ls)" {
		t.Errorf("sub warnings %q", sub.Warnings)
	}
	if len(root.Warnings)+len(deep.Warnings) != 0 || bad.ApprovalsErr == nil {
		t.Errorf("%q %q %v", root.Warnings, deep.Warnings, bad.ApprovalsErr)
	}
	// wsm could not say: each space's own, said
	sub = Parse([]byte("id: subsub2222\nanfsd: {approvals: {merge: auto}}\n"), "acme/team", "/acme/team", e)
	ApplyPolicies([]*Space{sub}, nil, errors.New("wsm policy ls --json: unknown command"))
	if sub.Approvals.String() != "merge=auto,install=person,push=person" || len(sub.Warnings) != 1 || !strings.Contains(sub.Warnings[0], "anfsd.approvals: the spaces above it not read") {
		t.Errorf("%s %q", sub.Approvals, sub.Warnings)
	}
}

// Discover reads the steps in force from wsm policy ls: a subspace that states none inherits
// the root's auto, and its own looser merge under the root's person is not applied
func TestDiscoverPolicies(t *testing.T) {
	dir := t.TempDir()
	bin := t.TempDir()
	os.WriteFile(filepath.Join(bin, "wsm"), []byte(`#!/bin/sh
if [ "$1 $2" = "policy ls" ]; then cat <<EOF
[{"space":"acme","field":"anfsd.approvals.merge","value":"person","from":"acme","declared":"person","by":"anfsd","id":"rootroot22"},
 {"space":"acme","field":"anfsd.approvals.install","value":"","from":"","declared":"","by":"anfsd","id":"rootroot22"},
 {"space":"acme","field":"anfsd.approvals.push","value":"auto","from":"acme","declared":"auto","by":"anfsd","id":"rootroot22"},
 {"space":"acme/team","field":"anfsd.approvals.merge","value":"person","from":"acme","declared":"auto","by":"anfsd","id":"subsub2222"},
 {"space":"acme/team","field":"anfsd.approvals.install","value":"","from":"","declared":"","by":"anfsd","id":"subsub2222"},
 {"space":"acme/team","field":"anfsd.approvals.push","value":"auto","from":"acme","declared":"","by":"anfsd","id":"subsub2222"}]
EOF
exit 0; fi
cat <<EOF
[{"space":"acme","status":"ok","dir":"`+filepath.Join(dir, "acme")+`","id":"rootroot22","sections":{"anfsd":{"approvals":{"merge":"person","push":"auto"}}}},
 {"space":"acme/team","status":"ok","dir":"`+filepath.Join(dir, "acme/team")+`","id":"subsub2222","sections":{"anfsd":{"approvals":{"merge":"auto"}}}}]
EOF
`), 0o755)
	spaces, err := Discover(t.Context(), filepath.Join(bin, "wsm"), env(t))
	if err != nil || len(spaces) != 2 {
		t.Fatalf("%v %+v", err, spaces)
	}
	if got := spaces[1].Approvals.String(); spaces[1].Path != "acme/team" || got != "merge=person,install=person,push=auto" || len(spaces[1].Warnings) != 1 {
		t.Errorf("%s %s %q", spaces[1].Path, got, spaces[1].Warnings)
	}
}

// anfsd.dispatcher: none (02d): the rules are parsed and validated, shown off, never loaded; anything
// but anfsd or none makes the space's rules invalid
func TestDispatcherNone(t *testing.T) {
	e := env(t)
	yml := "id: abcde23456\nagm: {agents: {m: {harness: claude}}}\nanfsd:\n  %s\n  rules:\n    - {name: r, on: {type: report.created}, wake: m, prompt: hi}\n    - {name: bad, on: {type: run.failed}, wake: m, prompt: hi}\n"
	s := Parse([]byte(fmt.Sprintf(yml, "dispatcher: none")), "x", "/x", e)
	if s.Dispatcher != DispatcherNone || s.Rules[0].Status != StatusOff || s.Rules[0].Reason != "anfsd.dispatcher: none" || s.Rules[0].Loaded() ||
		s.Rules[1].Status != StatusInvalid {
		t.Errorf("%s %+v %+v", s.Dispatcher, s.Rules[0], s.Rules[1])
	}
	if s := Parse([]byte(fmt.Sprintf(yml, "dispatcher: anfsd")), "x", "/x", e); s.Rules[0].Status != StatusOK {
		t.Errorf("%+v", s.Rules[0])
	}
	if s := Parse([]byte(fmt.Sprintf(yml, "")), "x", "/x", e); s.Dispatcher != DispatcherAnfsd || s.Rules[0].Status != StatusOK {
		t.Errorf("%s %+v", s.Dispatcher, s.Rules[0])
	}
	s = Parse([]byte(fmt.Sprintf(yml, "dispatcher: firstmate")), "x", "/x", e)
	if s.Rules[0].Status != StatusInvalid || !strings.Contains(s.Rules[0].Reason, `anfsd.dispatcher: "firstmate" is anfsd or none`) {
		t.Errorf("%+v", s.Rules[0])
	}
}

func TestApprovalsAndLand(t *testing.T) {
	const base = `id: abcde23456
agm:
  agents:
    maintainer: {harness: claude}
anfsd:
  %s
  rules:
    - name: fix
      on: {type: report.created}
      wake: maintainer
      job: {name: "fix-{{subject}}", repos: [core, stack]}
      prompt: x
%s
`
	parse := func(approvals, rule string) *Space {
		return Parse([]byte(fmt.Sprintf(base, approvals, rule)), "anfs-dev", "/s", env(t))
	}
	// none: all person, no land
	s := parse("", "")
	if s.ApprovalsErr != nil || s.Approvals.String() != "merge=person,install=person,push=person" || s.Rules[0].Land != nil {
		t.Fatalf("%v %v %v", s.ApprovalsErr, s.Approvals, s.Rules[0].Land)
	}
	// some auto; land and verify (templates rendered per argument)
	s = parse("approvals: {merge: auto, push: person}", `      land: [merge, install]
      verify: [anfs, work, run, "{{job}}", core, --, sh, -c, 'bats "packages/${1#core/}/tests"', sh, "{{data.package}}"]`)
	r := s.Rules[0]
	if s.ApprovalsErr != nil || s.Approvals.String() != "merge=auto,install=person,push=person" || r.Status != StatusOK {
		t.Fatalf("%v %v %s %s", s.ApprovalsErr, s.Approvals, r.Status, r.Reason)
	}
	if strings.Join(r.Land, ",") != "merge,install" || len(r.Verify) != 11 {
		t.Errorf("%v %v", r.Land, r.Verify)
	}
	ev := cloudevent.Event{Data: map[string]string{"package": "core/pcm"}}
	got := RenderArgv(r.Verify, Vars{Event: ev, Job: "fix-r-1"})
	if got[3] != "fix-r-1" || got[10] != "core/pcm" || got[8] != `bats "packages/${1#core/}/tests"` {
		t.Errorf("%q", got)
	}
	if a, err := ParseApprovals(s.Approvals.String()); err != nil || a.String() != s.Approvals.String() {
		t.Errorf("%v %v", a, err)
	}
	if _, err := ParseApprovals("merge=sometimes"); err == nil {
		t.Error("parsed")
	}
	// an invalid anfsd.approvals is all person, said, and the rules still load
	for _, bad := range []string{"approvals: {merge: yes}", "approvals: {deploy: auto}", "approvals: [merge]"} {
		s = parse(bad, "")
		if s.ApprovalsErr == nil || s.Approvals.String() != "merge=person,install=person,push=person" || s.Rules[0].Status != StatusOK {
			t.Errorf("%s: %v %v %s", bad, s.ApprovalsErr, s.Approvals, s.Rules[0].Status)
		}
	}
	// invalid rules
	for rule, want := range map[string]string{
		"      land: [merge, install]":                             "land: needs verify:",
		"      land: [install]\n      verify: [true]":              "land: starts with merge",
		"      land: [merge, merge]\n      verify: [true]":         "named twice or out of order",
		"      land: [install, merge]\n      verify: [true]":       "named twice or out of order",
		"      land: [merge, deploy]\n      verify: [true]":        `"deploy" is not a step`,
		"      land: [merge, policy]\n      verify: [true]":        `"policy" is not a step`,
		"      verify: [true]":                                     "verify: is land:'s check",
		"      land: [merge]\n      verify: [\"{{bogus}}\"]":       "{{bogus}} is not a template name",
		"      land: [merge]\n      verify: [\"{{data.x}}\", a]":   "its program is not a template",
		"      land: [merge]\n      verify: ['']":                  "land: needs verify:",
		"      land: [merge]\n      verify: [nosuch]":              "verify: nosuch is not on anfsd's PATH",
		"      land: [merge, push]\n      verify: [/bin/true]":     "",
		"      land: [merge, install, push]\n      verify: [true]": "",
	} {
		s := Parse([]byte(fmt.Sprintf(base, "", rule)), "anfs-dev", "/s", env(t, "nosuch"))
		r := s.Rules[0]
		if want == "" {
			if r.Status != StatusOK {
				t.Errorf("%s: %s %s", rule, r.Status, r.Reason)
			}
			continue
		}
		if r.Status != StatusInvalid || !strings.Contains(r.Reason, want) {
			t.Errorf("%s: %s %q, want %q", rule, r.Status, r.Reason, want)
		}
	}
	// land: with job: none
	s = Parse([]byte(`id: abcde23456
agm: {agents: {maintainer: {harness: claude}}}
anfsd:
  rules:
    - {name: x, on: {type: report.created}, wake: maintainer, job: none, prompt: x, land: [merge], verify: ["true"]}
`), "anfs-dev", "/s", env(t))
	if r := s.Rules[0]; r.Status != StatusInvalid || !strings.Contains(r.Reason, "land: needs a job") {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	// a rule on run.auth-required would start runs
	s = Parse([]byte(`id: abcde23456
agm: {agents: {maintainer: {harness: claude}}}
anfsd:
  rules:
    - {name: x, on: {type: run.auth-required}, wake: maintainer, prompt: x}
`), "anfs-dev", "/s", env(t))
	if r := s.Rules[0]; r.Status != StatusInvalid {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
}

// notify: rules (anfs-hgiui decisions 8, 12): none by default; on: as a wake: rule's (a bare type,
// a map with subject:, data:, space:; anfsd's own run.* allowed), notify: person, name: optional;
// enabled: false loads none; an invalid one is the space's warning, and the other rules load
func TestNotifyRules(t *testing.T) {
	e := env(t)
	p := func(body string) *Space { return Parse([]byte("id: abcde23456\n"+body), "anfs-dev", "/x", e) }
	if s := p(""); len(s.NotifyRules) != 0 || len(s.Warnings) != 0 {
		t.Errorf("none by default: %+v %q", s.NotifyRules, s.Warnings)
	}
	s := p(`anfsd:
  rules:
    - {on: approval.requested, notify: person}
    - {name: core-reports, on: {type: io.anfs.report.created, data: {package: "core/*"}}, notify: person}
    - {on: run.failed, notify: person}
    - {on: site.failed, notify: person, enabled: false}
    - {on: report.closed, notify: everyone}
    - {on: {type: report.closed, colour: red}, notify: person}
    - {name: core-reports, on: report.created, notify: person}
`)
	var got []string
	for _, r := range s.NotifyRules {
		got = append(got, r.Name+"="+r.On.Type+"|"+r.FilterSubject())
	}
	if strings.Join(got, " ") != "rules[0]=approval.requested|anfs.abcde23456.anfs.approval.requested core-reports=report.created|anfs.abcde23456.anfs.report.created rules[2]=run.failed|anfs.abcde23456.anfs.run.failed" {
		t.Errorf("rules %q", got)
	}
	w := strings.Join(s.Warnings, "\n")
	for _, want := range []string{`rules[4]: notify: "everyone" is person`, "rules[5]: on: unknown key colour (it notifies no one)", "rule core-reports is named twice"} {
		if !strings.Contains(w, want) {
			t.Errorf("warnings %q: want %q", s.Warnings, want)
		}
	}
	if len(s.Warnings) != 3 || len(s.Rules) != 0 {
		t.Errorf("warnings %q, rules %d", s.Warnings, len(s.Rules))
	}
	ev := cloudevent.Event{Type: "io.anfs.report.created", Scope: "abcde23456", Data: map[string]string{"package": "core/pcm"}}
	if !s.NotifyRules[1].Matches(ev, "anfs-dev") {
		t.Error("core/pcm's report not matched")
	}
	ev.Data["package"] = "stack/x"
	if s.NotifyRules[1].Matches(ev, "anfs-dev") {
		t.Error("stack/x's report matched")
	}
}

// anfsd.post_merge (dev-speed post-merge): a source's argv, the source by its id (<org>/<label>, as
// source.updated names it), the program a path inside the checkout or a program on anfsd's PATH;
// anything else is none, with the reason, and the rules still load
func TestPostMerge(t *testing.T) {
	e := env(t, "nosuch")
	s := Parse([]byte("id: abcde23456\nanfsd: {post_merge: {anfs/kernel: [packages/anfs/tests/all, --slow, --rerun], rjayroach/x.y_z: [make, test]}}\n"), "x", "/x", e)
	if s.PostMergeErr != nil || strings.Join(s.PostMerge["anfs/kernel"], " ") != "packages/anfs/tests/all --slow --rerun" ||
		strings.Join(s.PostMergeSources(), " ") != "anfs/kernel rjayroach/x.y_z" {
		t.Errorf("%q %v", s.PostMerge, s.PostMergeErr)
	}
	if s := Parse([]byte("id: abcde23456\n"), "x", "/x", e); s.PostMerge != nil || s.PostMergeErr != nil {
		t.Errorf("absent: %q %v", s.PostMerge, s.PostMergeErr)
	}
	for yml, want := range map[string]string{
		"post_merge: [anfs/kernel]":                          "is a map",
		"post_merge: {anfs/kernel: packages/anfs/tests/all}": "an argv",
		"post_merge: {anfs/kernel: []}":                      "an argv",
		"post_merge: {anfs/kernel: [[a]]}":                   "non-empty strings",
		"post_merge: {core: [a/b]}":                          "not a source's id, <org>/<label>",
		"post_merge: {anfs/kernel/x: [a/b]}":                 "not a source's id",
		"post_merge: {/kernel: [a/b]}":                       "not a source's id",
		"post_merge: {anfs/: [a/b]}":                         "not a source's id",
		"post_merge: {anfs/.kernel: [a/b]}":                  "not a source's id",
		"post_merge: {../kernel: [a/b]}":                     "not a source's id",
		"post_merge: {anfs/kernel: [/bin/sh, -c, x]}":        "a path inside the checkout",
		"post_merge: {anfs/kernel: [../kernel/x]}":           "a path inside the checkout",
		"post_merge: {anfs/kernel: [./x]}":                   "a path inside the checkout",
		"post_merge: {anfs/kernel: [nosuch]}":                "not on anfsd's PATH",
		"post_merge: {anfs/kernel: [a/b, \"{{job}}\"]}":      "no templates",
	} {
		s := Parse([]byte("id: abcde23456\nanfsd:\n  "+yml+"\n"), "x", "/x", e)
		if s.PostMerge != nil || s.PostMergeErr == nil || !strings.Contains(s.PostMergeErr.Error(), want) {
			t.Errorf("%q: %q %v (want %q)", yml, s.PostMerge, s.PostMergeErr, want)
		}
	}
}

// SourceID: a checkout at <sources>/<org>/<label> is the source <org>/<label>; anything else none
func TestSourceID(t *testing.T) {
	src := filepath.Join(t.TempDir(), "sources")
	for dir, want := range map[string]string{
		filepath.Join(src, "anfs", "kernel"):         "anfs/kernel",
		filepath.Join(src, "anfs", "kernel") + "/":   "anfs/kernel",
		filepath.Join(src, "rjayroach", "rjayroach"): "rjayroach/rjayroach",
		filepath.Join(src, "kernel"):                 "", // the old one-level layout
		filepath.Join(src, "anfs", "kernel", "x"):    "",
		src: "",
		filepath.Join(src, "..", "elsewhere", "x"): "",
		"/work/anfs/kernel":                        "",
		"":                                         "",
	} {
		if got := SourceID(src, dir); got != want {
			t.Errorf("SourceID(%q): %q, want %q", dir, got, want)
		}
	}
	if got := SourceID("", filepath.Join(src, "anfs", "kernel")); got != "" {
		t.Errorf("no sources: %q", got)
	}
}

// job.repos: a source by its id or label, or a space's repo; nothing else
func TestJobRepos(t *testing.T) {
	for _, repos := range []string{"[kernel]", "[anfs/kernel, docs]", "[rjayroach/rjayroach]"} {
		r := rule(t, "", `{name: r, on: {type: report.created}, wake: m, prompt: x, job: {name: j, repos: `+repos+`}}`, env(t))
		if r.Status == StatusInvalid {
			t.Errorf("%s: %s", repos, r.Reason)
		}
	}
	for _, repos := range []string{"[anfs/kernel/x]", "[/kernel]", "[../x]", "[anfs/]"} {
		r := rule(t, "", `{name: r, on: {type: report.created}, wake: m, prompt: x, job: {name: j, repos: `+repos+`}}`, env(t))
		if r.Status != StatusInvalid || !strings.Contains(r.Reason, "not a repo's name") {
			t.Errorf("%s: %s %s", repos, r.Status, r.Reason)
		}
	}
}

// anfsd.rules (anfs-hgiui): on: and wake:, a bare on: type; a notify: rule is a notification, not
// a wake: rule; as: is no key of a rule
func TestRules(t *testing.T) {
	const head = "id: abcde23456\nagm: {agents: {maintainer: {harness: claude}}}\nanfsd:\n"
	p := func(body string) *Space { return Parse([]byte(head+body), "x", "/x", env(t)) }
	s := p(`  rules:
    - {name: fix, on: {type: report.created, data: {to: file}}, wake: maintainer, prompt: x}
    - {name: bare, on: report.*, wake: maintainer, prompt: x, enabled: false}
    - {on: run.waiting, notify: person}
`)
	if s.Err != nil || len(s.Warnings) != 0 || len(s.Rules) != 2 || len(s.NotifyRules) != 1 {
		t.Fatalf("%v %v %d %d", s.Err, s.Warnings, len(s.Rules), len(s.NotifyRules))
	}
	if r := s.Rules[0]; r.Status != StatusOK || r.As != "maintainer" || r.On.Data["to"] != "file" {
		t.Errorf("%+v", r)
	}
	if r := s.Rules[1]; r.Status != StatusDisabled || r.On.Type != "report.*" {
		t.Errorf("%+v", r)
	}
	for body, want := range map[string]string{
		"  rules:\n    - {name: a, on: report.created, as: maintainer, prompt: x}\n":                   "unknown key as",
		"  rules:\n    - {name: a, on: report.created, wake: maintainer, notify: person, prompt: x}\n": "two rules",
		"  rules:\n    - {name: a, on: report.created, prompt: x}\n":                                   "wake: is required",
		"  rules: {a: b}\n": "anfsd.rules: is a list of rules",
	} {
		s = p(body)
		if len(s.Rules) != 1 || s.Rules[0].Status != StatusInvalid || !strings.Contains(s.Rules[0].Reason, want) {
			t.Errorf("%s: want %q, got %+v", body, want, s.Rules)
		}
	}
}

// agm's keys (anfs-1msga): agent:, run:, session:; a long-running role is agm's, not a rule's
func TestAgmRoleKeys(t *testing.T) {
	y := `id: abcde23456
agm:
  agents:
    coordinator: {agent: anfs/coordinator, run: always, session: interactive}
    helper: {agent: helper, run: always, session: headless, harness: some-harness, budget_usd: 2}
    def: {agent: reviewer}
    m: {harness: claude, run: event}
    bad-run: {harness: claude, run: sometimes}
    bad-session: {harness: claude, session: tty}
    bad-agent: {agent: "a/b/c"}
    none: {model: x}
anfsd:
  rules:
    - {name: r, on: {type: x.y}, wake: m, prompt: x}
    - {name: c, on: {type: x.y}, wake: coordinator, prompt: x}
    - {name: d, on: {type: x.y}, wake: def, prompt: x}
    - {name: e, on: {type: x.y}, wake: def, harness: claude, prompt: x}
`
	s := Parse([]byte(y), "anfs", "/sp", env(t))
	c := s.Roles["coordinator"]
	if c.Err() != nil || c.Agent != "anfs/coordinator" || c.Run != RunAlways || c.Session != SessionInteractive || c.Harness != "" {
		t.Errorf("coordinator %+v %v", c, c.Err())
	}
	if h := s.Roles["helper"]; h.Err() != nil || h.Harness != "some-harness" || h.BudgetUSD != 2 {
		t.Errorf("helper %+v %v", h, h.Err())
	}
	for name, want := range map[string]string{"bad-run": "event or always", "bad-session": "interactive or headless", "bad-agent": "agent definition", "none": "harness: is required"} {
		if err := s.Roles[name].Err(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", name, err, want)
		}
	}
	got := map[string]string{}
	for _, r := range s.Rules {
		got[r.Name] = r.Status + " " + r.Reason
	}
	if !strings.HasPrefix(got["r"], StatusOK) || !strings.Contains(got["c"], "runs always") || !strings.Contains(got["d"], "has no harness") || !strings.HasPrefix(got["e"], StatusOK) {
		t.Errorf("%q", got)
	}
}

// anfs-98gdy: the shape before the blocks is refused, never read: each old top-level key anfsd or
// agm.agents had names where it is now and wsm migrate <space>; the space's rules do not load
func TestOldKeysRefused(t *testing.T) {
	e := env(t)
	for key, now := range map[string]string{
		"agents: {m: {harness: claude}}":                "agents: is agm.agents now",
		"approvals: {merge: auto}":                      "approvals: is anfsd.approvals now",
		"access: [{path: /srv, mode: read}]":            "access: is anfsd.access now",
		"rules: [{on: run.failed, notify: person}]":     "rules: is anfsd.rules now",
		"post_merge: {anfs/kernel: [make]}":             "post_merge: is anfsd.post_merge now",
		"dispatcher: none":                              "dispatcher: is anfsd.dispatcher now",
		"dispatch: [{name: r, on: {type: x.y}, as: m}]": "dispatch: is anfsd.rules (each entry a rule, as: is wake:) now",
		"notify: [approval.requested]":                  "notify: is anfsd.rules (a notification is a rule: - {on: <type>, notify: person}) now",
	} {
		y := "id: abcde23456\n" + key + "\nagm: {agents: {m: {harness: claude}}}\nanfsd:\n  rules:\n    - {name: r, on: {type: report.created}, wake: m, prompt: x}\n"
		s := Parse([]byte(y), "acme/team", "/x", e)
		if s.Err == nil || !strings.Contains(s.Err.Error(), now) || !strings.Contains(s.Err.Error(), "next: wsm migrate acme/team") {
			t.Errorf("%s: %v, want %q", key, s.Err, now)
			continue
		}
		if len(s.Rules) != 1 || s.Rules[0].Status != StatusInvalid || s.Rules[0].Loaded() || len(s.NotifyRules) != 0 {
			t.Errorf("%s: %+v", key, s.Rules)
		}
		// nothing of the old key is read
		if s.Approvals.String() != "merge=person,install=person,push=person" || s.Dispatcher != DispatcherAnfsd || s.PostMerge != nil || len(s.Access) != 0 {
			t.Errorf("%s read: %s %s %v %v", key, s.Approvals, s.Dispatcher, s.PostMerge, s.Access)
		}
	}
	// two at once: both named, once the hint; a space without a path: <space>
	s := Parse([]byte("id: abcde23456\nagents: {}\napprovals: {}\n"), "", "/x", e)
	if s.Err == nil || s.Err.Error() != "the old shape: agents: is agm.agents now; approvals: is anfsd.approvals now (next: wsm migrate <space>)" {
		t.Errorf("%v", s.Err)
	}
	// other tools' blocks and keys are not anfsd's: no error
	if s := Parse([]byte("id: abcde23456\nwsm: {on_enter: ask}\npsm: {skills: []}\ndsm: {stores: {docs: docs}}\nrsm: {reports: []}\nrepositories: []\n"), "x", "/x", e); s.Err != nil {
		t.Errorf("other blocks: %v", s.Err)
	}
}

// anfsd: is its keys only: dispatch: and notify: in it are refused, saying where each entry goes;
// any other unknown key is refused too; a block that is not a map, likewise; an empty one is none
func TestAnfsdBlock(t *testing.T) {
	e := env(t)
	p := func(block string) *Space {
		return Parse([]byte("id: abcde23456\nagm: {agents: {m: {harness: claude}}}\nanfsd:\n"+block), "anfs", "/x", e)
	}
	for block, want := range map[string]string{
		"  dispatch: [{name: r, on: {type: x.y}, as: m, prompt: x}]\n": "anfsd.dispatch: is no key: each entry is an anfsd.rules entry (as: is wake:) (next: wsm migrate anfs)",
		"  notify: [approval.requested]\n":                             "anfsd.notify: is no key: a notification is an anfsd.rules entry, - {on: <type>, notify: person} (next: wsm migrate anfs)",
		"  colour: red\n":                                              "anfsd.colour: not a key of anfsd's (approvals, access, rules, post_merge, dispatcher)",
	} {
		s := p(block + "  rules: [{name: r, on: x.y, wake: m, prompt: x}]\n")
		if s.Err == nil || s.Err.Error() != want || s.Rules[0].Status != StatusInvalid {
			t.Errorf("%s: %v, want %q", block, s.Err, want)
		}
	}
	if s := Parse([]byte("id: abcde23456\nanfsd: [rules]\n"), "x", "/x", e); s.Err == nil || !strings.Contains(s.Err.Error(), "anfsd: is a map") {
		t.Errorf("a list: %v", s.Err)
	}
	for _, y := range []string{"id: abcde23456\nanfsd:\n", "id: abcde23456\nanfsd: {}\n", "id: abcde23456\nanfsd: {rules: null, approvals: null}\n"} {
		if s := Parse([]byte(y), "x", "/x", e); s.Err != nil || len(s.Rules) != 0 || s.ApprovalsErr != nil {
			t.Errorf("%q: %v %v", y, s.Err, s.ApprovalsErr)
		}
	}
	// agm: not a map: no role, so every wake: rule is invalid, saying so
	s := Parse([]byte("id: abcde23456\nagm: [x]\nanfsd: {rules: [{name: r, on: x.y, wake: m, prompt: x}]}\n"), "x", "/x", e)
	if s.Err != nil || s.Rules[0].Status != StatusInvalid || !strings.Contains(s.Rules[0].Reason, "agm: is a map") {
		t.Errorf("%v %+v", s.Err, s.Rules[0])
	}
}

// agm.agents.coordinator (anfs-98gdy Q8): wake, window and arm are agm's (the interactive
// coordinator's), accepted and ignored; harness: none is no coordinator, no role and no error;
// any other key of a role is still refused
func TestCoordinatorRole(t *testing.T) {
	e := env(t)
	p := func(c string) *Space {
		return Parse([]byte("id: abcde23456\nagm:\n  agents:\n    coordinator: "+c+"\n    m: {harness: claude}\nanfsd:\n  rules:\n    - {name: r, on: x.y, wake: coordinator, prompt: x}\n"), "x", "/x", e)
	}
	s := p("{harness: claude, wake: [report.created, approval.requested], window: 5s, arm: hooks}")
	c := s.Roles["coordinator"]
	if s.Err != nil || c == nil || c.Err() != nil || c.Harness != "claude" || s.Rules[0].Status != StatusOK {
		t.Fatalf("%v %+v %+v", s.Err, c, s.Rules[0])
	}
	s = p("{harness: none, wake: [report.created], window: 5s, arm: task}")
	if _, ok := s.Roles["coordinator"]; ok || s.Err != nil || len(s.Roles) != 1 {
		t.Errorf("none: %v %v", s.Err, s.Roles)
	}
	if r := s.Rules[0]; r.Status != StatusInvalid || !strings.Contains(r.Reason, "coordinator is not a role of agm.agents") {
		t.Errorf("a rule waking none: %s %s", r.Status, r.Reason)
	}
	if c := p("{harness: claude, colour: red}").Roles["coordinator"]; c == nil || c.Err() == nil || !strings.Contains(c.Err().Error(), "unknown key colour") {
		t.Errorf("unknown key: %+v", c)
	}
	// wake, window, arm are the coordinator's only; none is not another role's harness
	s = Parse([]byte("id: abcde23456\nagm: {agents: {m: {harness: claude, wake: [x.y]}, n: {harness: none}}}\n"), "x", "/x", e)
	if s.Roles["m"].Err() == nil || !strings.Contains(s.Roles["m"].Err().Error(), "unknown key wake") ||
		s.Roles["n"].Err() == nil || !strings.Contains(s.Roles["n"].Err().Error(), `harness "none" is not one of`) {
		t.Errorf("%v / %v", s.Roles["m"].Err(), s.Roles["n"].Err())
	}
}

// FromRow: a row's sections as the file's blocks: absent or null ones are none; other blocks are
// not anfsd's; the id is wsm's
func TestFromRow(t *testing.T) {
	str := func(s string) *string { return &s }
	r := Installed{Space: "x", Dir: str("/sp/x"), ID: str("abcde23456"), Sections: map[string]json.RawMessage{
		"anfsd": json.RawMessage(`null`), "agm": json.RawMessage(`{"agents":{"m":{"harness":"claude"}}}`),
		"approvals": json.RawMessage(`{"merge":"auto"}`), "psm": json.RawMessage(`{"skills":[]}`)}}
	s := FromRow(r, env(t))
	if s.Err != nil || s.ID != "abcde23456" || len(s.Roles) != 1 || s.Approvals.String() != "merge=person,install=person,push=person" || s.File != "/sp/x/space.yml" {
		t.Errorf("%v %+v", s.Err, s)
	}
	r.ID = str("NOTANID")
	if s := FromRow(r, env(t)); s.Err == nil || !strings.Contains(s.Err.Error(), "is not 10 of a-z0-9") {
		t.Errorf("%v", s.Err)
	}
}
