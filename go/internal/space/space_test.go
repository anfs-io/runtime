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
  coordinator:
    harness: claude
    model: opus
    concurrency: 2
    queue: 3
    budget_usd: 5
    wake: [report.created]
    window: 5m
    arm: hooks
  routes:
    - name: fix-core-report
      on:
        type: report.created
        subject: "r-*"
        data: {to: file, package: "core/*"}
      wake: coordinator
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
  hooks: {start: {read: [CONTEXT.md]}}
  mcp: []
anfsd:
  access:
    - {path: ~/.local/share/anfs/sources, mode: read}
    - {path: $NOTES/anfs, mode: write}
    - {path: shared, mode: read}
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
	r := s.Routes[0]
	if r.Status != StatusOK || r.Reason != "" {
		t.Fatalf("status %s: %s", r.Status, r.Reason)
	}
	if r.Harness != "claude" || r.Model != "opus" || r.BudgetUSD != 5 || r.Concurrency() != 2 || r.Queue() != 3 {
		t.Errorf("coordinator: %+v %+v", r, s.Coordinator)
	}
	if r.Timeout != 2*time.Hour || r.Stale != time.Hour || r.Rate != (Rate{5, time.Minute}) || r.Retries != 1 || r.Overflow != "reject" || r.Hold != 5 {
		t.Errorf("limits: %v %v %v %v", r.Timeout, r.Stale, r.Rate, r.Retries)
	}
	if r.Job == nil || r.Job.Name != "fix-{{subject}}" || r.Job.Repos[0] != "core" || r.Space.Path != "anfs-dev" {
		t.Errorf("job %+v space %s", r.Job, r.Space.Path)
	}
	if len(r.Args) != 2 || r.Key() != "abcde23456/fix-core-report" || !r.Loaded() {
		t.Errorf("args %v key %s", r.Args, r.Key())
	}
}

func TestDefaults(t *testing.T) {
	s := Parse([]byte(`id: abcde23456
agm:
  coordinator: {harness: claude}
  routes:
    - {name: r, on: {type: report.created}, wake: coordinator, prompt: hi}
`), "x", "/x", env(t))
	r := s.Routes[0]
	if r.Status != StatusOK || r.Timeout != time.Hour || r.Stale != 24*time.Hour || r.Rate != (Rate{20, time.Hour}) ||
		r.Retries != 0 || r.Job != nil || r.Concurrency() != 1 || r.Queue() != 10 || !r.Enabled || r.Overflow != "delay" || r.Hold != 20 {
		t.Errorf("%s %s %+v %+v", r.Status, r.Reason, r, s.Coordinator)
	}
}

// agm's block is agm's: anfsd reads its coordinator only (hooks, mcp and any other key are agm's)
func TestAgmBlockCoordinatorOnly(t *testing.T) {
	s := Parse([]byte(`id: abcde23456
agm:
  coordinator: {harness: claude}
  hooks: {start: {read: [CONTEXT.md]}, before-edit: {guard: block}}
  mcp: [{name: x, command: y}]
  routes:
    - {name: r, on: {type: report.created}, wake: coordinator, prompt: hi}
`), "x", "/x", env(t))
	if s.Err != nil {
		t.Fatal(s.Err)
	}
	if s.Coordinator == nil || s.Coordinator.Harness != "claude" {
		t.Errorf("coordinator: %+v", s.Coordinator)
	}
	if s.Routes[0].Status != StatusOK {
		t.Errorf("%s %s", s.Routes[0].Status, s.Routes[0].Reason)
	}
}

func rule(t *testing.T, extraTop, ruleYAML string, e Env) *Route {
	t.Helper()
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "prompts"), 0o755)
	os.WriteFile(filepath.Join(dir, "prompts/p.md"), []byte("A report: {{subject}}\n"), 0o644)
	y := "id: abcde23456\nagm:\n  coordinator: {harness: claude}\n  routes:\n    - " + ruleYAML + "\nanfsd:\n" + extraTop
	s := Parse([]byte(y), "sp", dir, e)
	if len(s.Routes) == 0 {
		t.Fatalf("no rule from %s", y)
	}
	return s.Routes[0]
}

func TestInvalid(t *testing.T) {
	cases := []struct{ top, rule, reason string }{
		{"", `{on: {type: report.created}, wake: coordinator, prompt: x}`, "name: is required"},
		{"", `{name: Bad_Name, on: {type: report.created}, wake: coordinator, prompt: x}`, "a-z, 0-9 and -"},
		{"", `{name: r, wake: coordinator, prompt: x}`, "on: is required"},
		{"", `{name: r, on: {subject: x}, wake: coordinator, prompt: x}`, "on.type: is required"},
		{"", `{name: r, on: {type: run.completed}, wake: coordinator, prompt: x}`, "anfsd's own run.completed"},
		{"", `{name: r, on: {type: "run.*"}, wake: coordinator, prompt: x}`, "a run would start runs"},
		{"", `{name: r, on: {type: "*"}, wake: coordinator, prompt: x}`, "a run would start runs"},
		{"", `{name: r, on: {type: report.created, colour: red}, wake: coordinator, prompt: x}`, "unknown key colour"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, colour: red}`, "unknown key colour"},
		{"", `{name: r, on: {type: report.created}, prompt: x}`, "wake: is required"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, as: m, prompt: x}`, "unknown key as"},
		{"", `{name: r, on: {type: report.created}, wake: nobody, prompt: x}`, "wake: names the coordinator, a space's one standing position (roles are retired)"},
		{"", `{name: r, on: {type: report.created}, wake: maintainer, prompt: x}`, "maintainer is not the coordinator"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, budget_usd: 0}`, "budget_usd is a positive number"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, agent: anfs/x}`, "unknown key agent"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, harness: gpt, prompt: x}`, `harness "gpt" is not one of`},
		{"", `{name: r, on: {type: report.created}, wake: coordinator}`, "prompt: or prompt_file: is required"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, prompt_file: prompts/p.md}`, "exactly one"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt_file: prompts/none.md}`, "prompt_file prompts/none.md: no such file"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: "{{colour}}"}`, "{{colour}} is not a template name"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, job: {name: "{{run}}", repos: [core]}}`, "job.name: {{run}} is not a template name"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, job: {name: x}}`, "job: needs a name and repos"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, job: always}`, "job: is {name, repos} or none"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, timeout: 13h}`, "not within 12h"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, timeout: soon}`, "timeout:"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, rate: lots}`, "starts per window"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, retries: 3}`, "retries: 3 is 0 to 2"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, overflow: drop}`, `overflow: "drop" is delay or reject`},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, hold: 201}`, "hold: 201 is 0 to 200"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, hold: -1}`, "hold: -1 is 0 to 200"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, args: [--dangerously-skip-permissions]}`, "anfsd never skips permissions"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, args: ["--permission-mode=bypassPermissions"]}`, "anfsd never skips permissions"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, harness: opencode, budget_usd: 3, prompt: x, args: [--auto]}`, "anfsd never skips permissions"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, args: ["--mcp-config=/x.json"]}`, "anfsd never skips permissions"},
		{"", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, args: [--plugin-dir, /p]}`, "anfsd never skips permissions"},
		{"  access: [{path: /, mode: read}]\n", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x}`, "not / or $HOME itself"},
		{"  access: [{path: \"~\", mode: write}]\n", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x}`, "not / or $HOME itself"},
		{"  access: [{path: $HOME/, mode: write}]\n", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x}`, "not / or $HOME itself"},
		{"  access: [{path: $NOPE/x, mode: read}]\n", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x}`, "$NOPE is not set"},
		{"  access: [{path: /srv, mode: rw}]\n", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x}`, "mode is read or write"},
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
	r := rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x}`, env(t, "claude"))
	if r.Status != StatusUnavailable || !strings.Contains(r.Reason, "harness claude: claude is not on anfsd's PATH") || r.Loaded() {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, harness: antigravity, prompt: x}`, env(t, "agy"))
	if r.Status != StatusUnavailable || !strings.Contains(r.Reason, "agy is not on") {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, job: {name: j, repos: [core]}}`, env(t, "agm"))
	if r.Status != StatusUnavailable || !strings.Contains(r.Reason, "job: needs agm job") || !strings.Contains(r.Reason, "ppm install anfs/agm") {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	// both missing: both said
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, job: {name: j, repos: [core]}}`, env(t, "agm", "claude"))
	if r.Status != StatusUnavailable || !strings.Contains(r.Reason, "claude is not on") || !strings.Contains(r.Reason, "agm job") {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	// wrong in itself: invalid, whatever this machine has
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, job: {name: j, repos: [core]}}`, env(t, "agm"))
	if r.Status != StatusInvalid || !strings.Contains(r.Reason, "prompt") {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	// disabled: disabled, the missing program a warning
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, enabled: false, job: {name: j, repos: [core]}}`, env(t, "agm"))
	if r.Status != StatusDisabled || len(r.Warnings) != 1 || !strings.Contains(r.Warnings[0], "unavailable here: job: needs agm job") {
		t.Errorf("%s %v", r.Status, r.Warnings)
	}
	// job: none needs no agm job
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, job: none}`, env(t, "agm"))
	if r.Status != StatusOK || r.Job != nil {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
}

func TestStatuses(t *testing.T) {
	e := env(t)
	for _, c := range []struct{ rule, status string }{
		{`{name: r, on: {type: report.created}, wake: coordinator, prompt_file: prompts/p.md, enabled: false}`, StatusDisabled},
		// no harness but claude can be held to a tool set (anfs-f03d): unavailable, not run unlimited
		{`{name: r, on: {type: report.created}, wake: coordinator, harness: pi, prompt: x}`, StatusUnavailable},
		{`{name: r, on: {type: report.created}, wake: coordinator, harness: antigravity, prompt: x}`, StatusUnavailable},
		{`{name: r, on: {type: report.created}, wake: coordinator, harness: opencode, prompt: x}`, StatusUnavailable},
		{`{name: r, on: {type: report.created}, wake: coordinator, prompt_file: prompts/p.md}`, StatusOK},
	} {
		r := rule(t, "", c.rule, e)
		if r.Status != c.status {
			t.Errorf("%s: %s (%s), want %s", c.rule, r.Status, r.Reason, c.status)
		}
	}
	r := rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, harness: pi, prompt: x}`, e)
	if !strings.Contains(r.Reason, "tools: pi cannot be held to a tool set") || r.Loaded() {
		t.Errorf("pi: %s %s", r.Status, r.Reason)
	}
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, harness: opencode, budget_usd: 3, prompt: x}`, e)
	if len(r.Warnings) != 1 || !strings.Contains(r.Warnings[0], "budget_usd is claude's only") {
		t.Errorf("warnings %v", r.Warnings)
	}
	r = rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, prompt_file: prompts/p.md}`, e)
	if r.Prompt != "A report: {{subject}}\n" || !strings.HasSuffix(r.PromptFile, "/prompts/p.md") {
		t.Errorf("prompt %q from %s", r.Prompt, r.PromptFile)
	}
}

// tools: (anfs-f03d): the rule's, else the coordinator's, else the read-only default; the file tools
// bare; never a skip
func TestTools(t *testing.T) {
	e := env(t)
	parse := func(coordTools, ruleTools string) *Route {
		dir := t.TempDir()
		y := "id: abcde23456\nagm:\n  coordinator: {harness: claude" + coordTools + "}\n  routes:\n    - {name: r, on: {type: x.y}, wake: coordinator, prompt: x" + ruleTools + "}\n"
		return Parse([]byte(y), "sp", dir, e).Routes[0]
	}
	r := parse("", "")
	if r.Status != StatusOK || strings.Join(r.Tools, " ") != "Read Grep Glob" || r.ToolsFrom != "default" || r.DisallowedTools != nil {
		t.Errorf("default: %s %v %s", r.Status, r.Tools, r.ToolsFrom)
	}
	r = parse(`, tools: [Read, Edit, "Bash(git commit:*)"], disallowed_tools: [WebFetch]`, "")
	if r.Status != StatusOK || strings.Join(r.Tools, " ") != "Read Edit Bash(git commit:*)" || r.ToolsFrom != "coordinator" || strings.Join(r.DisallowedTools, " ") != "WebFetch" {
		t.Errorf("coordinator: %s %s %v %s %v", r.Status, r.Reason, r.Tools, r.ToolsFrom, r.DisallowedTools)
	}
	// the rule's replace the coordinator's, whole; tools: [] is no tool at all
	r = parse(`, tools: [Read, Edit], disallowed_tools: [WebFetch]`, `, tools: [Grep], disallowed_tools: []`)
	if strings.Join(r.Tools, " ") != "Grep" || r.ToolsFrom != "rule" || len(r.DisallowedTools) != 0 {
		t.Errorf("rule: %v %s %v", r.Tools, r.ToolsFrom, r.DisallowedTools)
	}
	r = parse("", `, tools: []`)
	if r.Status != StatusOK || r.Tools == nil || len(r.Tools) != 0 || r.ToolsFrom != "rule" {
		t.Errorf("none: %v %s", r.Tools, r.ToolsFrom)
	}
	for _, c := range []struct{ coord, rule, reason string }{
		{"", `, tools: ["Edit(/etc/**)"]`, "Edit(/etc/**) takes no path"},
		{"", `, tools: ["Read(~/x)"]`, "takes no path"},
		{"", `, tools: ["Bash(git push"]`, "is not a tool rule"},
		{"", `, tools: ["rm -rf"]`, "is not a tool rule"},
		{"", `, tools: [""]`, "is not a tool rule"},
		{"", `, tools: Read`, "into []string"},
		{"", `, disallowed_tools: ["Bash()"]`, "disallowed_tools"},
		{"", `, tools: ["Bash(claude --dangerously-skip-permissions:*)"]`, "never skips permissions"},
		{`, tools: ["Write(/x)"]`, "", "agm.coordinator: tools: Write(/x) takes no path"},
	} {
		r := parse(c.coord, c.rule)
		if r.Status != StatusInvalid || !strings.Contains(r.Reason, c.reason) {
			t.Errorf("%s%s: %s %q, want %q", c.coord, c.rule, r.Status, r.Reason, c.reason)
		}
	}
}

func TestDuplicateAndOthersLoad(t *testing.T) {
	s := Parse([]byte(`id: abcde23456
agm:
  coordinator: {harness: claude}
  routes:
    - {name: r, on: {type: report.created}, wake: coordinator, prompt: x}
    - {name: r, on: {type: report.closed}, wake: coordinator, prompt: x}
    - {name: s, on: {type: report.closed}, wake: coordinator, prompt: "{{bogus}}"}
    - {name: t, on: {type: source.updated, space: "*"}, wake: coordinator, prompt: x}
`), "sp", "/sp", env(t))
	got := []string{}
	for _, r := range s.Routes {
		got = append(got, r.Name+"="+r.Status)
	}
	if strings.Join(got, " ") != "r=ok r=invalid s=invalid t=ok" {
		t.Errorf("%v", got)
	}
	if !strings.Contains(s.Routes[1].Reason, "named twice") {
		t.Error(s.Routes[1].Reason)
	}
	// no id: every rule invalid
	s = Parse([]byte("agm: {coordinator: {harness: claude}, routes: [{name: r, on: {type: x.y}, wake: coordinator, prompt: x}]}\n"), "sp", "/sp", env(t))
	if s.Routes[0].Status != StatusInvalid || !strings.Contains(s.Routes[0].Reason, "no id:") {
		t.Errorf("%s %s", s.Routes[0].Status, s.Routes[0].Reason)
	}
	// a bad coordinator makes its wake: rules invalid; its notify: rules still load
	s = Parse([]byte("id: abcde23456\nagm: {coordinator: {harness: claude, concurrency: 0}, routes: [{name: r, on: {type: x.y}, wake: coordinator, prompt: x}]}\nanfsd: {routes: [{on: run.failed, notify: person}]}\n"), "sp", "/sp", env(t))
	if s.Routes[0].Status != StatusInvalid || !strings.Contains(s.Routes[0].Reason, "concurrency is at least 1") || len(s.NotifyRules) != 1 {
		t.Errorf("%s %s / %d", s.Routes[0].Status, s.Routes[0].Reason, len(s.NotifyRules))
	}
}

func ev(scope, typ, subject string, data map[string]string) cloudevent.Event {
	return cloudevent.Event{ID: "x", Type: "io.anfs." + typ, Subject: subject, Scope: scope, Data: data, Actor: "shell:t"}
}

func TestMatching(t *testing.T) {
	s := Parse([]byte(full), "anfs-dev", "/spaces/anfs-dev", env(t))
	r := s.Routes[0]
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
		r := &Route{Space: s, On: On{Type: c.typ, Space: c.space}}
		if got := r.FilterSubject(); got != c.want {
			t.Errorf("%s: %s, want %s", c.typ, got, c.want)
		}
	}
}

// Rules on other namespaces' types use the short type (SPEC.md §2): on.type in either form is
// held short, matches that namespace's events and no anfs one (gap 12)
func TestOtherNamespaces(t *testing.T) {
	for _, typ := range []string{"io.cnfs.partitia.report.*", "cnfs.partitia.report.*"} {
		r := rule(t, "", `{name: r, on: {type: "`+typ+`"}, wake: coordinator, prompt: x}`, env(t))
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
		if r := rule(t, "", `{name: r, on: {type: "`+typ+`"}, wake: coordinator, prompt: x}`, env(t)); r.On.Type != "report.created" || r.FilterSubject() != "anfs.abcde23456.anfs.report.created" {
			t.Errorf("%s: %s %s", typ, r.On.Type, r.FilterSubject())
		}
	}
	// on.data and {{data.<key>}} read top-level strings: a number never matches, renders empty
	r := rule(t, "", `{name: r, on: {type: "cnfs.*", data: {n: "*"}}, wake: coordinator, prompt: x}`, env(t))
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

// Discover (anfs-1e99h Q6: from the bus, no wsm called): each space from its row of wsm's
// projection, its anfsd block from sections, agm's from agm's projection (the file is never read:
// here there is none), relative paths from its dir; a row without an id or a dir, or an invalid
// one, is left out; wsm's projection missing, unreadable or another host's is ErrSpacesMissing
func TestDiscover(t *testing.T) {
	sp := filepath.Join(t.TempDir(), "anfs-dev")
	os.MkdirAll(filepath.Join(sp, "prompts"), 0o755)
	os.WriteFile(filepath.Join(sp, "prompts/p.md"), []byte("A report: {{subject}}\n"), 0o644)
	rows := map[string]string{
		"abcde23456": `{"space":"anfs-dev","status":"ok","dir":"` + sp + `","id":"abcde23456","sections":{
   "psm":{"skills":["anfs/dsm"]},
   "agm":{"coordinator":{"harness":"opencode"},"mcp":[]},
   "anfsd":{"access":[{"path":"shared","mode":"read"}],"approvals":{"merge":"auto"},
     "routes":[{"on":"run.failed","notify":"person"}],
     "post_merge":{"anfs/kernel":["make","test"]}}}}`,
		"bbbbb23456": `{"space":"bare","status":"ok","dir":"/bare","id":"bbbbb23456","sections":{}}`,
		"zzzzz23456": `{"space":"gone","status":null,"dir":null,"id":"zzzzz23456"}`,
		"ccccc23456": `{"space":"bad","status":"invalid","dir":"/bad","id":"ccccc23456","sections":{}}`,
	}
	list := `[{"space":"anfs-dev","id":"abcde23456"},{"space":"bare","id":"bbbbb23456"},{"space":"noid","id":""},
	  {"space":"gone","id":"zzzzz23456"},{"space":"bad","id":"ccccc23456"}]`
	// wsm's projection of h1's and h2's spaces (the list, then each), and agm's (projection.go):
	// anfs-dev's coordinator and routes; bare's none
	bus := map[string]string{
		SpacesKey("h1"): `{"host":"h1","published":"2026-12-28T00:00:00Z","spaces":` + list + `}`,
		SpacesKey("h2"): `{"host":"h2","published":"2026-12-28T00:00:00Z","spaces":` + list + `}`,
		RoutesKey("h1", "abcde23456"): `{"space":"anfs-dev","id":"abcde23456","host":"h1","published":"2026-12-28T00:00:00Z",
		  "agm":{"coordinator":{"harness":"claude","wake":["report.created"]},
		  "routes":[{"name":"fix","on":"report.created","wake":"coordinator","prompt_file":"prompts/p.md"}]}}`,
		RoutesKey("h1", "bbbbb23456"): `{"space":"bare","id":"bbbbb23456","host":"h1","agm":null}`,
	}
	for id, r := range rows {
		bus[SpaceKey("h1", id)], bus[SpaceKey("h2", id)] = r, r
	}
	look := func(k string) ([]byte, bool) { v, ok := bus[k]; return []byte(v), ok }
	spaces, err := Discover(env(t), look, "h1")
	if err != nil || len(spaces) != 2 {
		t.Fatalf("%v %+v", err, spaces)
	}
	s := spaces[0]
	if s.Err != nil || s.Path != "anfs-dev" || s.ID != "abcde23456" || s.Dir != sp || s.File != filepath.Join(sp, "space.yml") {
		t.Fatalf("%v %s %s %s %s", s.Err, s.Path, s.ID, s.Dir, s.File)
	}
	if r := Rules(spaces); len(r) != 1 || r[0].Status != StatusOK || r[0].Space.Path != "anfs-dev" || r[0].Prompt != "A report: {{subject}}\n" {
		t.Fatalf("%+v", r)
	}
	if len(s.Access) != 1 || s.Access[0].Path != filepath.Join(sp, "shared") || len(s.NotifyRules) != 1 || s.Approvals.String() != "merge=auto,install=person,push=person" ||
		strings.Join(s.PostMerge["anfs/kernel"], " ") != "make test" {
		t.Errorf("%v %d %s %v", s.Access, len(s.NotifyRules), s.Approvals, s.PostMerge)
	}
	if s.Coordinator == nil || s.Coordinator.Harness != "claude" {
		t.Errorf("coordinator %+v", s.Coordinator)
	}
	if b := spaces[1]; b.Err != nil || b.ID != "bbbbb23456" || len(b.Routes) != 0 || b.Coordinator != nil || b.Approvals.String() != "merge=person,install=person,push=person" {
		t.Errorf("bare: %v %+v", b.Err, b)
	}
	// wsm's projection missing, unreadable, another host's, or no bus read: no space at all
	for name, c := range map[string]struct {
		look Lookup
		host string
		want string
	}{
		"missing": {look, "h3", "spaces.h3): no space loads until wsm publishes it"},
		"no bus":  {nil, "h1", "the bus's state is not read"},
		"bad":     {func(string) ([]byte, bool) { return []byte("{"), true }, "h1", "spaces.h1 cannot be read"},
		"another": {func(string) ([]byte, bool) { return []byte(bus[SpacesKey("h2")]), true }, "h1", `is of host "h2"`},
	} {
		if sp, err := Discover(env(t), c.look, c.host); !errors.Is(err, ErrSpacesMissing) || sp != nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v %v", name, sp, err)
		}
	}
	// another host's agm projections are not this one's; a projection missing, or of another
	// space, dispatches nothing of the space: one route, missing, says why (anfs-1e99h Q13)
	spaces, _ = Discover(env(t), look, "h2")
	for _, sp := range spaces {
		if len(sp.Routes) != 1 || sp.Routes[0].Status != StatusMissing || sp.Routes[0].Loaded() || sp.Coordinator != nil ||
			!strings.Contains(sp.Routes[0].Reason, "routes.h2."+sp.ID) || len(sp.NotifyRules) != map[string]int{"anfs-dev": 1}[sp.Path] {
			t.Errorf("h2 %s: %+v %+v", sp.Path, sp.Routes, sp.Coordinator)
		}
	}
	bus[RoutesKey("h1", "bbbbb23456")] = `{"space":"anfs-dev","id":"abcde23456","agm":null}`
	spaces, _ = Discover(env(t), look, "h1")
	if r := spaces[1].Routes; len(r) != 1 || r[0].Status != StatusMissing || !strings.Contains(r[0].Reason, `is of space "abcde23456"`) {
		t.Errorf("another's: %+v", r)
	}
	// a space's own projection missing, or of another space: nothing of it loads, one route
	// missing says why; the others load
	delete(bus, SpaceKey("h1", "abcde23456"))
	bus[SpaceKey("h1", "bbbbb23456")] = rows["abcde23456"]
	spaces, err = Discover(env(t), look, "h1")
	if err != nil || len(spaces) != 2 {
		t.Fatalf("%v %+v", err, spaces)
	}
	for i, want := range []string{"is not on the bus (space.h1.abcde23456)", "space.h1.bbbbb23456 is of another space"} {
		if r := spaces[i].Routes; len(r) != 1 || r[0].Status != StatusMissing || !strings.Contains(r[0].Reason, want) || len(spaces[i].NotifyRules) != 0 {
			t.Errorf("%d: %+v", i, r)
		}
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

// Discover reads the steps in force from the rows of wsm policy ls each space has in wsm's
// projection: a subspace that states none inherits the root's auto, and its own looser merge under
// the root's person is not applied
func TestDiscoverPolicies(t *testing.T) {
	dir := t.TempDir()
	bus := map[string]string{SpacesKey("h1"): `{"host":"h1","spaces":[{"space":"acme","id":"rootroot22"},{"space":"acme/team","id":"subsub2222"}]}`,
		SpaceKey("h1", "rootroot22"): `{"space":"acme","status":"ok","dir":"` + filepath.Join(dir, "acme") + `","id":"rootroot22","sections":{"anfsd":{"approvals":{"merge":"person","push":"auto"}}},
  "policies":[{"space":"acme","field":"anfsd.approvals.merge","value":"person","from":"acme","declared":"person","by":"anfsd","id":"rootroot22"},
   {"space":"acme","field":"anfsd.approvals.install","value":"","from":"","declared":"","by":"anfsd","id":"rootroot22"},
   {"space":"acme","field":"anfsd.approvals.push","value":"auto","from":"acme","declared":"auto","by":"anfsd","id":"rootroot22"}]}`,
		SpaceKey("h1", "subsub2222"): `{"space":"acme/team","status":"ok","dir":"` + filepath.Join(dir, "acme/team") + `","id":"subsub2222","sections":{"anfsd":{"approvals":{"merge":"auto"}}},
  "policies":[{"space":"acme/team","field":"anfsd.approvals.merge","value":"person","from":"acme","declared":"auto","by":"anfsd","id":"subsub2222"},
   {"space":"acme/team","field":"anfsd.approvals.install","value":"","from":"","declared":"","by":"anfsd","id":"subsub2222"},
   {"space":"acme/team","field":"anfsd.approvals.push","value":"auto","from":"acme","declared":"","by":"anfsd","id":"subsub2222"}]}`}
	look := func(k string) ([]byte, bool) { v, ok := bus[k]; return []byte(v), ok }
	spaces, err := Discover(env(t), look, "h1")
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
	yml := "id: abcde23456\nagm:\n  coordinator: {harness: claude}\n  routes:\n    - {name: r, on: {type: report.created}, wake: coordinator, prompt: hi}\n    - {name: bad, on: {type: run.failed}, wake: coordinator, prompt: hi}\nanfsd:\n  %s\n"
	s := Parse([]byte(fmt.Sprintf(yml, "dispatcher: none")), "x", "/x", e)
	if s.Dispatcher != DispatcherNone || s.Routes[0].Status != StatusOff || s.Routes[0].Reason != "anfsd.dispatcher: none" || s.Routes[0].Loaded() ||
		s.Routes[1].Status != StatusInvalid {
		t.Errorf("%s %+v %+v", s.Dispatcher, s.Routes[0], s.Routes[1])
	}
	if s := Parse([]byte(fmt.Sprintf(yml, "dispatcher: anfsd")), "x", "/x", e); s.Routes[0].Status != StatusOK {
		t.Errorf("%+v", s.Routes[0])
	}
	if s := Parse([]byte(fmt.Sprintf(yml, "")), "x", "/x", e); s.Dispatcher != DispatcherAnfsd || s.Routes[0].Status != StatusOK {
		t.Errorf("%s %+v", s.Dispatcher, s.Routes[0])
	}
	s = Parse([]byte(fmt.Sprintf(yml, "dispatcher: firstmate")), "x", "/x", e)
	if s.Routes[0].Status != StatusInvalid || !strings.Contains(s.Routes[0].Reason, `anfsd.dispatcher: "firstmate" is anfsd or none`) {
		t.Errorf("%+v", s.Routes[0])
	}
}

func TestApprovalsAndLand(t *testing.T) {
	const base = `id: abcde23456
agm:
  coordinator: {harness: claude}
  routes:
    - name: fix
      on: {type: report.created}
      wake: coordinator
      job: {name: "fix-{{subject}}", repos: [core, stack]}
      prompt: x
%s
anfsd:
  %s
`
	parse := func(approvals, rule string) *Space {
		return Parse([]byte(fmt.Sprintf(base, rule, approvals)), "anfs-dev", "/s", env(t))
	}
	// none: all person, no land
	s := parse("", "")
	if s.ApprovalsErr != nil || s.Approvals.String() != "merge=person,install=person,push=person" || s.Routes[0].Land != nil {
		t.Fatalf("%v %v %v", s.ApprovalsErr, s.Approvals, s.Routes[0].Land)
	}
	// some auto; land and verify (templates rendered per argument)
	s = parse("approvals: {merge: auto, push: person}", `      land: [merge, install]
      verify: [anfs, work, run, "{{job}}", core, --, sh, -c, 'bats "packages/${1#core/}/tests"', sh, "{{data.package}}"]`)
	r := s.Routes[0]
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
		if s.ApprovalsErr == nil || s.Approvals.String() != "merge=person,install=person,push=person" || s.Routes[0].Status != StatusOK {
			t.Errorf("%s: %v %v %s", bad, s.ApprovalsErr, s.Approvals, s.Routes[0].Status)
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
		s := Parse([]byte(fmt.Sprintf(base, rule, "")), "anfs-dev", "/s", env(t, "nosuch"))
		r := s.Routes[0]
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
agm:
  coordinator: {harness: claude}
  routes:
    - {name: x, on: {type: report.created}, wake: coordinator, job: none, prompt: x, land: [merge], verify: ["true"]}
`), "anfs-dev", "/s", env(t))
	if r := s.Routes[0]; r.Status != StatusInvalid || !strings.Contains(r.Reason, "land: needs a job") {
		t.Errorf("%s %s", r.Status, r.Reason)
	}
	// a rule on run.auth-required would start runs
	s = Parse([]byte(`id: abcde23456
agm:
  coordinator: {harness: claude}
  routes:
    - {name: x, on: {type: run.auth-required}, wake: coordinator, prompt: x}
`), "anfs-dev", "/s", env(t))
	if r := s.Routes[0]; r.Status != StatusInvalid {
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
  routes:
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
	if strings.Join(got, " ") != "routes[0]=approval.requested|anfs.abcde23456.anfs.approval.requested core-reports=report.created|anfs.abcde23456.anfs.report.created routes[2]=run.failed|anfs.abcde23456.anfs.run.failed" {
		t.Errorf("rules %q", got)
	}
	w := strings.Join(s.Warnings, "\n")
	for _, want := range []string{`routes[4]: notify: "everyone" is person`, "routes[5]: on: unknown key colour (it notifies no one)", "rule core-reports is named twice"} {
		if !strings.Contains(w, want) {
			t.Errorf("warnings %q: want %q", s.Warnings, want)
		}
	}
	if len(s.Warnings) != 3 || len(s.Routes) != 0 {
		t.Errorf("warnings %q, rules %d", s.Warnings, len(s.Routes))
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
		r := rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, job: {name: j, repos: `+repos+`}}`, env(t))
		if r.Status == StatusInvalid {
			t.Errorf("%s: %s", repos, r.Reason)
		}
	}
	for _, repos := range []string{"[anfs/kernel/x]", "[/kernel]", "[../x]", "[anfs/]"} {
		r := rule(t, "", `{name: r, on: {type: report.created}, wake: coordinator, prompt: x, job: {name: j, repos: `+repos+`}}`, env(t))
		if r.Status != StatusInvalid || !strings.Contains(r.Reason, "not a repo's name") {
			t.Errorf("%s: %s %s", repos, r.Status, r.Reason)
		}
	}
}

// anfsd.routes (anfs-hgiui): on: and wake:, a bare on: type; a notify: rule is a notification, not
// a wake: rule; as: is no key of a rule
// TestRulesRenamed: anfsd.rules is refused, naming anfsd.routes (anfs-gptfs); no route loads
func TestRulesRenamed(t *testing.T) {
	s := Parse([]byte("id: abcde23456\nagm: {coordinator: {harness: claude}}\nanfsd:\n  rules:\n    - {name: r, on: x.y, wake: coordinator, prompt: x}\n"), "x", "/x", env(t))
	if s.Err == nil || !strings.Contains(s.Err.Error(), "anfsd.rules: is anfsd.routes now (rename the key)") || len(s.Routes) != 0 {
		t.Errorf("%v %d", s.Err, len(s.Routes))
	}
}

func TestRoutes(t *testing.T) {
	const head = "id: abcde23456\nagm:\n  coordinator: {harness: claude}\n"
	p := func(body string) *Space { return Parse([]byte(head+body), "x", "/x", env(t)) }
	s := p(`  routes:
    - {name: fix, on: {type: report.created, data: {to: file}}, wake: coordinator, prompt: x}
    - {name: bare, on: report.*, wake: coordinator, prompt: x, enabled: false}
anfsd:
  routes:
    - {on: run.waiting, notify: person}
`)
	if s.Err != nil || len(s.Warnings) != 0 || len(s.Routes) != 2 || len(s.NotifyRules) != 1 {
		t.Fatalf("%v %v %d %d", s.Err, s.Warnings, len(s.Routes), len(s.NotifyRules))
	}
	if r := s.Routes[0]; r.Status != StatusOK || r.Space.Path != "x" || r.On.Data["to"] != "file" {
		t.Errorf("%+v", r)
	}
	if r := s.Routes[1]; r.Status != StatusDisabled || r.On.Type != "report.*" {
		t.Errorf("%+v", r)
	}
	for body, want := range map[string]string{
		"  routes:\n    - {name: a, on: report.created, as: coordinator, prompt: x}\n":                   "unknown key as",
		"  routes:\n    - {name: a, on: report.created, wake: coordinator, notify: person, prompt: x}\n": "two rules",
		"  routes:\n    - {name: a, on: report.created, prompt: x}\n":                                    "wake: is required",
		"  routes: {a: b}\n": "agm.routes: is a list of routes",
		// the routes' homes (anfs-gptfs Q33 b): a notify route in agm.routes, a wake route in anfsd.routes
		"  routes:\n    - {name: n, on: run.failed, notify: person}\n":                           "a notify route is anfsd's",
		"anfsd:\n  routes:\n    - {name: w, on: report.created, wake: coordinator, prompt: x}\n": "a route that wakes the coordinator is agm.routes now (move it there",
	} {
		s = p(body)
		if len(s.Routes) != 1 || s.Routes[0].Status != StatusInvalid || !strings.Contains(s.Routes[0].Reason, want) {
			t.Errorf("%s: want %q, got %+v", body, want, s.Routes)
		}
	}
}

// a rule's run is the coordinator's headless work (anfs-5biq8): its harness, model and budget_usd
// unless the rule gives its own; concurrency and queue are the coordinator's
func TestRouteOverCoordinator(t *testing.T) {
	y := `id: abcde23456
agm:
  coordinator: {harness: claude, model: sonnet, budget_usd: 2, concurrency: 3, queue: 4}
  routes:
    - {name: own, on: {type: x.y}, wake: coordinator, prompt: x}
    - {name: over, on: {type: x.y}, wake: coordinator, model: opus, budget_usd: 7, prompt: x}
`
	s := Parse([]byte(y), "anfs", "/sp", env(t))
	own, over := s.Routes[0], s.Routes[1]
	if own.Status != StatusOK || own.Harness != "claude" || own.Model != "sonnet" || own.BudgetUSD != 2 || own.Concurrency() != 3 || own.Queue() != 4 {
		t.Errorf("own: %s %s %+v", own.Status, own.Reason, own)
	}
	if over.Status != StatusOK || over.Model != "opus" || over.BudgetUSD != 7 || over.Concurrency() != 3 || over.Queue() != 4 {
		t.Errorf("over: %s %s %+v", over.Status, over.Reason, over)
	}
	if own.Space.Path != "anfs" {
		t.Errorf("space %s", own.Space.Path)
	}
}

// anfs-98gdy: the shape before the blocks is refused, never read: each old top-level key anfsd or
// agents: had names where it is now and wsm migrate <space>; the space's rules do not load
func TestOldKeysRefused(t *testing.T) {
	e := env(t)
	for key, now := range map[string]string{
		"agents: {m: {harness: claude}}":                "agents: is agm.coordinator (roles are retired: a space has one coordinator) now",
		"approvals: {merge: auto}":                      "approvals: is anfsd.approvals now",
		"access: [{path: /srv, mode: read}]":            "access: is anfsd.access now",
		"rules: [{on: run.failed, notify: person}]":     "rules: is agm.routes (a route that wakes the coordinator) or anfsd.routes (a notify route) now",
		"post_merge: {anfs/kernel: [make]}":             "post_merge: is anfsd.post_merge now",
		"dispatcher: none":                              "dispatcher: is anfsd.dispatcher now",
		"dispatch: [{name: r, on: {type: x.y}, as: m}]": "dispatch: is agm.routes (each entry a route, as: is wake:) now",
		"notify: [approval.requested]":                  "notify: is anfsd.routes (a notification is a route: - {on: <type>, notify: person}) now",
	} {
		y := "id: abcde23456\n" + key + "\nagm:\n  coordinator: {harness: claude}\n  routes:\n    - {name: r, on: {type: report.created}, wake: coordinator, prompt: x}\n"
		s := Parse([]byte(y), "acme/team", "/x", e)
		if s.Err == nil || !strings.Contains(s.Err.Error(), now) || !strings.Contains(s.Err.Error(), "next: wsm migrate acme/team") {
			t.Errorf("%s: %v, want %q", key, s.Err, now)
			continue
		}
		if len(s.Routes) != 1 || s.Routes[0].Status != StatusInvalid || s.Routes[0].Loaded() || len(s.NotifyRules) != 0 {
			t.Errorf("%s: %+v", key, s.Routes)
		}
		// nothing of the old key is read
		if s.Approvals.String() != "merge=person,install=person,push=person" || s.Dispatcher != DispatcherAnfsd || s.PostMerge != nil || len(s.Access) != 0 {
			t.Errorf("%s read: %s %s %v %v", key, s.Approvals, s.Dispatcher, s.PostMerge, s.Access)
		}
	}
	// two at once: both named, once the hint; a space without a path: <space>
	s := Parse([]byte("id: abcde23456\nagents: {}\napprovals: {}\n"), "", "/x", e)
	if s.Err == nil || s.Err.Error() != "the old shape: agents: is agm.coordinator (roles are retired: a space has one coordinator) now; approvals: is anfsd.approvals now (next: wsm migrate <space>)" {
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
		return Parse([]byte("id: abcde23456\nagm: {coordinator: {harness: claude}}\nanfsd:\n"+block), "anfs", "/x", e)
	}
	for block, want := range map[string]string{
		"  dispatch: [{name: r, on: {type: x.y}, as: m, prompt: x}]\n": "anfsd.dispatch: is no key: each entry is an agm.routes entry (as: is wake:) (next: wsm migrate anfs)",
		"  notify: [approval.requested]\n":                             "anfsd.notify: is no key: a notification is an anfsd.routes entry, - {on: <type>, notify: person} (next: wsm migrate anfs)",
		"  colour: red\n":                                              "anfsd.colour: not a key of anfsd's (approvals, access, routes, post_merge, dispatcher)",
	} {
		s := p(block + "  routes: [{name: r, on: x.y, wake: coordinator, prompt: x}]\n")
		if s.Err == nil || s.Err.Error() != want || s.Routes[0].Status != StatusInvalid {
			t.Errorf("%s: %v, want %q", block, s.Err, want)
		}
	}
	if s := Parse([]byte("id: abcde23456\nanfsd: [rules]\n"), "x", "/x", e); s.Err == nil || !strings.Contains(s.Err.Error(), "anfsd: is a map") {
		t.Errorf("a list: %v", s.Err)
	}
	for _, y := range []string{"id: abcde23456\nanfsd:\n", "id: abcde23456\nanfsd: {}\n", "id: abcde23456\nanfsd: {routes: null, approvals: null}\n"} {
		if s := Parse([]byte(y), "x", "/x", e); s.Err != nil || len(s.Routes) != 0 || s.ApprovalsErr != nil {
			t.Errorf("%q: %v %v", y, s.Err, s.ApprovalsErr)
		}
	}
	// agm: not a map: no coordinator and no routes; anfsd's notify routes still load
	s := Parse([]byte("id: abcde23456\nagm: [x]\nanfsd: {routes: [{on: run.failed, notify: person}]}\n"), "x", "/x", e)
	if s.Err != nil || len(s.Routes) != 0 || s.Coordinator != nil || len(s.NotifyRules) != 1 {
		t.Errorf("%v %+v", s.Err, s.Routes)
	}
}

// agm.coordinator (anfs-98gdy Q8, anfs-5biq8): wake, window and arm are agm's, accepted and
// ignored; harness defaults to claude; harness: none is no coordinator (no error, its rules
// invalid); any other key is refused (agent:, run:, session: are retired); agm.agents is never read
func TestCoordinator(t *testing.T) {
	e := env(t)
	p := func(c string) *Space {
		return Parse([]byte("id: abcde23456\nagm:\n  coordinator: "+c+"\n  routes:\n    - {name: r, on: x.y, wake: coordinator, prompt: x}\n"), "x", "/x", e)
	}
	s := p("{wake: [report.created, approval.requested], window: 5s, arm: hooks}")
	c := s.Coordinator
	if s.Err != nil || c == nil || c.Err() != nil || c.Harness != "claude" || c.Concurrency != 1 || c.Queue != DefaultQueue || s.Routes[0].Status != StatusOK {
		t.Fatalf("%v %+v %+v", s.Err, c, s.Routes[0])
	}
	s = p("{harness: none, wake: [report.created], window: 5s, arm: task}")
	if s.Coordinator != nil || s.Err != nil {
		t.Errorf("none: %v %+v", s.Err, s.Coordinator)
	}
	if r := s.Routes[0]; r.Status != StatusInvalid || !strings.Contains(r.Reason, "the space has no coordinator (agm.coordinator)") {
		t.Errorf("a rule waking none: %s %s", r.Status, r.Reason)
	}
	// no agm.coordinator at all: the same
	s = Parse([]byte("id: abcde23456\nagm:\n  routes:\n    - {name: r, on: x.y, wake: coordinator, prompt: x}\n"), "x", "/x", e)
	if r := s.Routes[0]; s.Coordinator != nil || r.Status != StatusInvalid || !strings.Contains(r.Reason, "the space has no coordinator") {
		t.Errorf("absent: %s %s", r.Status, r.Reason)
	}
	for in, want := range map[string]string{
		"{harness: claude, colour: red}":   "unknown key colour",
		"{agent: anfs/coordinator}":        "unknown key agent",
		"{run: always}":                    "unknown key run",
		"{session: headless}":              "unknown key session",
		"{harness: gpt}":                   `harness "gpt" is not one of`,
		"{concurrency: 0}":                 "concurrency is at least 1",
		"{queue: -1}":                      "queue is 0 or more",
		"{budget_usd: 0}":                  "budget_usd is a positive number",
		`{tools: ["Write(/x)"]}`:           "takes no path",
		"[claude]":                         "agm.coordinator:",
		"{disallowed_tools: [\"Bash()\"]}": "disallowed_tools",
	} {
		s := p(in)
		if c := s.Coordinator; c == nil || c.Err() == nil || !strings.Contains(c.Err().Error(), want) || s.Routes[0].Status != StatusInvalid {
			t.Errorf("%s: %+v, want %q", in, c, want)
		}
	}
	// agm.agents is gone: refused, never read (its roles are no coordinator)
	s = Parse([]byte("id: abcde23456\nagm: {agents: {coordinator: {harness: claude}, m: {harness: claude}}, routes: [{name: r, on: x.y, wake: coordinator, prompt: x}]}\nanfsd:\n  routes:\n    - {on: run.failed, notify: person}\n"), "x", "/x", e)
	if s.Coordinator != nil || s.Routes[0].Status != StatusInvalid || !strings.Contains(s.Routes[0].Reason, "agm.agents: is gone") || !strings.Contains(s.Routes[0].Reason, "agm.coordinator") || len(s.NotifyRules) != 1 {
		t.Errorf("agm.agents: %+v %s %s", s.Coordinator, s.Routes[0].Status, s.Routes[0].Reason)
	}
}

// FromRow: a row's anfsd section and agm's projection as the file's blocks: absent or null ones are
// none; the row's agm section and other blocks are not anfsd's to read; the id is wsm's
func TestFromRow(t *testing.T) {
	str := func(s string) *string { return &s }
	r := Installed{Space: "x", Dir: str("/sp/x"), ID: str("abcde23456"), Sections: map[string]json.RawMessage{
		"anfsd": json.RawMessage(`null`), "agm": json.RawMessage(`{"coordinator":{"harness":"claude"}}`),
		"approvals": json.RawMessage(`{"merge":"auto"}`), "psm": json.RawMessage(`{"skills":[]}`)}}
	if s := FromRow(r, env(t), nil, ""); s.Coordinator != nil {
		t.Errorf("the row's agm section read: %+v", s.Coordinator)
	}
	s := FromRow(r, env(t), json.RawMessage(`{"coordinator":{"harness":"claude"}}`), "")
	if s.Err != nil || s.ID != "abcde23456" || s.Coordinator == nil || s.Approvals.String() != "merge=person,install=person,push=person" || s.File != "/sp/x/space.yml" {
		t.Errorf("%v %+v", s.Err, s)
	}
	r.ID = str("NOTANID")
	if s := FromRow(r, env(t), nil, ""); s.Err == nil || !strings.Contains(s.Err.Error(), "is not 10 of a-z0-9") {
		t.Errorf("%v", s.Err)
	}
}
