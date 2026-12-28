package harness

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
)

// claude (Claude Code, checked against 2.1.347's --help): headless with -p, the stream as JSON
// lines, a per-run settings file (permissions and the sandbox), --add-dir for every path beyond
// the cwd. The prompt goes after --: --add-dir takes several values.
//
// The tool set is the run's action level (anfs-f03d; anfs-3cvx decision 3): --tools names the
// built-in tools the run has at all (the rule's tools: by name; DefaultTools, read-only, when it
// declares none), so an undeclared tool does not exist for it; --allowedTools pre-approves the
// declared rules (Bash(git commit:*)); the file tools are approved per path in the settings
// (Read on the read paths, Edit and Write on the write paths); --disallowedTools takes
// disallowed_tools:. Permission mode manual with --permission-prompts none: nobody answers, so
// what a rule does not approve is denied, never asked. Not dontAsk (the same outcome): with
// CLAUDE_CODE_SUBPROCESS_ENV_SCRUB set, 2.1.3xx forces a requested permission mode back to
// default and warns ("Permission mode forced to default ... allowed_non_write_users hardening");
// declaring allowedTools does not stop that, asking for no other mode does.
//
// What it loads (02d): --setting-sources= (empty: no user, project or local settings file; only
// --settings and managed policy) and --strict-mcp-config with no --mcp-config (no MCP server at
// all, the user's in ~/.claude.json included). So no user or project hooks, env, plugins or MCP.
// The person's own CLAUDE.md and rules are excluded by claudeMdExcludes; the repos' CLAUDE.md and
// AGENTS.md still load. User skills and subagents still load when the tool set has Skill or
// Task. ANFS_ANFSD_CLAUDE_BARE=on adds --bare (no OAuth or keychain: ANTHROPIC_API_KEY or an
// apiKeyHelper only).
//
// The sandboxed shell (when Bash is declared): it writes only the job, its TMPDIR, anfsd.access's
// write paths and the run's spool (not the file tools: Edit/Write allows leave the spool out);
// reads none of Secrets (denyRead); writes none of ProtectedWrite (denyWrite, and Edit/Write
// deny rules: ~/.config/anfs; antigravity and pi cannot enforce it); has claude's key unset (credentials.envVars deny); and has no
// network (allowedDomains is empty). CLAUDE_CODE_SUBPROCESS_ENV_SCRUB=1 (anfsd's, kept) strips
// the credential from every subprocess, hooks included.
//
// Under -p a settings file that fails validation is silently ignored (its --help says so), so
// anfsd writes it from a struct and the tests check its shape; sandbox.failIfUnavailable makes a
// missing sandbox backend a failure instead of an unconfined shell, and allowUnsandboxedCommands
// false keeps a command from asking its way out of the sandbox.
func claude(s Spec) (Cmd, error) {
	settings := filepath.Join(s.RunDir, "claude.json")
	write, read := uniq(s.Write), uniq(append(append([]string{}, s.Read...), s.Write...))
	tools := s.Tools
	if tools == nil {
		tools = DefaultTools
	}
	var names, rules, allow, deny []string
	has := map[string]bool{}
	for _, t := range tools {
		name := t
		if i := strings.IndexByte(t, '('); i > 0 {
			name = t[:i]
		}
		if !has[name] {
			has[name] = true
			names = append(names, name)
		}
		if !FileTools[name] {
			rules = append(rules, t)
		}
	}
	if has["Read"] || has["Grep"] || has["Glob"] {
		for _, p := range read {
			allow = append(allow, "Read("+rulePath(p)+")")
		}
	}
	for _, p := range write {
		if has["Edit"] || has["NotebookEdit"] {
			allow = append(allow, "Edit("+rulePath(p)+")")
		}
		if has["Write"] {
			allow = append(allow, "Write("+rulePath(p)+")")
		}
	}
	allow = append(allow, rules...)
	for _, d := range Denied(s) {
		deny = append(deny, "Bash("+d+")", "Bash("+d+":*)")
	}
	protected := ProtectedWrite(s.Home)
	for _, p := range protected {
		for _, t := range []string{"Edit", "Write", "NotebookEdit"} {
			deny = append(deny, t+"("+rulePath(p)+")")
		}
	}
	perms := map[string]any{"allow": allow, "deny": deny}
	if allow == nil {
		perms["allow"] = []string{}
	}
	cfg := map[string]any{
		"permissions": perms,
		"sandbox": map[string]any{
			"enabled":                  true,
			"failIfUnavailable":        true,
			"allowUnsandboxedCommands": false,
			"filesystem": map[string]any{
				"allowWrite": uniq(append(append([]string{}, write...), s.Spool)),
				"denyRead":   uniq(s.Secrets),
				"denyWrite":  uniq(protected),
			},
			"credentials": map[string]any{
				"envVars": []map[string]string{
					{"name": "ANTHROPIC_API_KEY", "mode": "deny"},
					{"name": "CLAUDE_CODE_OAUTH_TOKEN", "mode": "deny"},
				},
			},
		},
	}
	if s.Home != "" {
		cfg["claudeMdExcludes"] = []string{s.Home + "/.claude/CLAUDE.md", s.Home + "/.claude/rules/**"}
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return Cmd{}, err
	}
	argv := []string{"claude", "-p", "--output-format", "stream-json", "--verbose",
		"--permission-mode", "manual", "--permission-prompts", "none",
		"--settings", settings, "--setting-sources=", "--strict-mcp-config",
		"--tools", strings.Join(names, ",")}
	// one argument a rule (a specifier may hold a comma or a space); the next option ends the list
	if len(rules) > 0 {
		argv = append(append(argv, "--allowedTools"), rules...)
	}
	if len(s.DisallowedTools) > 0 {
		argv = append(append(argv, "--disallowedTools"), s.DisallowedTools...)
	}
	if s.Bare {
		argv = append(argv, "--bare")
	}
	for _, p := range uniq(append(append([]string{}, s.Read...), s.Write...)) {
		if p != s.Cwd {
			argv = append(argv, "--add-dir", p)
		}
	}
	if s.Model != "" {
		argv = append(argv, "--model", s.Model)
	}
	if s.BudgetUSD > 0 {
		argv = append(argv, "--max-budget-usd", budget(s.BudgetUSD))
	}
	argv = append(argv, "--name", s.Name)
	argv = append(argv, s.Args...)
	argv = append(argv, "--", s.Prompt)
	return Cmd{Argv: argv, Env: []string{"CLAUDE_CODE_SUBPROCESS_ENV_SCRUB=1"},
		Files: map[string][]byte{"claude.json": append(b, '\n')}}, nil
}

// An absolute path in a permission rule is //path; everything under it is /**
func rulePath(p string) string { return "/" + strings.TrimSuffix(p, "/") + "/**" }

// The summary is the stream's result event's result
func claudeSummary(out []byte) string {
	res := ""
	for _, l := range bytes.Split(out, []byte("\n")) {
		l = bytes.TrimSpace(l)
		if !bytes.HasPrefix(l, []byte("{")) || !bytes.Contains(l, []byte(`"result"`)) {
			continue
		}
		var m struct {
			Type   string `json:"type"`
			Result string `json:"result"`
		}
		if json.Unmarshal(l, &m) == nil && m.Type == "result" {
			res = m.Result
		}
	}
	if res == "" {
		return lastText(out)
	}
	return res
}

// One stream event as text: the assistant's words, a tool call in a line, the result
func claudeRender(m map[string]any) string {
	t, _ := m["type"].(string)
	switch t {
	case "system":
		if st, _ := m["subtype"].(string); st == "init" {
			model, _ := m["model"].(string)
			return "[session " + fmt.Sprint(m["session_id"]) + ", " + model + "]"
		}
	case "assistant":
		msg, _ := m["message"].(map[string]any)
		var parts []string
		if c, ok := msg["content"].([]any); ok {
			for _, e := range c {
				em, _ := e.(map[string]any)
				switch em["type"] {
				case "text":
					s, _ := em["text"].(string)
					parts = append(parts, s)
				case "tool_use":
					in, _ := json.Marshal(em["input"])
					parts = append(parts, fmt.Sprintf("> %v %s", em["name"], Cut(string(in), 200)))
				}
			}
		}
		return strings.Join(parts, "\n")
	case "result":
		r, _ := m["result"].(string)
		return fmt.Sprintf("[result: %v, %v turns, $%v]\n%s", m["subtype"], m["num_turns"], m["total_cost_usd"], r)
	}
	return ""
}
