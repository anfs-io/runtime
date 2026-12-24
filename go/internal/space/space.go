// Package space reads what a space's space.yml says about its agents: anfsd's block, anfsd:
// (anfs-98gdy: a block per package), with access (what a dispatched agent may reach beyond its
// job), rules (which event wakes which role; a rule with notify: and no wake: is a notification,
// NotifyRules: notify.go), approvals, post_merge and dispatcher; and agm's roles, agm.agents (each
// the address <space path>/<role>). Nothing else of the file is read, and the shape before the
// blocks (anfsd's and agm's keys at the top, dispatch:, notify:) is refused, naming wsm migrate.
// One parser, used by anfsd's dispatcher (Discover: the blocks from wsm ls --json's sections) and
// by `anfsd rules [space.yml...]` (the kernel's `agm rules` reads its --json), so what is refused is
// refused the same way everywhere.
//
// A rule that fails validation is invalid, with the reason, and is not loaded; the space's other
// rules load. A rule with `enabled: false` is valid and not loaded (status disabled): anfsd shows
// it, `anfsd match` says what it would do, and nothing runs.
package space

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/harness"
	"go.yaml.in/yaml/v3"
)

// Harnesses are the agent CLIs a role may run, and the program each is.
var Harnesses = map[string]string{
	"claude":      "claude",
	"opencode":    "opencode",
	"pi":          "pi",
	"antigravity": "agy",
}

// RunTypes are anfsd's own events; a rule on them is refused (a run would start runs).
var RunTypes = []string{"run.submitted", "run.working", "run.auth-required", "run.completed", "run.failed", "run.canceled", "run.rejected"}

// Statuses of a rule.
const (
	StatusOK         = "ok"
	StatusInvalid    = "invalid"
	StatusDisabled   = "disabled"
	StatusUnenforced = "unenforced" // pi: no permission system
	StatusPartial    = "partial"    // opencode, antigravity: no read/write split
	StatusOff        = "off"        // valid, but the space's anfsd.dispatcher is none (02d)
	// StatusUnavailable: the rule is valid, but this machine lacks what it needs (its harness, or anfs
	// work for a job:): not loaded, and not the rule's fault (anfs-f03d). Reason says what to install.
	StatusUnavailable = "unavailable"
)

// Dispatchers a space's anfsd.dispatcher may name (02d): anfsd (the default) or none, which leaves
// the space's rules unloaded for another tool to act on.
const (
	DispatcherAnfsd = "anfsd"
	DispatcherNone  = "none"
)

// Defaults and limits of a rule.
const (
	DefaultTimeout = time.Hour
	MaxTimeout     = 12 * time.Hour
	DefaultStale   = 24 * time.Hour
	DefaultRate    = 20 // starts per hour
	MaxRetries     = 2
	DefaultQueue   = 10
	DefaultHold    = 20 // runs of a rule held at once (02d)
	MaxHold        = 200
)

// Overflow is what a full queue or a spent rate does to a run (02d): delay holds it (submitted,
// held), reject rejects it.
const (
	OverflowDelay  = "delay"
	OverflowReject = "reject"
)

// Access is one path a space's dispatched agents may reach: absolute, cleaned, mode read or write.
type Access struct {
	Path string `json:"path"`
	Mode string `json:"mode"`
}

// Role is one of agm.agents (agm's block: the roles the space runs).
type Role struct {
	Name        string  `json:"name"`
	Harness     string  `json:"harness"`
	Model       string  `json:"model,omitempty"`
	Concurrency int     `json:"concurrency"`
	Queue       int     `json:"queue"`
	BudgetUSD   float64 `json:"budget_usd,omitempty"`
	// Tools and DisallowedTools are tools: and disallowed_tools: (anfs-f03d): nil when not given
	Tools           []string `json:"tools,omitempty"`
	DisallowedTools []string `json:"disallowed_tools,omitempty"`
	// Agent, Run and Session are agm's (anfs-1msga): the agent definition the role is (an agents/
	// catalog entry, <org>/<name>), whether it is woken per event (event, the default: anfsd.rules'
	// wake:) or runs always (a long-running agent, agm up; anfsd supervises it, internal/resident),
	// and how it runs (interactive, in a session host's terminal, or headless). Run and Session are
	// empty when the entry does not say: its definition's then (agm resolves it)
	Agent   string `json:"agent,omitempty"`
	Run     string `json:"run,omitempty"`
	Session string `json:"session,omitempty"`
	err     error
}

// Err is why the role is invalid (nil: valid).
func (r *Role) Err() error { return r.err }

// What a role's run: and session: may be (anfs-1msga).
const (
	RunEvent           = "event"
	RunAlways          = "always"
	SessionInteractive = "interactive"
	SessionHeadless    = "headless"
)

// On is what an event must be for a rule to act on it.
type On struct {
	Type    string            `json:"type"`
	Subject string            `json:"subject,omitempty"`
	Data    map[string]string `json:"data,omitempty"`
	Space   string            `json:"space,omitempty"` // a space spec; empty: the rule's own space
}

// Job is the agm work job a run gets; nil is job: none (the space's directory, read-only).
type Job struct {
	Name  string   `json:"name"`
	Repos []string `json:"repos"`
}

// Rate is so many starts per window.
type Rate struct {
	N      int
	Window time.Duration
}

func (r Rate) String() string {
	switch r.Window {
	case time.Second:
		return fmt.Sprintf("%d/s", r.N)
	case time.Minute:
		return fmt.Sprintf("%d/m", r.N)
	case 24 * time.Hour:
		return fmt.Sprintf("%d/d", r.N)
	}
	return fmt.Sprintf("%d/h", r.N)
}

// Rule is one of anfsd.rules that wakes a role. As is the role it wakes (its wake:).
type Rule struct {
	Name       string
	Enabled    bool
	On         On
	As         string
	Harness    string // the role's, or the rule's override
	Model      string
	BudgetUSD  float64
	Job        *Job
	Prompt     string // the template: prompt:, or prompt_file:'s text
	PromptFile string // absolute, when the prompt is a file
	Args       []string
	Timeout    time.Duration
	Rate       Rate
	Stale      time.Duration
	Retries    int
	Overflow   string // delay (default) or reject
	Hold       int    // most runs of this rule held at once
	// Tools is what a run may use (anfs-f03d; anfs-3cvx decision 3: a run's action level is its
	// tool set, never its prompt): the rule's tools:, else its role's, else harness.DefaultTools
	// (read-only). ToolsFrom says which: rule, role or default. DisallowedTools likewise, never
	// defaulted (anfsd's own harness.Denied are always denied besides).
	Tools           []string
	ToolsFrom       string
	DisallowedTools []string
	// Land is the steps that follow a run that ends with commits (04: merge, install, push), and
	// Verify the check anfsd runs in the job first (an argv, templates allowed); both empty: none
	Land   []string
	Verify []string

	Space    *Space
	Role     *Role
	Status   string
	Reason   string   // why it is invalid, or unavailable
	Warnings []string // said at load, not fatal
	// missing is what this machine lacks for the rule (a program not on anfsd's PATH): the rule is
	// unavailable, not invalid
	missing []string
}

// Key is the rule's identity across spaces: <space id>/<name>.
func (r *Rule) Key() string { return r.Space.ID + "/" + r.Name }

// Loaded says whether the dispatcher acts on it.
func (r *Rule) Loaded() bool {
	return r.Status == StatusOK || r.Status == StatusUnenforced || r.Status == StatusPartial
}

// Address is who a run of the rule is: <space path>/<role>.
func (r *Rule) Address() string { return r.Space.Path + "/" + r.As }

// Space is one space.yml's agents: its anfsd: block and agm.agents.
type Space struct {
	ID     string
	Path   string // wsm's path (anfs, lgat/tech/web)
	Dir    string // the space's directory (installed)
	File   string
	Access []Access
	Roles  map[string]*Role
	Rules  []*Rule
	Err    error // the file could not be read or parsed: no rule loads
	// Dispatcher is anfsd.dispatcher, who acts on the space's rules: anfsd, or none (its rules are
	// shown, off)
	Dispatcher string
	// Approvals is what anfsd.approvals says (04), every step set; ApprovalsErr why it is invalid, and
	// then Approvals is all person. Discover merges it down the spaces above it, tightened only
	// (policies.go: a step the space leaves out is its parent's). A tightening is in force at once,
	// a loosening not until the person accepts it (internal/land).
	Approvals    Approvals
	ApprovalsErr error
	// NotifyRules are anfsd.rules' notify: person entries, enabled and valid (notify.go): none by
	// default (anfs-hgiui decision 8)
	NotifyRules []*NotifyRule
	// PostMerge is anfsd.post_merge (dev-speed post-merge), a source's suite run on its main after main
	// moves: source -> argv; nil when absent or invalid (PostMergeErr says why)
	PostMerge    map[string][]string
	PostMergeErr error
	// Warnings are the space's own (not a rule's), said and not fatal
	Warnings []string
}

// Env is what validation needs of this machine: HOME, the environment, and which programs exist.
type Env struct {
	Home     string
	Getenv   func(string) string
	LookPath func(string) (string, error)
}

func (e Env) getenv(k string) string {
	if e.Getenv == nil {
		return os.Getenv(k)
	}
	return e.Getenv(k)
}

func (e Env) lookPath(p string) error {
	if e.LookPath == nil {
		return errors.New("no PATH lookup")
	}
	_, err := e.LookPath(p)
	return err
}

var (
	idRE       = regexp.MustCompile(`^[a-z0-9]{10}$`)
	ruleNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)
	roleNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)
	agentRE    = regexp.MustCompile(`^([a-z0-9][a-z0-9._-]*/)?[a-z0-9][a-z0-9._-]*$`)
	rateRE     = regexp.MustCompile(`^([0-9]+)/(s|m|h|d)$`)
	repoRE     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
	// a source's id, <org>/<label> (anfs/kernel): two names, as anfs's gitsrc_id_ok
	sourceIDRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]*/[A-Za-z0-9_][A-Za-z0-9._-]*$`)
	// a job's repo: a source by its id (anfs/kernel) or its label (kernel), or a space's repo (docs)
	jobRepoRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]*(/[A-Za-z0-9_][A-Za-z0-9._-]*)?$`)
)

// IsSourceID: s is a source's id, <org>/<label> (anfs/kernel)
func IsSourceID(s string) bool { return sourceIDRE.MatchString(s) }

// SourceID: the id (<org>/<label>) of the source whose checkout is dir, when dir is
// <sources>/<org>/<label> (ANFS_SOURCES_HOME's layout); "" for any other directory
func SourceID(sources, dir string) string {
	if sources == "" || dir == "" {
		return ""
	}
	rel, err := filepath.Rel(filepath.Clean(sources), filepath.Clean(dir))
	if err != nil || !IsSourceID(filepath.ToSlash(rel)) {
		return ""
	}
	return filepath.ToSlash(rel)
}

// skipFlags are harness options that turn permissions off, or override what anfsd hands the
// harness for anfsd.access: refused in a rule's args:.
var skipFlags = []string{
	"--dangerously-skip-permissions", "--allow-dangerously-skip-permissions", "--auto", "--yolo",
	"bypassPermissions", "--permission-mode", "--permission-prompts", "--settings", "--setting-sources",
	"--add-dir", "--sandbox", "--no-sandbox", "--dir", "--tools", "--no-tools", "--allowedTools",
	"--allowed-tools", "--disallowedTools", "--disallowed-tools",
	// what a dispatched harness loads (02d): no more MCP servers or plugins than anfsd gives
	"--mcp-config", "--strict-mcp-config", "--plugin-dir", "--plugin-dir-no-mcp", "--bare", "--safe-mode",
	"--extension", "--approve",
}

// Load reads one space.yml (anfsd rules <file>: the files named). path is the space's wsm path and
// dir its directory (both for display and for relative paths); a file with no id: or an
// unreadable one is a Space with Err set. The installed spaces are Discover's, from wsm's sections.
func Load(file, spacePath, dir string, env Env) *Space {
	s := &Space{Path: spacePath, Dir: dir, File: file, Roles: map[string]*Role{}, Approvals: DefaultApprovals()}
	b, err := os.ReadFile(file)
	if err != nil {
		s.Err = err
		return s
	}
	return parse(s, b, env)
}

// Parse is Load from bytes (tests).
func Parse(b []byte, spacePath, dir string, env Env) *Space {
	return parse(&Space{Path: spacePath, Dir: dir, Roles: map[string]*Role{}, Approvals: DefaultApprovals()}, b, env)
}

// The blocks anfsd reads (anfs-98gdy: a block is its package's, by the package's name): its own,
// and agm's for the roles.
const (
	BlockAnfsd = "anfsd"
	BlockAgm   = "agm"
)

// AnfsdKeys are the keys of anfsd's block, in the order they are written.
var AnfsdKeys = []string{"approvals", "access", "rules", "post_merge", "dispatcher"}

// oldKeys: the top-level keys of the shape before the blocks that anfsd read, and where each is now
// (in the order wsm migrate writes them). dispatch: and notify: are not keys any more: their
// entries are anfsd.rules'.
var oldKeys = [][2]string{
	{"agents", "agm.agents"},
	{"approvals", "anfsd.approvals"},
	{"access", "anfsd.access"},
	{"rules", "anfsd.rules"},
	{"post_merge", "anfsd.post_merge"},
	{"dispatcher", "anfsd.dispatcher"},
	{"dispatch", "anfsd.rules (each entry a rule, as: is wake:)"},
	{"notify", "anfsd.rules (a notification is a rule: - {on: <type>, notify: person})"},
}

// gone: dispatch: and notify: inside anfsd:, never keys of the block
var gone = map[string]string{
	"dispatch": "dispatch: is no key: each entry is an anfsd.rules entry (as: is wake:)",
	"notify":   "notify: is no key: a notification is an anfsd.rules entry, - {on: <type>, notify: person}",
}

func parse(s *Space, b []byte, env Env) *Space {
	// every document's keys (a space.yml may have its id before a `---`; wsm reads the
	// stream the same way with yq)
	m := map[string]*yaml.Node{}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	for {
		var d yaml.Node
		err := dec.Decode(&d)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			s.Err = fmt.Errorf("not YAML: %v", err)
			return s
		}
		if len(d.Content) == 0 || d.Content[0].Kind != yaml.MappingNode {
			continue
		}
		c := d.Content[0].Content
		for i := 0; i+1 < len(c); i += 2 {
			m[c[i].Value] = c[i+1]
		}
	}
	if n := m["id"]; n != nil {
		s.ID = n.Value
	}
	var errs []string
	if !idRE.MatchString(s.ID) {
		errs = append(errs, "no id: (wsm id --new)")
		if s.ID != "" {
			errs = append(errs[:0], fmt.Sprintf("id %q is not 10 of a-z0-9", s.ID))
		}
	}
	// the shape before the blocks: refused, never read (only wsm migrate knows it)
	var old []string
	for _, k := range oldKeys {
		if m[k[0]] != nil {
			old = append(old, fmt.Sprintf("%s: is %s now", k[0], k[1]))
		}
	}
	if len(old) > 0 {
		errs = append(errs, fmt.Sprintf("the old shape: %s (next: wsm migrate %s)", strings.Join(old, "; "), s.migrateSpec()))
	}
	// anfsd: its keys; anything else in it is refused
	a := map[string]*yaml.Node{}
	switch n := m[BlockAnfsd]; {
	case isNull(n):
	case n.Kind != yaml.MappingNode:
		errs = append(errs, "anfsd: is a map ("+strings.Join(AnfsdKeys, ", ")+")")
	default:
		for i := 0; i+1 < len(n.Content); i += 2 {
			k := n.Content[i].Value
			switch {
			case gone[k] != "":
				errs = append(errs, fmt.Sprintf("anfsd.%s (next: wsm migrate %s)", gone[k], s.migrateSpec()))
			case !isAnfsdKey(k):
				errs = append(errs, fmt.Sprintf("anfsd.%s: not a key of anfsd's (%s)", k, strings.Join(AnfsdKeys, ", ")))
			default:
				a[k] = n.Content[i+1]
			}
		}
	}
	if len(errs) > 0 {
		s.Err = errors.New(strings.Join(errs, "; "))
	}
	// agm: its agents (the rest is agm's)
	var agents *yaml.Node
	var agmErr error
	switch n := m[BlockAgm]; {
	case isNull(n):
	case n.Kind != yaml.MappingNode:
		agmErr = errors.New("agm: is a map (agents, hooks, mcp)")
	default:
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value == "agents" {
				agents = n.Content[i+1]
			}
		}
	}
	s.Dispatcher = DispatcherAnfsd
	var dispErr error
	if n := a["dispatcher"]; !isNull(n) {
		switch {
		case n.Kind == yaml.ScalarNode && (n.Value == DispatcherAnfsd || n.Value == DispatcherNone):
			s.Dispatcher = n.Value
		default:
			dispErr = fmt.Errorf("anfsd.dispatcher: %q is anfsd or none", n.Value)
		}
	}
	s.Approvals, s.ApprovalsErr = parseApprovals(nullNil(a["approvals"]))
	s.PostMerge, s.PostMergeErr = parsePostMerge(nullNil(a["post_merge"]), env)
	accessErr := s.parseAccess(nullNil(a["access"]), env)
	if accessErr == nil {
		accessErr = dispErr
	}
	rolesErr := agmErr
	if rolesErr == nil {
		rolesErr = s.parseRoles(nullNil(agents), env)
	}
	// anfsd.rules (anfs-hgiui decision 12): on:, then wake: <role> or notify:
	s.parseRules(nullNil(a["rules"]), env, accessErr, rolesErr)
	return s
}

// migrateSpec is the space as wsm migrate takes it: its wsm path, else <space>
func (s *Space) migrateSpec() string {
	if s.Path == "" {
		return "<space>"
	}
	return s.Path
}

func isAnfsdKey(k string) bool {
	for _, x := range AnfsdKeys {
		if x == k {
			return true
		}
	}
	return false
}

// isNull: absent, or a YAML (JSON) null: a key with no value is no key
func isNull(n *yaml.Node) bool {
	return n == nil || (n.Kind == yaml.ScalarNode && n.Tag == "!!null")
}

func nullNil(n *yaml.Node) *yaml.Node {
	if isNull(n) {
		return nil
	}
	return n
}

// expand: ~ and $VAR / ${VAR} from the environment (an unset one is an error), a relative path
// from the space's directory, then cleaned
func (s *Space) expand(p string, env Env) (string, error) {
	if p == "" {
		return "", errors.New("an empty path")
	}
	if p == "~" || strings.HasPrefix(p, "~/") {
		p = env.Home + p[1:]
	}
	var unset string
	p = os.Expand(p, func(k string) string {
		v := env.getenv(k)
		if k == "HOME" && v == "" {
			v = env.Home
		}
		if v == "" && unset == "" {
			unset = k
		}
		return v
	})
	if unset != "" {
		return "", fmt.Errorf("$%s is not set", unset)
	}
	if !filepath.IsAbs(p) {
		p = filepath.Join(s.Dir, p)
	}
	return filepath.Clean(p), nil
}

func (s *Space) parseAccess(n *yaml.Node, env Env) error {
	if n == nil {
		return nil
	}
	if n.Kind != yaml.SequenceNode {
		return errors.New("anfsd.access: is a list of {path, mode}")
	}
	home := filepath.Clean(env.Home)
	for i, e := range n.Content {
		var a struct {
			Path string `yaml:"path"`
			Mode string `yaml:"mode"`
		}
		if err := strictDecode(e, &a); err != nil {
			return fmt.Errorf("anfsd.access[%d]: %v", i, err)
		}
		p, err := s.expand(a.Path, env)
		if err != nil {
			return fmt.Errorf("anfsd.access[%d] %s: %v", i, a.Path, err)
		}
		if p == "/" || p == home {
			return fmt.Errorf("anfsd.access[%d] %s: not / or $HOME itself", i, a.Path)
		}
		if a.Mode != "read" && a.Mode != "write" {
			return fmt.Errorf("anfsd.access[%d] %s: mode is read or write", i, a.Path)
		}
		s.Access = append(s.Access, Access{Path: p, Mode: a.Mode})
	}
	return nil
}

// CoordinatorRole is the role agm's interactive coordinator is (agm.agents.coordinator, anfs-98gdy
// Q8): its wake, window and arm are agm's settings for that coordinator, not a role's, accepted and
// ignored here; harness: none is no coordinator (no role, not loaded, no error).
const CoordinatorRole = "coordinator"

// coordinatorKeys are agm's keys of the coordinator role, ignored by anfsd
var coordinatorKeys = map[string]bool{"wake": true, "window": true, "arm": true}

// HarnessNone is harness: none, the coordinator role's only: no coordinator
const HarnessNone = "none"

// coordinator: the coordinator role's node without agm's keys, and whether it is harness: none
func coordinator(n *yaml.Node) (*yaml.Node, bool) {
	if n.Kind != yaml.MappingNode {
		return n, false
	}
	c := *n
	c.Content = nil
	none := false
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i], n.Content[i+1]
		if coordinatorKeys[k.Value] {
			continue
		}
		if k.Value == "harness" && v.Kind == yaml.ScalarNode && v.Value == HarnessNone {
			none = true
		}
		c.Content = append(c.Content, k, v)
	}
	return &c, none
}

func (s *Space) parseRoles(n *yaml.Node, env Env) error {
	if n == nil {
		return nil
	}
	if n.Kind != yaml.MappingNode {
		return errors.New("agm.agents: is a map of roles")
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		name, node := n.Content[i].Value, n.Content[i+1]
		if name == CoordinatorRole {
			var none bool
			if node, none = coordinator(node); none {
				continue
			}
		}
		var raw struct {
			Harness     string    `yaml:"harness"`
			Model       string    `yaml:"model"`
			Concurrency *int      `yaml:"concurrency"`
			Queue       *int      `yaml:"queue"`
			BudgetUSD   *float64  `yaml:"budget_usd"`
			Tools       *[]string `yaml:"tools"`
			Disallowed  *[]string `yaml:"disallowed_tools"`
			Agent       string    `yaml:"agent"`
			Run         string    `yaml:"run"`
			Session     string    `yaml:"session"`
		}
		r := &Role{Name: name, Concurrency: 1, Queue: DefaultQueue}
		s.Roles[name] = r
		if !roleNameRE.MatchString(name) {
			r.err = fmt.Errorf("role %q: a-z, 0-9, ., _ and -", name)
			continue
		}
		if err := strictDecode(node, &raw); err != nil {
			r.err = fmt.Errorf("agm.agents.%s: %v", name, err)
			continue
		}
		r.Harness, r.Model = raw.Harness, raw.Model
		r.Agent, r.Run, r.Session = raw.Agent, raw.Run, raw.Session
		if raw.Concurrency != nil {
			r.Concurrency = *raw.Concurrency
		}
		if raw.Queue != nil {
			r.Queue = *raw.Queue
		}
		if raw.BudgetUSD != nil {
			r.BudgetUSD = *raw.BudgetUSD
		}
		var terr error
		if r.Tools, terr = toolList(raw.Tools, "tools"); terr == nil {
			r.DisallowedTools, terr = toolList(raw.Disallowed, "disallowed_tools")
		}
		switch {
		case terr != nil:
			r.err = fmt.Errorf("agm.agents.%s: %v", name, terr)
		case r.Agent != "" && !agentRE.MatchString(r.Agent):
			r.err = fmt.Errorf("agm.agents.%s: agent %q is an agent definition, <org>/<name> or <name> (agm ls)", name, r.Agent)
		case r.Run != "" && r.Run != RunEvent && r.Run != RunAlways:
			r.err = fmt.Errorf("agm.agents.%s: run %q is event or always", name, r.Run)
		case r.Session != "" && r.Session != SessionInteractive && r.Session != SessionHeadless:
			r.err = fmt.Errorf("agm.agents.%s: session %q is interactive or headless", name, r.Session)
		case r.Harness == "" && r.Agent == "":
			// an agent definition names its harness (agm resolves it); without one the role must
			r.err = fmt.Errorf("agm.agents.%s: harness: is required (%s), or agent: a definition that names it", name, harnessList())
		case r.Harness != "" && r.Run != RunAlways && Harnesses[r.Harness] == "":
			// a long-running agent's harness is agm's (its harness packages), not a rule's
			r.err = fmt.Errorf("agm.agents.%s: harness %q is not one of %s", name, r.Harness, harnessList())
		case r.Concurrency < 1:
			r.err = fmt.Errorf("agm.agents.%s: concurrency is at least 1", name)
		case r.Queue < 0:
			r.err = fmt.Errorf("agm.agents.%s: queue is 0 or more", name)
		case raw.BudgetUSD != nil && r.BudgetUSD <= 0:
			r.err = fmt.Errorf("agm.agents.%s: budget_usd is a positive number", name)
		}
	}
	return nil
}

// toolList checks tools: or disallowed_tools: (key): Claude Code's permission rules, Read,
// Bash(git commit:*); nil when not given. The file tools take no path (anfsd.access and the job give
// theirs), nothing skips permissions.
func toolList(v *[]string, key string) ([]string, error) {
	if v == nil {
		return nil, nil
	}
	out := []string{}
	for _, t := range *v {
		t = strings.TrimSpace(t)
		m := toolRE.FindStringSubmatch(t)
		switch {
		case m == nil:
			return nil, fmt.Errorf("%s: %q is not a tool rule (Read, Edit, Bash(git commit:*))", key, t)
		case m[2] != "" && harness.FileTools[m[1]]:
			return nil, fmt.Errorf("%s: %s takes no path: anfsd.access and the job give the paths a run reads and writes", key, t)
		case strings.Contains(t, "dangerously") || strings.Contains(t, "bypassPermissions"):
			return nil, fmt.Errorf("%s: %s is refused: anfsd never skips permissions", key, t)
		}
		out = append(out, t)
	}
	return out, nil
}

// toolRE is a permission rule: a tool's name, and its specifier in parentheses
var toolRE = regexp.MustCompile(`^([A-Za-z][A-Za-z0-9_]*)(\((.+)\))?$`)

func harnessList() string {
	h := make([]string, 0, len(Harnesses))
	for k := range Harnesses {
		h = append(h, k)
	}
	sort.Strings(h)
	return strings.Join(h, ", ")
}

type rawRule struct {
	Name       string    `yaml:"name"`
	Enabled    *bool     `yaml:"enabled"`
	On         yaml.Node `yaml:"on"`
	Wake       string    `yaml:"wake"`
	Notify     yaml.Node `yaml:"notify"`
	Harness    string    `yaml:"harness"`
	Job        yaml.Node `yaml:"job"`
	Prompt     *string   `yaml:"prompt"`
	PromptFile *string   `yaml:"prompt_file"`
	Args       []string  `yaml:"args"`
	Timeout    string    `yaml:"timeout"`
	Rate       string    `yaml:"rate"`
	Stale      string    `yaml:"stale"`
	Retries    *int      `yaml:"retries"`
	Overflow   string    `yaml:"overflow"`
	Hold       *int      `yaml:"hold"`
	Land       []string  `yaml:"land"`
	Verify     []string  `yaml:"verify"`
	Tools      *[]string `yaml:"tools"`
	Disallowed *[]string `yaml:"disallowed_tools"`
}

// notifyRule: an anfsd.rules entry with notify: and no wake: (a notification: notify.go)
func notifyRule(n *yaml.Node) bool {
	if n.Kind != yaml.MappingNode {
		return false
	}
	has := map[string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		has[n.Content[i].Value] = true
	}
	return has["notify"] && !has["wake"]
}

// parseRules reads anfsd.rules into s.Rules (a wake: rule) and s.NotifyRules (notify.go)
func (s *Space) parseRules(n *yaml.Node, env Env, accessErr, rolesErr error) {
	if n == nil {
		return
	}
	if n.Kind != yaml.SequenceNode {
		s.Rules = append(s.Rules, &Rule{Name: "rules", Space: s, Status: StatusInvalid, Reason: "anfsd.rules: is a list of rules"})
		return
	}
	seen := map[string]bool{}
	for i, e := range n.Content {
		if notifyRule(e) {
			s.parseNotifyRule(e, i)
			continue
		}
		r := &Rule{Space: s, Enabled: true}
		s.Rules = append(s.Rules, r)
		err := s.parseRule(r, e, env)
		if err == nil && r.Name != "" && seen[r.Name] {
			err = fmt.Errorf("rule %s is named twice in this space", r.Name)
		}
		if r.Name == "" {
			r.Name = fmt.Sprintf("rules[%d]", i)
		}
		seen[r.Name] = true
		// the space's errors before the rule's own (a role it names is none when agm.agents is not
		// a map)
		switch {
		case s.Err != nil:
			err = s.Err
		case accessErr != nil:
			err = accessErr
		case rolesErr != nil:
			err = rolesErr
		}
		if err != nil {
			r.Status, r.Reason = StatusInvalid, err.Error()
			continue
		}
		switch {
		case s.Dispatcher == DispatcherNone:
			r.Status, r.Reason = StatusOff, "anfsd.dispatcher: none"
		case !r.Enabled:
			r.Status = StatusDisabled
			for _, m := range r.missing {
				r.Warnings = append(r.Warnings, "when enabled, unavailable here: "+m)
			}
		case len(r.missing) > 0:
			r.Status, r.Reason = StatusUnavailable, strings.Join(r.missing, "; ")
		case !harness.LimitsTools(r.Harness):
			// a run's tool set is its action level (anfs-f03d): a harness that cannot be held to
			// one does not run, rather than run with every tool
			r.Status, r.Reason = StatusUnavailable, fmt.Sprintf("tools: %s cannot be held to a tool set (only claude can: --tools, --allowedTools); anfsd runs no agent without a tool limit", r.Harness)
		case r.Harness == "pi":
			r.Status = StatusUnenforced
		case r.Harness == "antigravity" || r.Harness == "opencode":
			r.Status = StatusPartial
		default:
			r.Status = StatusOK
		}
	}
}

func (s *Space) parseRule(r *Rule, n *yaml.Node, env Env) error {
	var raw rawRule
	if err := strictDecode(n, &raw); err != nil {
		return err
	}
	r.Name = raw.Name
	if raw.Name == "" {
		return errors.New("name: is required")
	}
	if !ruleNameRE.MatchString(raw.Name) {
		return fmt.Errorf("name %q: a-z, 0-9 and -", raw.Name)
	}
	if raw.Enabled != nil {
		r.Enabled = *raw.Enabled
	}
	on, oerr := parseOn(&raw.On, true)
	if oerr != nil {
		return oerr
	}
	r.On = on
	// wake:, harness:
	if raw.Notify.Kind != 0 {
		return errors.New("notify: and wake: are two rules (one wakes a role, one notifies)")
	}
	field, want := "wake", raw.Wake
	if want == "" {
		return fmt.Errorf("%s: is required (a role of agm.agents)", field)
	}
	role := s.Roles[want]
	if role == nil {
		return fmt.Errorf("%s: %s is not a role of agm.agents", field, want)
	}
	if role.err != nil {
		return role.err
	}
	if role.Run == RunAlways {
		return fmt.Errorf("%s: %s runs always (agm up): its agent's wake: types reach it, not a rule (a role of its own for a rule)", field, want)
	}
	r.As, r.Role = want, role
	r.Harness, r.Model, r.BudgetUSD = role.Harness, role.Model, role.BudgetUSD
	if raw.Harness != "" {
		if Harnesses[raw.Harness] == "" {
			return fmt.Errorf("harness %q is not one of %s", raw.Harness, harnessList())
		}
		r.Harness = raw.Harness
	}
	if r.Harness == "" {
		return fmt.Errorf("%s: %s has no harness: (its agent: definition's is agm's): give the role or the rule one (%s)", field, want, harnessList())
	}
	if err := env.lookPath(Harnesses[r.Harness]); err != nil {
		r.missing = append(r.missing, fmt.Sprintf("harness %s: %s is not on anfsd's PATH", r.Harness, Harnesses[r.Harness]))
	}
	if r.BudgetUSD > 0 && r.Harness != "claude" {
		r.Warnings = append(r.Warnings, fmt.Sprintf("budget_usd is claude's only (--max-budget-usd); %s has none", r.Harness))
	}
	for _, a := range raw.Args {
		for _, f := range skipFlags {
			if a == f || strings.HasPrefix(a, f+"=") || strings.Contains(a, "dangerously") || a == "bypassPermissions" {
				return fmt.Errorf("args: %s is refused: anfsd never skips permissions, and hands the harness its access itself", a)
			}
		}
	}
	r.Args = raw.Args
	// tools:, disallowed_tools: (the rule's replace the role's, whole)
	tools, terr := toolList(raw.Tools, "tools")
	if terr != nil {
		return terr
	}
	disallowed, terr := toolList(raw.Disallowed, "disallowed_tools")
	if terr != nil {
		return terr
	}
	switch {
	case raw.Tools != nil:
		r.Tools, r.ToolsFrom = tools, "rule"
	case role.Tools != nil:
		r.Tools, r.ToolsFrom = role.Tools, "role"
	default:
		r.Tools, r.ToolsFrom = append([]string{}, harness.DefaultTools...), "default"
	}
	r.DisallowedTools = role.DisallowedTools
	if raw.Disallowed != nil {
		r.DisallowedTools = disallowed
	}
	// job:
	switch raw.Job.Kind {
	case 0:
	case yaml.ScalarNode:
		if raw.Job.Value != "none" {
			return fmt.Errorf("job: is {name, repos} or none, not %q", raw.Job.Value)
		}
	default:
		var j Job
		if err := strictDecode(&raw.Job, &j); err != nil {
			return fmt.Errorf("job: %v", err)
		}
		if j.Name == "" || len(j.Repos) == 0 {
			return errors.New("job: needs a name and repos (job: {name: \"fix-{{subject}}\", repos: [kernel]})")
		}
		for _, repo := range j.Repos {
			if !jobRepoRE.MatchString(repo) {
				return fmt.Errorf("job.repos: %q is not a repo's name (kernel, anfs/kernel, docs)", repo)
			}
		}
		if err := checkTemplate(j.Name, "job.name", false); err != nil {
			return err
		}
		if err := env.lookPath("agm"); err != nil {
			r.missing = append(r.missing, "job: needs agm work (agm, from the package anfs/agm), not on anfsd's PATH: ppm install anfs/agm, or job: none")
		}
		r.Job = &j
	}
	// prompt:
	switch {
	case raw.Prompt != nil && raw.PromptFile != nil:
		return errors.New("prompt: and prompt_file: both given: exactly one")
	case raw.Prompt != nil:
		r.Prompt = *raw.Prompt
	case raw.PromptFile != nil:
		p, err := s.expand(*raw.PromptFile, env)
		if err != nil {
			return fmt.Errorf("prompt_file: %v", err)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return fmt.Errorf("prompt_file %s: %v", *raw.PromptFile, unwrapPath(err))
		}
		r.PromptFile, r.Prompt = p, string(b)
	default:
		return errors.New("prompt: or prompt_file: is required")
	}
	if strings.TrimSpace(r.Prompt) == "" {
		return errors.New("the prompt is empty")
	}
	if err := checkTemplate(r.Prompt, "the prompt", true); err != nil {
		return err
	}
	// timeout, rate, stale, retries
	var err error
	if r.Timeout, err = durationOr(raw.Timeout, DefaultTimeout); err != nil {
		return fmt.Errorf("timeout: %v", err)
	}
	if r.Timeout <= 0 || r.Timeout > MaxTimeout {
		return fmt.Errorf("timeout: %s is not within 12h", raw.Timeout)
	}
	if r.Stale, err = durationOr(raw.Stale, DefaultStale); err != nil || r.Stale <= 0 {
		return fmt.Errorf("stale: %q is a duration (24h)", raw.Stale)
	}
	r.Rate = Rate{N: DefaultRate, Window: time.Hour}
	if raw.Rate != "" {
		m := rateRE.FindStringSubmatch(raw.Rate)
		if m == nil {
			return fmt.Errorf("rate: %q is starts per window (20/h, 5/m, 100/d)", raw.Rate)
		}
		r.Rate.N, _ = strconv.Atoi(m[1])
		r.Rate.Window = map[string]time.Duration{"s": time.Second, "m": time.Minute, "h": time.Hour, "d": 24 * time.Hour}[m[2]]
		if r.Rate.N < 1 {
			return fmt.Errorf("rate: %q starts nothing", raw.Rate)
		}
	}
	if raw.Retries != nil {
		r.Retries = *raw.Retries
	}
	if r.Retries < 0 || r.Retries > MaxRetries {
		return fmt.Errorf("retries: %d is 0 to %d", r.Retries, MaxRetries)
	}
	switch raw.Overflow {
	case "", OverflowDelay:
		r.Overflow = OverflowDelay
	case OverflowReject:
		r.Overflow = OverflowReject
	default:
		return fmt.Errorf("overflow: %q is delay or reject", raw.Overflow)
	}
	r.Hold = DefaultHold
	if raw.Hold != nil {
		r.Hold = *raw.Hold
	}
	if r.Hold < 0 || r.Hold > MaxHold {
		return fmt.Errorf("hold: %d is 0 to %d", r.Hold, MaxHold)
	}
	return checkLand(r, raw.Land, raw.Verify, env)
}

func mapValues(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	return out
}

func unwrapPath(err error) error {
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}

func durationOr(v string, def time.Duration) (time.Duration, error) {
	if v == "" {
		return def, nil
	}
	if m := regexp.MustCompile(`^([0-9]+)d$`).FindStringSubmatch(v); m != nil {
		n, _ := strconv.Atoi(m[1])
		return time.Duration(n) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%q is a duration (2h, 30m, 1d)", v)
	}
	return d, nil
}

// parseOn reads a rule's on:: a map, or a bare type, on: source.updated for
// on: {type: source.updated}. The type is a glob on the short type; a rule that
// wakes a role (wake) matches none of anfsd's own run.* (a run would start runs).
func parseOn(n *yaml.Node, wake bool) (On, error) {
	if n.Kind == 0 {
		return On{}, errors.New("on: is required (on: {type: source.updated})")
	}
	var on struct {
		Type    string            `yaml:"type"`
		Subject string            `yaml:"subject"`
		Data    map[string]string `yaml:"data"`
		Space   string            `yaml:"space"`
	}
	if n.Kind == yaml.ScalarNode {
		on.Type = n.Value
	} else if err := strictDecode(n, &on); err != nil {
		return On{}, fmt.Errorf("on: %v", err)
	}
	// the short type (anfs-io/events SPEC.md §2): io.anfs.source.* and anfs.source.* are
	// source.*, io.cnfs.x.* is cnfs.x.*
	on.Type = cloudevent.NormalShort(on.Type)
	if on.Type == "" {
		return On{}, errors.New("on.type: is required (a glob on the short type: source.updated, source.*)")
	}
	for _, g := range append([]string{on.Type, on.Subject}, mapValues(on.Data)...) {
		if _, err := path.Match(g, ""); err != nil {
			return On{}, fmt.Errorf("on: %q is not a glob", g)
		}
	}
	for _, t := range RunTypes {
		if ok, _ := path.Match(on.Type, t); ok && wake {
			return On{}, fmt.Errorf("on.type %q matches anfsd's own %s: a run would start runs", on.Type, t)
		}
	}
	return On{Type: on.Type, Subject: on.Subject, Data: on.Data, Space: strings.TrimSpace(on.Space)}, nil
}

// strictDecode decodes a node refusing keys the struct does not have.
func strictDecode(n *yaml.Node, v any) error {
	if n.Kind == yaml.MappingNode {
		known := yamlKeys(v)
		for i := 0; i+1 < len(n.Content); i += 2 {
			if !known[n.Content[i].Value] {
				return fmt.Errorf("unknown key %s", n.Content[i].Value)
			}
		}
	} else if n.Kind != 0 {
		if _, ok := v.(*Job); ok || isStruct(v) {
			return fmt.Errorf("a map, not %q", n.Value)
		}
	}
	if err := n.Decode(v); err != nil {
		var te *yaml.TypeError
		if errors.As(err, &te) && len(te.Errors) > 0 {
			return errors.New(strings.TrimPrefix(te.Errors[0], "yaml: "))
		}
		return err
	}
	return nil
}
