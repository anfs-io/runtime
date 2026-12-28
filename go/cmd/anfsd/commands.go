package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/config"
	"github.com/anfs-io/runtime/go/internal/dispatch"
	"github.com/anfs-io/runtime/go/internal/harness"
	"github.com/anfs-io/runtime/go/internal/kv"
	"github.com/anfs-io/runtime/go/internal/rpc"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// args: the options (each takes a value unless it is a flag), anywhere on the line, and the rest
type opts struct {
	flags  map[string]bool
	values map[string][]string
	rest   []string
}

func parseOpts(args []string, flags, values []string) (*opts, error) {
	o := &opts{flags: map[string]bool{}, values: map[string][]string{}}
	isFlag, isValue := map[string]bool{}, map[string]bool{}
	for _, f := range flags {
		isFlag[f] = true
	}
	for _, v := range values {
		isValue[v] = true
	}
	for i := 0; i < len(args); i++ {
		a := args[i]
		name, val, hasVal := strings.Cut(a, "=")
		switch {
		case a == "-" || !strings.HasPrefix(a, "-"):
			o.rest = append(o.rest, a)
		case isFlag[a]:
			o.flags[a] = true
		case isValue[name] && hasVal:
			o.values[name] = append(o.values[name], val)
		case isValue[a]:
			if i+1 >= len(args) {
				return nil, fmt.Errorf("%s needs a value", a)
			}
			i++
			o.values[a] = append(o.values[a], args[i])
		default:
			return nil, fmt.Errorf("unknown option %s", a)
		}
	}
	return o, nil
}

func (o *opts) value(n string) string {
	if v := o.values[n]; len(v) > 0 {
		return v[len(v)-1]
	}
	return ""
}

// loadSpaces: the files named (each its own space, read from the file: its blocks as written), or
// every installed space (wsm's and agm's projections on the bus, read once: Discover, as anfsd
// run does). A file's space path is what wsm calls the space with its id (its projection, when
// the bus can be read), else its directory's name.
func loadSpaces(files []string) ([]*space.Space, error) {
	env := validationEnv()
	if len(files) == 0 {
		look, host, err := busState(10 * time.Second)
		if err != nil {
			return nil, err
		}
		return space.Discover(env, look, host)
	}
	paths := map[string]string{}
	// the bus asked briefly: a file is checked without it (agm route check), its path then its dir's
	if look, host, err := busState(2 * time.Second); err == nil {
		if installed, err := space.Discover(env, look, host); err == nil {
			for _, s := range installed {
				if s.ID != "" {
					paths[s.ID] = s.Path
				}
			}
		}
	}
	var out []*space.Space
	for _, f := range files {
		abs, err := filepath.Abs(f)
		if err != nil {
			return nil, err
		}
		dir := filepath.Dir(abs)
		s := space.Load(abs, filepath.Base(dir), dir, env)
		if p := paths[s.ID]; p != "" && p != s.Path {
			// again with wsm's path: what its messages name (wsm migrate <space>)
			s = space.Load(abs, p, dir, env)
		}
		out = append(out, s)
	}
	return out, nil
}

// busState is the bus's current state, read once (every bucket's keys: kv.Read), as anfsd's own
// user, and this host's name: what a one-shot command reads the projections from
func busState(wait time.Duration) (space.Lookup, string, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, "", err
	}
	b, err := bus.Connect(bus.Options{URL: cfg.Nats.URL, User: cfg.Nats.User, Password: cfg.Nats.Password, Name: "anfsd-read"},
		func(string, ...any) {})
	if err != nil {
		return nil, "", fmt.Errorf("the bus cannot be read: %v", err)
	}
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	if err := b.WaitConnected(ctx); err != nil {
		return nil, "", fmt.Errorf("the bus cannot be read: NATS is not reachable at %s (anfs bus status)", cfg.Nats.URL)
	}
	snap, err := kv.Read(ctx, b.JetStream())
	if err != nil {
		return nil, "", fmt.Errorf("the bus cannot be read: %v", err)
	}
	return kv.Lookup(snap), cfg.Host, nil
}

// routeRow is a route as --json gives it (agm route list reads it)
type routeRow struct {
	Route    string   `json:"route"`
	Status   string   `json:"status"`
	Space    string   `json:"space"`
	SpaceID  string   `json:"space_id"`
	On       string   `json:"on"`
	Harness  string   `json:"harness"`
	Job      string   `json:"job"`
	Enabled  bool     `json:"enabled"`
	Overflow string   `json:"overflow"` // delay or reject (02d)
	Hold     int      `json:"hold"`
	Land     []string `json:"land"`   // the steps after a run with commits (04)
	Verify   []string `json:"verify"` // the check before them, as written
	// the tool set a run gets (anfs-f03d): tools_from is rule, coordinator or default (read-only)
	Tools           []string `json:"tools"`
	ToolsFrom       string   `json:"tools_from"`
	DisallowedTools []string `json:"disallowed_tools"`
	// the space's anfsd.approvals as the files say, its own merged down the spaces above it (wsm
	// policy ls; not what is in force: agm message, the policy)
	Approvals      string `json:"approvals"`
	ApprovalsError string `json:"approvals_error"`
	// the space's anfsd.post_merge (a source's suite after its main moves), and why it is invalid
	PostMerge      map[string][]string `json:"post_merge"`
	PostMergeError string              `json:"post_merge_error"`
	Reason         string              `json:"reason"`
	Warnings       []string            `json:"warnings"`
	File           string              `json:"file"`
}

func onString(r *space.Route) string {
	parts := []string{r.On.Type}
	if r.On.Subject != "" {
		parts = append(parts, "subject="+r.On.Subject)
	}
	keys := make([]string, 0, len(r.On.Data))
	for k := range r.On.Data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		parts = append(parts, k+"="+r.On.Data[k])
	}
	if r.On.Space != "" {
		parts = append(parts, "space="+r.On.Space)
	}
	return strings.Join(parts, " ")
}

func rowOf(r *space.Route) routeRow {
	row := routeRow{Route: r.Name, Status: r.Status, Space: r.Space.Path, SpaceID: r.Space.ID, On: onString(r),
		Harness: r.Harness, Enabled: r.Enabled, Reason: r.Reason, Warnings: r.Warnings, File: r.Space.File,
		Overflow: r.Overflow, Hold: r.Hold, Land: append([]string{}, r.Land...), Verify: append([]string{}, r.Verify...),
		Approvals: r.Space.Approvals.String()}
	if r.Space.ApprovalsErr != nil {
		row.ApprovalsError = r.Space.ApprovalsErr.Error()
	}
	row.PostMerge = map[string][]string{}
	for k, v := range r.Space.PostMerge {
		row.PostMerge[k] = v
	}
	if r.Space.PostMergeErr != nil {
		row.PostMergeError = r.Space.PostMergeErr.Error()
	}
	// the space's own beside the rule's
	row.Warnings = append(append([]string{}, r.Warnings...), r.Space.Warnings...)
	row.Tools, row.ToolsFrom = append([]string{}, r.Tools...), r.ToolsFrom
	row.DisallowedTools = append([]string{}, r.DisallowedTools...)
	if r.Job != nil {
		row.Job = r.Job.Name
	}
	return row
}

// notifyRow is a notify route as routes --notify --json gives it (anfs bus route list reads it)
type notifyRow struct {
	Route   string `json:"route"`
	Status  string `json:"status"`
	Space   string `json:"space"`
	SpaceID string `json:"space_id"`
	On      string `json:"on"`
	Notify  string `json:"notify"`
	Enabled bool   `json:"enabled"`
	Reason  string `json:"reason"`
	File    string `json:"file"`
}

func notifyRowOf(n *space.NotifyRule) notifyRow {
	return notifyRow{Route: n.Name, Status: n.Status, Space: n.Space.Path, SpaceID: n.Space.ID,
		On: onString(&space.Route{On: n.On}), Notify: space.Person, Enabled: n.Enabled, Reason: n.Reason, File: n.Space.File}
}

func routesCmd(args []string, stdout, stderr io.Writer) int {
	o, err := parseOpts(args, []string{"--json", "--notify"}, nil)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd routes: %v\n", err)
		return 64
	}
	spaces, err := loadSpaces(o.rest)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd routes: %v\n", err)
		return 1
	}
	if o.flags["--notify"] {
		// anfsd's own routes (anfsd.routes): who is told of which event
		nrows := []notifyRow{}
		for _, s := range spaces {
			for _, n := range s.NotifyRoutes {
				nrows = append(nrows, notifyRowOf(n))
			}
		}
		if o.flags["--json"] {
			b, _ := json.Marshal(nrows)
			fmt.Fprintln(stdout, string(b))
			return 0
		}
		tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "ROUTE\tSTATUS\tSPACE\tON")
		for _, r := range nrows {
			st := r.Status
			if r.Reason != "" {
				st += ": " + r.Reason
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", r.Route, st, r.Space, r.On)
		}
		tw.Flush()
		return 0
	}
	rows := []routeRow{}
	for _, s := range spaces {
		if s.Err != nil && len(s.Routes) == 0 && len(o.rest) > 0 {
			fmt.Fprintf(stderr, "anfsd routes: %s: %v\n", s.File, s.Err)
		}
		for _, r := range s.Routes {
			rows = append(rows, rowOf(r))
		}
	}
	if o.flags["--json"] {
		b, _ := json.Marshal(rows)
		fmt.Fprintln(stdout, string(b))
		return 0
	}
	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ROUTE\tSTATUS\tSPACE\tON\tHARNESS\tTOOLS")
	for _, r := range rows {
		st := r.Status
		if r.Reason != "" {
			st += ": " + r.Reason
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", r.Route, st, r.Space, r.On, dash(r.Harness), ToolsText(r.Tools, r.ToolsFrom))
	}
	tw.Flush()
	return 0
}

// ToolsText is a rule's tool set for a person: the rules, space-separated, "(default)" after the
// read-only set a rule gets when it declares none
func ToolsText(tools []string, from string) string {
	if len(tools) == 0 {
		return "-"
	}
	t := strings.Join(tools, " ")
	if from == "default" {
		t += " (default)"
	}
	return t
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// matchRow is one rule's answer to an event
type matchRow struct {
	Route   string   `json:"route"`
	Status  string   `json:"status"` // the rule's
	Space   string   `json:"space"`
	Result  string   `json:"result"` // no match, submit, hold, reject, duplicate, disabled, unavailable, off, invalid
	Why     string   `json:"why"`
	Job     string   `json:"job"`
	Repos   []string `json:"repos"`
	Cwd     string   `json:"cwd"`
	Harness string   `json:"harness"`
	Argv    []string `json:"argv"`
	Env     []string `json:"env"`    // what anfsd sets
	Passed  []string `json:"passed"` // the names of its own environment that pass (the allow-list)
	Prompt  string   `json:"prompt"`
	Land    []string `json:"land"`   // the steps after the run, when it ends with commits (04)
	Verify  []string `json:"verify"` // the check before them, rendered
}

// the event to match: a line from a file or stdin, or one built from the options
func matchEvent(o *opts, stdin io.Reader, spaces []*space.Space) ([]byte, cloudevent.Event, error) {
	if f := o.value("--event"); f != "" {
		var b []byte
		var err error
		if f == "-" {
			b, err = io.ReadAll(stdin)
		} else {
			b, err = os.ReadFile(f)
		}
		if err != nil {
			return nil, cloudevent.Event{}, err
		}
		var last []byte
		sc := bufio.NewScanner(bytes.NewReader(b))
		sc.Buffer(make([]byte, 0, 8192), 1<<20)
		for sc.Scan() {
			if l := bytes.TrimSpace(sc.Bytes()); len(l) > 0 {
				last = append([]byte(nil), l...)
			}
		}
		ev, err := cloudevent.Parse(last)
		if err != nil {
			return nil, ev, fmt.Errorf("--event %s: not an event: %v", f, err)
		}
		return last, ev, nil
	}
	typ := cloudevent.NormalShort(o.value("--type"))
	if typ == "" {
		return nil, cloudevent.Event{}, fmt.Errorf("--event FILE, or --type to build one")
	}
	data := map[string]string{}
	for _, kv := range o.values["--data"] {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			return nil, cloudevent.Event{}, fmt.Errorf("--data %s: KEY=VALUE", kv)
		}
		data[k] = v
	}
	scope, spath := "machine", ""
	if sp := o.value("--space"); sp != "" && sp != "machine" {
		for _, s := range spaces {
			if s.ID != "" && (s.ID == sp || s.Path == sp) {
				scope, spath = s.ID, s.Path
			}
		}
		if spath == "" {
			return nil, cloudevent.Event{}, fmt.Errorf("--space %s: no space with that path or id among the rules' spaces", sp)
		}
	}
	actor := "shell"
	if u := os.Getenv("USER"); u != "" {
		actor += ":" + u
	}
	if a := o.value("--actor"); a != "" {
		actor = a
	}
	line, ev, err := cloudevent.Line(cloudevent.New{Scope: scope, Type: typ, Subject: o.value("--subject"),
		Actor: actor, SpacePath: spath, Data: data}, time.Now())
	if err != nil {
		return nil, ev, err
	}
	return bytes.TrimSpace(line), ev, nil
}

func matchCmd(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	o, err := parseOpts(args, []string{"--json"}, []string{"--event", "--type", "--subject", "--data", "--space", "--actor"})
	if err != nil {
		fmt.Fprintf(stderr, "anfsd match: %v\n", err)
		return 64
	}
	spaces, err := loadSpaces(o.rest)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd match: %v\n", err)
		return 1
	}
	line, ev, err := matchEvent(o, stdin, spaces)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd match: %v\n", err)
		return 64
	}
	// the guards read the run records as they are; nothing is written, nothing starts
	cfg, err := config.LoadLocal()
	if err != nil {
		fmt.Fprintf(stderr, "anfsd match: %v\n", err)
		return 1
	}
	sup := &supervise.Supervisor{Store: supervise.Store{Dir: cfg.Paths.Runs}, MaxRuns: cfg.Settings.MaxRuns}
	if err := sup.Open(); err != nil {
		fmt.Fprintf(stderr, "anfsd match: the run records: %v\n", err)
		return 1
	}
	d := &dispatch.Dispatcher{Sup: sup, Load: func(context.Context) ([]*space.Space, error) { return spaces, nil }}
	d.Reload(context.Background())
	rows := []matchRow{}
	for _, s := range spaces {
		for _, r := range s.Routes {
			row := matchRow{Route: r.Name, Status: r.Status, Space: s.Path, Harness: r.Harness, Repos: []string{}, Argv: []string{}, Env: []string{}, Passed: []string{},
				Land: append([]string{}, r.Land...), Verify: []string{}}
			if r.Status == space.StatusInvalid {
				row.Result, row.Why = "invalid", r.Reason
				rows = append(rows, row)
				continue
			}
			if r.Status == space.StatusOff {
				// the space's anfsd.dispatcher is none: anfsd never acts on it (02d)
				row.Result, row.Why = "off", "anfsd.dispatcher: none: anfsd does not dispatch this space"
				if !r.Matches(ev, d.SpacePath(ev.Scope)) {
					row.Why += " (and it would not match)"
				}
				rows = append(rows, row)
				continue
			}
			dec := d.Decide(r, ev, line, true)
			switch {
			case !dec.Match:
				row.Result, row.Why = "no match", dec.Matched
			case dec.Action == "duplicate":
				row.Result, row.Why = "duplicate", "this rule already has a run for this event"
			case dec.Action == "rejected":
				row.Result, row.Why = "reject", dec.Reason+": "+dec.Detail
			case dec.Action == "held":
				row.Result, row.Why = "hold", dec.Reason+": "+dec.Detail+" (submitted and held; it starts when it may)"
			default:
				row.Result = "submit"
				switch dec.Action {
				case "disabled":
					row.Result, row.Why = "disabled", "would submit, but the rule has enabled: false"
				case space.StatusUnavailable:
					row.Result, row.Why = "unavailable", "would submit, but not on this machine: "+r.Reason
				}
			}
			if dec.Record != nil && (row.Result == "submit" || row.Result == "hold" || row.Result == "disabled" || row.Result == "unavailable" || row.Result == "reject") {
				fillPlan(&row, dec, line, cfg.Settings.ClaudeBare, planWrites(), cfg.Paths.Jobs)
			}
			rows = append(rows, row)
		}
	}
	if o.flags["--json"] {
		b, _ := json.Marshal(rows)
		fmt.Fprintln(stdout, string(b))
		return 0
	}
	fmt.Fprintf(stdout, "event: %s %s in %s by %s\n", ev.Short(), dash(ev.Subject), dash(d.SpacePath(ev.Scope)+map[bool]string{true: "", false: " (" + ev.Scope + ")"}[d.SpacePath(ev.Scope) != ""]), ev.Actor)
	for _, row := range rows {
		fmt.Fprintf(stdout, "\n%s/%s (%s): %s", row.Space, row.Route, row.Status, row.Result)
		if row.Why != "" {
			fmt.Fprintf(stdout, ": %s", row.Why)
		}
		fmt.Fprintln(stdout)
		if len(row.Argv) == 0 {
			continue
		}
		job := "none (the space's directory, read-only)"
		if row.Job != "" {
			job = "agm job new " + row.Job + " " + strings.Join(row.Repos, " ")
		}
		fmt.Fprintf(stdout, "  job:     %s\n  cwd:     %s\n  env:     %s\n  passes:  %s (of anfsd's environment; nothing else)\n  command: %s\n",
			job, row.Cwd, strings.Join(row.Env, " "), strings.Join(row.Passed, " "), shellJoin(row.Argv))
		if len(row.Land) > 0 {
			fmt.Fprintf(stdout, "  verify:  %s (in the job, after the run exits 0 with commits)\n  land:    %s (each an approval: agm message)\n",
				shellJoin(row.Verify), strings.Join(row.Land, ", "))
		}
	}
	return 0
}

// planWrites are the toolkit's write commands for a plan's denials (rpc.Table.Writes), read once
// a run of anfsd match; none when the method table cannot be read (the plan's footer then says
// only harness.Never)
var planWrites = sync.OnceValue(func() []string {
	t, err := rpc.LoadTable(context.Background(), "anfs", os.Environ(), 2*time.Minute)
	if err != nil {
		return nil
	}
	return t.Writes()
})

// fillPlan: the job, the cwd, the harness's command line as the supervisor would build it (the
// job's directory as agm job names it: <jobs>/<job>, jobs the jobs home, config's Paths.Jobs;
// the prompt cut)
func fillPlan(row *matchRow, dec dispatch.Decision, line []byte, bare bool, writes []string, jobs string) {
	r := dec.Record
	row.Job, row.Repos, row.Prompt = r.Job, append([]string{}, r.Repos...), dec.Prompt
	row.Verify = append([]string{}, r.Verify...)
	cwd := r.SpaceDir
	tmp := "<run dir>/tmp"
	if r.Job != "" {
		cwd = filepath.Join(jobs, r.Job)
		tmp = "<the job's TMPDIR>"
	}
	row.Cwd = cwd
	write := append([]string{tmp}, r.Write...)
	if r.Job != "" {
		write = append([]string{cwd}, write...)
	}
	read := append([]string{r.SpaceDir}, r.Read...)
	spec := harness.Spec{Harness: r.Harness, Model: r.Model, BudgetUSD: r.BudgetUSD, Args: r.Args,
		Tools: r.Tools, DisallowedTools: r.DisallowedTools,
		Name: r.Route + ":" + r.Last8(), Cwd: cwd, RunDir: "<run dir>", Timeout: r.TimeoutDur(), Write: write, Read: read,
		Spool: "<run dir>/events", Bare: bare, Home: os.Getenv("HOME"),
		Secrets: harness.Secrets(os.Getenv("HOME"), os.Getenv("XDG_STATE_HOME")), Writes: writes}
	spec.Prompt = dec.Prompt + supervise.Footer(r, cwd, line, write, read, spec)
	cmd, err := harness.Build(spec)
	if err != nil {
		row.Why = err.Error()
		return
	}
	argv := append([]string{}, cmd.Argv...)
	for i, a := range argv {
		if a == spec.Prompt {
			argv[i] = firstN(strings.Join(strings.Fields(dec.Prompt), " "), 72) + " (+ anfsd's footer)"
		}
	}
	row.Argv = argv
	row.Env = append(cmd.Env[:0:0], "ANFS_ACTOR="+r.Harness+":"+r.Last8(), "ANFS_RUN="+r.ID,
		"ANFS_EVENT_FILE=<run dir>/event.json", "ANFS_EVENT_SPOOL_DIR=<run dir>/events")
	for _, e := range cmd.Env {
		row.Env = append(row.Env, firstN(e, 60))
	}
	row.Env = append(row.Env, "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_*=credential.helper (empty: no helper)")
	row.Passed = supervise.Passed(nil, r.Harness)
}

func firstN(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func shellJoin(argv []string) string {
	out := make([]string, len(argv))
	for i, a := range argv {
		if a != "" && !strings.ContainsAny(a, " \t\n'\"$`\\*?[]{}()<>|&;#~") {
			out[i] = a
			continue
		}
		out[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	return strings.Join(out, " ")
}

func renderCmd(h string, stdin io.Reader, stdout io.Writer) int {
	sc := bufio.NewScanner(stdin)
	sc.Buffer(make([]byte, 0, 64*1024), 16<<20)
	w := bufio.NewWriter(stdout)
	defer w.Flush()
	for sc.Scan() {
		if t := harness.Render(h, sc.Bytes()); t != "" {
			fmt.Fprintln(w, t)
			w.Flush()
		}
	}
	return 0
}

// logCmd: anfsd log RUN [--follow] [--raw]: a run's out.log, rendered as text by its harness (or
// as it is), then, following, what it writes until the run has ended (anfs-1e99h Q7: agm reads a
// run's output through anfsd's command, never its files)
func logCmd(args []string, stdout, stderr io.Writer) int {
	var id string
	follow, raw := false, false
	for _, a := range args {
		switch a {
		case "--follow", "-f":
			follow = true
		case "--raw":
			raw = true
		default:
			if strings.HasPrefix(a, "-") || id != "" {
				fmt.Fprintf(stderr, "anfsd: log: %q: anfsd log RUN [--follow] [--raw]\n", a)
				return 64
			}
			id = a
		}
	}
	if id == "" || strings.ContainsAny(id, "/\\") || strings.HasPrefix(id, ".") {
		fmt.Fprint(stderr, "anfsd: log: anfsd log RUN [--follow] [--raw]\n")
		return 64
	}
	p, err := config.PathsFrom(os.Getenv)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: %v\n", err)
		return 1
	}
	st := supervise.Store{Dir: p.Runs}
	r, err := st.Load(id)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: log: no run %s\n", id)
		return 1
	}
	f, err := os.Open(filepath.Join(st.RunDir(id), "out.log"))
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: log: run %s has no output yet (%s)\n", id, r.State)
		return 1
	}
	defer f.Close()
	w := bufio.NewWriter(stdout)
	defer w.Flush()
	rd := bufio.NewReaderSize(f, 64<<10)
	var part []byte
	for {
		line, err := rd.ReadBytes('\n')
		part = append(part, line...)
		if err == nil {
			l := bytes.TrimRight(part, "\n")
			part = part[:0]
			if raw {
				w.Write(l)
				w.WriteByte('\n')
			} else if t := harness.Render(r.Harness, l); t != "" {
				fmt.Fprintln(w, t)
			}
			continue
		}
		w.Flush()
		if !follow {
			if len(part) > 0 && raw {
				w.Write(part)
			}
			return 0
		}
		// at the end of what is there: done once the run has ended (its last bytes read)
		if now, err := st.Load(id); err == nil && supervise.Ended(now.State) {
			if more, _ := rd.Peek(1); len(more) == 0 {
				if len(part) > 0 && raw {
					w.Write(part)
				}
				return 0
			}
			continue
		}
		time.Sleep(250 * time.Millisecond)
	}
}
