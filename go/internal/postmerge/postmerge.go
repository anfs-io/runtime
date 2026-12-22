// Package postmerge is the full suite after a merge (anfs-io/docs notes/dev-speed/post-merge.md):
// when a source's main moves (source.updated: a merge anfsd landed, or a pull that brought
// commits), anfsd runs the suite a space's post_merge: names for that source on main's new commit,
// in the background: outside the land lock, at most one running and one queued per source (a
// newer commit replaces the queued one), at normal priority.
//
// The run: a scratch clone of the commit (git clone --shared of the live source, then a detached
// checkout; never the live checkout's working tree, never a worktree of it), with a temp HOME and
// every XDG_* and TMPDIR under the scratch directory, nothing of the toolkit's *_HOME paths, the
// run allow-list's PATH, USER and locale, git asking nobody, stdin /dev/null, its own session,
// under a timeout. Two things are shared with this machine on purpose: the suite runner's cache
// directory ($XDG_CACHE_HOME/anfs: tests/all's one-full-run lock and its file times) is linked in,
// and the runner's history lines ($XDG_STATE_HOME/anfs/tests/<YYYY-MM>.jsonl) are appended to the
// host's after the run. Its output and result stay in ~/.local/state/anfsd/post-merge/<org>/<label>/<commit>/
// (output.log, result.json), the source by its id; <org>/<label>/status.json is what runs, waits and last ended (anfs bus
// status reads it).
//
// The outcome is an event in the configuring space: tests.passed, or tests.failed; a failure with
// failing files creates a report (anfs report new, as anfsd) against the package of the first
// failing file, with the commit, the summary line and the failing tests, so dispatch picks it up;
// a later failure of any of the same tests while that report is open adds a note to it (anfs
// report note) instead (<org>/<label>/reports.json).
package postmerge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/harness"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// DefaultTimeout is one run's limit.
const DefaultTimeout = time.Hour

// Results of a run.
const (
	Passed = "passed"
	Failed = "failed"
)

const actorAnfsd = "anfsd"

// Conf is one source's post_merge: entry, from the first space (by id) that names it.
type Conf struct {
	Source  string   `json:"source"`
	SpaceID string   `json:"space_id"`
	Space   string   `json:"space"`
	Argv    []string `json:"argv"`
}

// Test is one failing test: its file (from the checkout's root) and name.
type Test struct {
	File string `json:"file"`
	Name string `json:"name"`
}

// Result is one run's outcome (result.json, and status.json's last).
type Result struct {
	Source  string   `json:"source"`
	Commit  string   `json:"commit"`
	SpaceID string   `json:"space_id"`
	Space   string   `json:"space"`
	Argv    []string `json:"argv"`
	Trigger string   `json:"trigger,omitempty"` // the source.updated's id
	Result  string   `json:"result"`            // passed, failed
	Exit    int      `json:"exit"`
	Detail  string   `json:"detail,omitempty"` // why it failed when no test did (the exit, a timeout, the checkout)
	Summary string   `json:"summary"`          // the runner's summary line, verbatim
	Files   []string `json:"files,omitempty"`  // the failing files, in the runner's order
	Tests   []Test   `json:"tests,omitempty"`  // the failing tests
	Report  string   `json:"report,omitempty"` // the report created or added to
	Noted   bool     `json:"noted,omitempty"`  // added to an open report rather than created
	Started string   `json:"started"`
	Ended   string   `json:"ended"`
	Log     string   `json:"log"`
}

// Status is <source>/status.json.
type Status struct {
	Source  string   `json:"source"`
	SpaceID string   `json:"space_id"`
	Space   string   `json:"space"`
	Running *Running `json:"running,omitempty"`
	Queued  string   `json:"queued,omitempty"` // a commit
	Last    *Result  `json:"last,omitempty"`
}

// Running is the run in progress.
type Running struct {
	Commit  string `json:"commit"`
	Trigger string `json:"trigger,omitempty"`
	Started string `json:"started"`
	Log     string `json:"log"`
}

// Filed is one report a run created (<source>/reports.json): the tests that failed, and the commits
// that failed them since.
type Filed struct {
	ID      string   `json:"id"`
	Package string   `json:"package,omitempty"`
	Tests   []Test   `json:"tests"`
	Commits []string `json:"commits"`
	Filed   string   `json:"filed"`
}

// Runner runs the suites. Fill the fields, Start, then Spaces (each load) and Updated (each
// source.updated); Wait after ctx is done.
type Runner struct {
	Dir     string   // ~/.local/state/anfsd/post-merge
	Sources string   // ANFS_SOURCES_HOME: <Sources>/<org>/<label> is the source <org>/<label>'s live checkout
	Events  string   // the spool
	Env     []string // anfsd's environment (nil: the process's)
	Scratch string   // the scratch directories' parent ("": /tmp when there is one, else os.TempDir())
	Timeout time.Duration
	Grace   time.Duration // SIGTERM to SIGKILL (10 s)
	Logf    func(string, ...any)

	mu      sync.Mutex
	ctx     context.Context
	conf    map[string]Conf
	running map[string]bool
	queued  map[string]request
	wg      sync.WaitGroup
}

type request struct{ commit, trigger string }

func (p *Runner) logf(f string, a ...any) {
	if p.Logf != nil {
		p.Logf(f, a...)
	}
}

func (p *Runner) env() []string {
	if p.Env != nil {
		return p.Env
	}
	return os.Environ()
}

func now() string { return time.Now().UTC().Format(time.RFC3339) }

// Start: what anfsd's stop interrupted (a status.json still running, or a commit queued) is
// queued again, when its source is still configured (Spaces first).
func (p *Runner) Start(ctx context.Context) {
	p.mu.Lock()
	p.ctx = ctx
	if p.running == nil {
		p.running, p.queued = map[string]bool{}, map[string]request{}
	}
	p.mu.Unlock()
	files, _ := filepath.Glob(filepath.Join(p.Dir, "*", "*", "status.json"))
	for _, f := range files {
		rel, _ := filepath.Rel(p.Dir, filepath.Dir(f))
		if !space.IsSourceID(filepath.ToSlash(rel)) {
			continue
		}
		st, err := p.readStatus(filepath.ToSlash(rel))
		if err != nil {
			continue
		}
		if st.Running != nil {
			p.logf("post-merge %s: %s was interrupted (anfsd stopped): queued again", st.Source, short(st.Running.Commit))
			p.Updated(st.Source, st.Running.Commit, st.Running.Trigger)
			if st.Queued != "" {
				p.Updated(st.Source, st.Queued, "")
			}
		} else if st.Queued != "" {
			p.Updated(st.Source, st.Queued, "")
		}
	}
}

// Wait until every run has ended (after ctx is done).
func (p *Runner) Wait() { p.wg.Wait() }

// Spaces takes each load's post_merge: per source the first space by id that names it; another
// that names it too is logged and left out.
func (p *Runner) Spaces(spaces []*space.Space) {
	sorted := append([]*space.Space(nil), spaces...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	conf := map[string]Conf{}
	for _, s := range sorted {
		if s.ID == "" || s.Err != nil {
			continue
		}
		if s.PostMergeErr != nil {
			p.logf("space %s: post_merge: invalid, none: %v", s.Path, s.PostMergeErr)
			continue
		}
		for _, src := range s.PostMergeSources() {
			if c, ok := conf[src]; ok {
				p.logf("space %s: post_merge.%s left out: %s's is in force", s.Path, src, c.Space)
				continue
			}
			conf[src] = Conf{Source: src, SpaceID: s.ID, Space: s.Path, Argv: append([]string(nil), s.PostMerge[src]...)}
		}
	}
	p.mu.Lock()
	p.conf = conf
	p.mu.Unlock()
}

// Configured is the source's post_merge:, if a space names it.
func (p *Runner) Configured(source string) (Conf, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	c, ok := p.conf[source]
	return c, ok
}

var shaRE = regexp.MustCompile(`^[0-9a-f]{40}$`)

// Updated: the source's main moved to commit (source.updated's to; trigger its id). A configured
// source's commit on main that has no result yet is run, or queued behind the run in progress
// (replacing what was queued). Anything else is nothing to do.
func (p *Runner) Updated(source, commit, trigger string) {
	c, ok := p.Configured(source)
	if !ok {
		return
	}
	if !shaRE.MatchString(commit) || !space.IsSourceID(source) {
		p.logf("post-merge %s: %q is no commit: nothing run", source, commit)
		return
	}
	if _, err := os.Stat(filepath.Join(p.Dir, source, commit, "result.json")); err == nil {
		return // run already
	}
	origin := filepath.Join(p.Sources, source)
	if !p.onMain(origin, commit) {
		p.logf("post-merge %s: %s is not on main in %s: nothing run", source, short(commit), origin)
		return
	}
	p.mu.Lock()
	if p.ctx == nil || p.ctx.Err() != nil {
		p.mu.Unlock()
		return
	}
	if p.running[source] {
		if q, ok := p.queued[source]; ok && q.commit == commit {
			p.mu.Unlock()
			return
		}
		if q, ok := p.queued[source]; ok {
			p.logf("post-merge %s: %s queued, replacing %s", source, short(commit), short(q.commit))
		} else {
			p.logf("post-merge %s: %s queued", source, short(commit))
		}
		p.queued[source] = request{commit, trigger}
		p.mu.Unlock()
		p.saveStatus(source, func(st *Status) { st.Queued = commit })
		return
	}
	p.running[source] = true
	p.wg.Add(1)
	ctx := p.ctx
	p.mu.Unlock()
	go p.loop(ctx, c, request{commit, trigger})
}

// loop runs the request, then what was queued meanwhile, until nothing is
func (p *Runner) loop(ctx context.Context, c Conf, req request) {
	defer p.wg.Done()
	for {
		p.runOne(ctx, c, req)
		p.mu.Lock()
		next, ok := p.queued[c.Source]
		delete(p.queued, c.Source)
		if !ok || ctx.Err() != nil {
			p.running[c.Source] = false
			p.mu.Unlock()
			return
		}
		if nc, still := p.conf[c.Source]; still {
			c = nc
		} else {
			p.running[c.Source] = false
			p.mu.Unlock()
			p.saveStatus(c.Source, func(st *Status) { st.Queued = "" })
			p.logf("post-merge %s: no space names it any more: %s not run", c.Source, short(next.commit))
			return
		}
		p.mu.Unlock()
		req = next
	}
}

func short(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

// --- one run ------------------------------------------------------------------------------------

func (p *Runner) runOne(ctx context.Context, c Conf, req request) {
	dir := filepath.Join(p.Dir, c.Source, req.commit)
	logPath := filepath.Join(dir, "output.log")
	res := &Result{Source: c.Source, Commit: req.commit, SpaceID: c.SpaceID, Space: c.Space, Argv: c.Argv,
		Trigger: req.trigger, Started: now(), Log: logPath}
	p.saveStatus(c.Source, func(st *Status) {
		st.SpaceID, st.Space = c.SpaceID, c.Space
		st.Running = &Running{Commit: req.commit, Trigger: req.trigger, Started: res.Started, Log: logPath}
		if st.Queued == req.commit {
			st.Queued = ""
		}
	})
	p.logf("post-merge %s: %s: %s", c.Source, short(req.commit), strings.Join(c.Argv, " "))
	interrupted := p.execute(ctx, c, req, dir, res)
	if interrupted {
		// status.json keeps running: the next start queues it again
		p.logf("post-merge %s: %s interrupted (anfsd stops)", c.Source, short(req.commit))
		return
	}
	res.Ended = now()
	if res.Result == Failed {
		p.report(c, res)
	}
	p.emit(c, res)
	writeJSON(filepath.Join(dir, "result.json"), res)
	p.saveStatus(c.Source, func(st *Status) { st.Running, st.Last = nil, res })
	p.logf("post-merge %s: %s %s: %s%s", c.Source, short(req.commit), res.Result, firstOf(res.Summary, res.Detail),
		map[bool]string{true: " (" + res.Report + ")", false: ""}[res.Report != ""])
}

func firstOf(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// execute makes the checkout and the environment, runs the argv and reads its outcome into res;
// true when ctx ended it
func (p *Runner) execute(ctx context.Context, c Conf, req request, dir string, res *Result) bool {
	fail := func(detail string) bool {
		res.Result, res.Exit, res.Detail = Failed, -1, detail
		return false
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fail(err.Error())
	}
	logf, err := os.OpenFile(res.Log, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fail(err.Error())
	}
	defer logf.Close()
	fmt.Fprintf(logf, "$ %s  (%s at %s)\n", strings.Join(c.Argv, " "), c.Source, req.commit)
	scratch, err := os.MkdirTemp(p.scratchParent(), "anfsd-pm-")
	if err != nil {
		fmt.Fprintln(logf, err)
		return fail("scratch: " + err.Error())
	}
	defer os.RemoveAll(scratch)
	tree := filepath.Join(scratch, filepath.Base(c.Source)) // named for its label, as anfs work names a worktree
	origin := filepath.Join(p.Sources, c.Source)
	for _, argv := range [][]string{
		{"git", "clone", "-q", "--shared", "--no-checkout", origin, tree},
		{"git", "-C", tree, "checkout", "-q", "--detach", req.commit},
	} {
		if o, err := p.git(argv[1:]...); err != nil {
			fmt.Fprintf(logf, "$ %s\n%s%v\n", strings.Join(argv, " "), o, err)
			return fail("the checkout: " + strings.Join(argv[:2], " ") + ": " + lastLine(o, err))
		}
	}
	env, err := p.runEnv(scratch)
	if err != nil {
		fmt.Fprintln(logf, err)
		return fail(err.Error())
	}
	prog := c.Argv[0]
	if strings.Contains(prog, "/") {
		prog = filepath.Join(tree, prog)
	} else if prog, err = supervise.LookIn(getEnv(env, "PATH"), prog); err != nil {
		fmt.Fprintln(logf, err)
		return fail(err.Error())
	}
	cmd := exec.Command(prog, c.Argv[1:]...)
	cmd.Args[0] = c.Argv[0]
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = tree, env, logf, logf
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(logf, err)
		return fail(err.Error())
	}
	done := make(chan int, 1)
	go func() {
		cmd.Wait()
		done <- exitCode(cmd.ProcessState)
	}()
	timeout := p.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	stop := func() int {
		syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		t := time.AfterFunc(p.grace(), func() { syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) })
		defer t.Stop()
		return <-done
	}
	timedOut := false
	select {
	case res.Exit = <-done:
	case <-deadline.C:
		timedOut = true
		res.Exit = stop()
	case <-ctx.Done():
		stop()
		fmt.Fprintln(logf, "interrupted: anfsd stopped")
		return true
	}
	fmt.Fprintf(logf, "exit %d\n", res.Exit)
	logf.Sync()
	res.Summary = summaryLine(res.Log)
	res.Files, res.Tests = p.history(scratch)
	if len(res.Files) == 0 {
		res.Files, res.Tests = failingFromOutput(res.Log)
	}
	switch {
	case timedOut:
		res.Result, res.Detail = Failed, "timeout after "+timeout.String()
	case res.Exit != 0:
		res.Result = Failed
		if len(res.Files) == 0 {
			res.Detail = "exit " + strconv.Itoa(res.Exit)
			if l := lastLineOf(res.Log, 2); l != "" {
				res.Detail += ": " + l
			}
		}
	default:
		res.Result = Passed
	}
	return false
}

func (p *Runner) grace() time.Duration {
	if p.Grace > 0 {
		return p.Grace
	}
	return 10 * time.Second
}

func (p *Runner) scratchParent() string {
	if p.Scratch != "" {
		return p.Scratch
	}
	// short: a test's unix sockets live under TMPDIR, and macOS's own is long
	if st, err := os.Stat("/tmp"); err == nil && st.IsDir() {
		return "/tmp"
	}
	return os.TempDir()
}

// keep are the names of anfsd's environment a run keeps: a working shell; the rest is set here
var keep = map[string]bool{"PATH": true, "USER": true, "LOGNAME": true, "SHELL": true, "LANG": true, "LANGUAGE": true,
	"TZ": true, "TERM": true, "__CF_USER_TEXT_ENCODING": true}

// runEnv: PATH, USER and the locale of anfsd's; HOME, every XDG_* and TMPDIR under the scratch
// directory, the cache's anfs directory linked to this machine's (the runner's lock and times); git
// asking nobody. Nothing else of anfsd's: no ANFS_*, WSM_*, ANFSD_*, PPM_* or other *_HOME.
func (p *Runner) runEnv(scratch string) ([]string, error) {
	host := p.env()
	var env []string
	for _, kv := range host {
		k, _, _ := strings.Cut(kv, "=")
		if keep[k] || strings.HasPrefix(k, "LC_") {
			env = append(env, kv)
		}
	}
	home := filepath.Join(scratch, "home")
	paths := map[string]string{
		"HOME": home, "XDG_CONFIG_HOME": filepath.Join(home, ".config"), "XDG_DATA_HOME": filepath.Join(home, ".local", "share"),
		"XDG_STATE_HOME": filepath.Join(home, ".local", "state"), "XDG_CACHE_HOME": filepath.Join(home, ".cache"),
		"XDG_RUNTIME_DIR": filepath.Join(scratch, "run"), "TMPDIR": filepath.Join(scratch, "tmp"),
	}
	for _, k := range []string{"HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "XDG_RUNTIME_DIR", "TMPDIR"} {
		if err := os.MkdirAll(paths[k], 0o700); err != nil {
			return nil, err
		}
		env = append(env, k+"="+paths[k])
	}
	// this machine's runner cache: one full run at a time on this machine, and the files' times
	hc := hostDir(host, "XDG_CACHE_HOME", ".cache")
	if hc != "" {
		real := filepath.Join(hc, "anfs")
		if err := os.MkdirAll(real, 0o700); err == nil {
			os.Symlink(real, filepath.Join(paths["XDG_CACHE_HOME"], "anfs"))
		}
	}
	return append(env, "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=credential.helper", "GIT_CONFIG_VALUE_0="), nil
}

// hostDir: this machine's $<xdg>, else $HOME/<dflt>; "" when neither is set
func hostDir(env []string, xdg, dflt string) string {
	if v := getEnv(env, xdg); v != "" {
		return v
	}
	if h := getEnv(env, "HOME"); h != "" {
		return filepath.Join(h, dflt)
	}
	return ""
}

func getEnv(env []string, k string) string {
	for i := len(env) - 1; i >= 0; i-- {
		if v, ok := strings.CutPrefix(env[i], k+"="); ok {
			return v
		}
	}
	return ""
}

func exitCode(ps *os.ProcessState) int {
	if ps == nil {
		return -1
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return ps.ExitCode()
}

// --- the outcome ---------------------------------------------------------------------------------

var summaryRE = regexp.MustCompile(`^\d+ passed, \d+ failed, .*\d+s$`)

// summaryLine: the runner's last `N passed, N failed, ... Ns` line
func summaryLine(path string) string {
	out := ""
	eachLine(path, func(l string) {
		if summaryRE.MatchString(strings.TrimSpace(l)) {
			out = strings.TrimSpace(l)
		}
	})
	return out
}

func eachLine(path string, f func(string)) {
	fh, err := os.Open(path)
	if err != nil {
		return
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		f(sc.Text())
	}
}

// lastLineOf: the file's last non-empty line before the skip last ones
func lastLineOf(path string, skip int) string {
	var lines []string
	eachLine(path, func(l string) {
		if t := strings.TrimSpace(l); t != "" {
			lines = append(lines, t)
		}
	})
	if len(lines) < skip {
		return ""
	}
	return harness.Cut(lines[len(lines)-skip], 300)
}

func lastLine(o string, err error) string {
	o = strings.TrimSpace(o)
	if i := strings.LastIndex(o, "\n"); i >= 0 {
		o = o[i+1:]
	}
	if o == "" && err != nil {
		return err.Error()
	}
	return o
}

// history: the runner's lines from the scratch state (tests/all's <YYYY-MM>.jsonl) appended to
// this machine's, one write each; the failing files (in the runner's order) and tests from them
func (p *Runner) history(scratch string) ([]string, []Test) {
	files, _ := filepath.Glob(filepath.Join(scratch, "home", ".local", "state", "anfs", "tests", "*.jsonl"))
	hs := hostDir(p.env(), "XDG_STATE_HOME", filepath.Join(".local", "state"))
	var failed []string
	var tests []Test
	seen := map[string]bool{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		var out *os.File
		if hs != "" {
			d := filepath.Join(hs, "anfs", "tests")
			if os.MkdirAll(d, 0o700) == nil {
				out, _ = os.OpenFile(filepath.Join(d, filepath.Base(f)), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
			}
		}
		for _, l := range bytes.Split(b, []byte("\n")) {
			if len(bytes.TrimSpace(l)) == 0 {
				continue
			}
			if out != nil {
				out.Write(append(append([]byte(nil), l...), '\n'))
			}
			var h struct {
				Kind   string `json:"kind"`
				File   string `json:"file"`
				Name   string `json:"name"`
				OK     *bool  `json:"ok"`
				Failed int    `json:"failed"`
			}
			if json.Unmarshal(l, &h) != nil {
				continue
			}
			switch {
			case h.Kind == "test" && h.OK != nil && !*h.OK:
				tests = append(tests, Test{File: h.File, Name: h.Name})
			case h.Kind == "file" && h.Failed > 0 && !seen[h.File]:
				seen[h.File] = true
				failed = append(failed, h.File)
			}
		}
		if out != nil {
			out.Close()
		}
	}
	return failed, tests
}

var notOkRE = regexp.MustCompile(`^not ok \d+ (.*?)(?: in \d+ms)?(?: # .*)?$`)

// failingFromOutput: a runner with no history: its `== <file>` sections (a flaky file's first run
// left out) and the `not ok` lines under them
func failingFromOutput(path string) ([]string, []Test) {
	var files []string
	var tests []Test
	cur := ""
	eachLine(path, func(l string) {
		if f, ok := strings.CutPrefix(l, "== "); ok {
			cur = ""
			if !strings.HasSuffix(f, "(flaky: its first run)") {
				cur = strings.TrimSpace(f)
				files = append(files, cur)
			}
			return
		}
		if m := notOkRE.FindStringSubmatch(l); m != nil && cur != "" {
			tests = append(tests, Test{File: cur, Name: m[1]})
		}
	})
	return files, tests
}

// packageOf: <org>/<pkg> (the package's id: its source's organisation) for packages/<pkg>/... of
// the source <org>/<label>, else ""
func packageOf(source, file string) string {
	org, _, ok := strings.Cut(source, "/")
	parts := strings.Split(file, "/")
	if ok && org != "" && len(parts) >= 3 && parts[0] == "packages" && parts[1] != "" {
		return org + "/" + parts[1]
	}
	return ""
}

// emit tests.passed or tests.failed into the space, subject the source; a value too long is cut
// until the line fits
func (p *Runner) emit(c Conf, res *Result) {
	d := map[string]string{"commit": res.Commit, "summary": res.Summary, "log": res.Log, "trigger": res.Trigger}
	if res.Result == Failed {
		d["detail"], d["report"] = res.Detail, res.Report
		if len(res.Files) > 0 {
			d["files"] = strconv.Itoa(len(res.Files))
			d["first"] = res.Files[0]
			d["tests"] = strconv.Itoa(len(res.Tests))
		}
		if res.Noted {
			d["noted"] = "true"
		}
	}
	for k, v := range d {
		if v == "" {
			delete(d, k)
		}
	}
	n := cloudevent.New{Scope: c.SpaceID, SpacePath: c.Space, Type: "tests." + res.Result, Subject: c.Source, Actor: actorAnfsd, Data: d}
	for {
		_, err := cloudevent.Append(p.Events, n)
		if err == nil {
			return
		}
		k, longest := "", 0
		for key, v := range d {
			if len(v) > longest {
				k, longest = key, len(v)
			}
		}
		if !strings.Contains(err.Error(), "over") || longest <= 64 {
			p.logf("post-merge %s: tests.%s not recorded: %v", c.Source, res.Result, err)
			return
		}
		d[k] = harness.Cut(d[k], longest/2)
	}
}

// report: a failure with failing files is created (anfs report new) against the first file's
// package, or added to the open report a run created for any of the same tests (anfs report note)
func (p *Runner) report(c Conf, res *Result) {
	if len(res.Files) == 0 {
		return
	}
	reportsFile := filepath.Join(p.Dir, c.Source, "reports.json")
	var filed []Filed
	if b, err := os.ReadFile(reportsFile); err == nil {
		json.Unmarshal(b, &filed)
	}
	failing := map[Test]bool{}
	for _, t := range res.Tests {
		failing[t] = true
	}
	for i := len(filed) - 1; i >= 0; i-- {
		f := &filed[i]
		overlap := false
		for _, t := range f.Tests {
			overlap = overlap || failing[t]
		}
		if !overlap || !p.open(f.ID) {
			continue
		}
		if _, err := p.anfs(noteBody(res), "report", "note", f.ID, "--body-file", "-"); err != nil {
			p.logf("post-merge %s: %s: anfs report note %s: %v", c.Source, short(res.Commit), f.ID, err)
			break // created afresh below
		}
		res.Report, res.Noted = f.ID, true
		f.Commits = append(f.Commits, res.Commit)
		writeJSON(reportsFile, filed)
		return
	}
	pkg := packageOf(c.Source, res.Files[0])
	title := fmt.Sprintf("%s main fails at %s: %s", c.Source, short(res.Commit), res.Files[0])
	if n := len(res.Tests); n > 0 {
		title += fmt.Sprintf(" (%d test%s)", n, map[bool]string{true: "", false: "s"}[n == 1])
	}
	argv := []string{"report", "new", "--json", "-y", "--title", title, "--body-file", "-"}
	if pkg != "" {
		argv = append(argv, "--package", pkg)
	}
	out, err := p.anfs(reportBody(res), argv...)
	if err != nil {
		p.logf("post-merge %s: %s: anfs report new: %v", c.Source, short(res.Commit), err)
		res.Detail = firstOf(res.Detail, "no report: "+err.Error())
		return
	}
	var r struct {
		ID string `json:"id"`
	}
	if json.Unmarshal([]byte(lastJSON(out)), &r) != nil || r.ID == "" {
		p.logf("post-merge %s: anfs report new printed no id: %s", c.Source, harness.Cut(out, 200))
		return
	}
	res.Report = r.ID
	filed = append(filed, Filed{ID: r.ID, Package: pkg, Tests: res.Tests, Commits: []string{res.Commit}, Filed: now()})
	writeJSON(reportsFile, filed)
}

// lastJSON: the last line of out that starts an object
func lastJSON(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.HasPrefix(strings.TrimSpace(lines[i]), "{") {
			return lines[i]
		}
	}
	return ""
}

// open: anfs report status says open
func (p *Runner) open(id string) bool {
	out, _ := p.anfs("", "report", "status", id, "--json")
	var st struct {
		Status string `json:"status"`
	}
	return json.Unmarshal([]byte(lastJSON(out)), &st) == nil && st.Status == "open"
}

func testList(res *Result) string {
	var b strings.Builder
	if len(res.Tests) == 0 {
		for _, f := range res.Files {
			fmt.Fprintf(&b, "- `%s` (the file failed; no test named)\n", f)
		}
	}
	for i, t := range res.Tests {
		if i == 50 {
			fmt.Fprintf(&b, "- and %d more (the output)\n", len(res.Tests)-50)
			break
		}
		fmt.Fprintf(&b, "- `%s`: %s\n", t.File, t.Name)
	}
	return b.String()
}

func reportBody(res *Result) string {
	return fmt.Sprintf("The full suite failed on %s's main at %s (anfsd's post-merge run%s).\n\n"+
		"Summary: `%s`\n\nFailing tests:\n\n%s\nCommand: `%s` in a scratch checkout of %s. The output: `%s`\n",
		res.Source, res.Commit, map[bool]string{true: ", after source.updated " + res.Trigger, false: ""}[res.Trigger != ""],
		firstOf(res.Summary, "(no summary line)"), testList(res), strings.Join(res.Argv, " "), short(res.Commit), res.Log)
}

func noteBody(res *Result) string {
	return fmt.Sprintf("Failed again on %s's main at %s (anfsd's post-merge run).\n\nSummary: `%s`\n\nFailing tests:\n\n%s\nThe output: `%s`\n",
		res.Source, res.Commit, firstOf(res.Summary, "(no summary line)"), testList(res), res.Log)
}

// anfs runs the anfs program as anfsd (its environment, events on), stdin the text; stdout, and an
// error with stderr's last line
func (p *Runner) anfs(stdin string, args ...string) (string, error) {
	return p.cmd(stdin, append([]string{"anfs"}, args...)...)
}

func (p *Runner) git(args ...string) (string, error) {
	return p.cmd("", append([]string{"git"}, args...)...)
}

func (p *Runner) cmd(stdin string, argv ...string) (string, error) {
	var env []string
	for _, kv := range p.env() {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "ANFS_ACTOR", "ANFS_AS", "ANFS_RUN", "ANFS_EVENT", "ANFS_EVENT_SPOOL", "ANFS_WORK", "ANFS_WORK_SAID", "GIT_TERMINAL_PROMPT":
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "ANFS_ACTOR="+actorAnfsd, "GIT_TERMINAL_PROMPT=0")
	prog, err := supervise.LookIn(getEnv(env, "PATH"), argv[0])
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	c := exec.CommandContext(ctx, prog, argv[1:]...)
	c.Args[0] = argv[0]
	c.Env = env
	c.Stdin = strings.NewReader(stdin)
	var o, e bytes.Buffer
	c.Stdout, c.Stderr = &o, &e
	if err := c.Run(); err != nil {
		return o.String() + e.String(), fmt.Errorf("%s: %s", strings.Join(argv[:min(3, len(argv))], " "), lastLine(e.String(), err))
	}
	return o.String(), nil
}

// onMain: commit is a commit of origin reachable from its refs/heads/main
func (p *Runner) onMain(origin, commit string) bool {
	if _, err := p.git("-C", origin, "rev-parse", "-q", "--verify", commit+"^{commit}"); err != nil {
		return false
	}
	_, err := p.git("-C", origin, "merge-base", "--is-ancestor", commit, "refs/heads/main")
	return err == nil
}

// --- the files ------------------------------------------------------------------------------------

func (p *Runner) readStatus(source string) (*Status, error) {
	b, err := os.ReadFile(filepath.Join(p.Dir, source, "status.json"))
	if err != nil {
		return nil, err
	}
	var st Status
	if err := json.Unmarshal(b, &st); err != nil {
		return nil, err
	}
	if st.Source == "" {
		return nil, errors.New("no source")
	}
	return &st, nil
}

// saveStatus changes <source>/status.json (written whole, then moved)
func (p *Runner) saveStatus(source string, f func(*Status)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	st, err := p.readStatus(source)
	if err != nil {
		st = &Status{Source: source}
	}
	f(st)
	if err := writeJSON(filepath.Join(p.Dir, source, "status.json"), st); err != nil {
		p.logf("post-merge %s: status.json: %v", source, err)
	}
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
