// Package schedule is anfsd's clock for tools' commands (anfs-qn379): a package declares a command
// to run every so often, and anfsd runs it. Dispatch starts agents on events; this runs a tool's
// command on a clock, nothing more.
//
// The declaration is a package's package.yml, meta: {schedule: ...}: one entry or a list, each
//
//	{name: context, every: 15m, run: [cxm, gather, --due, -a, --commit], timeout: 10m}
//
// name ([a-z0-9-], default "default", unique in the package), every (a duration of a minute or
// more: 15m, 6h, 1d), run (the argv: its first word a tool's bare name, found on PATH, never a
// path), timeout (default 10m, at most 2h). The command decides what is due itself (cxm gather
// --due reads each space's context.schedule); anfsd only calls it, so every is how often it asks.
//
// Which packages declare one is on the bus (anfs-1e99h: handlers' declarations reach anfsd as
// current state, never by calling a tool): a key handler.<org>.<name> in an owner's KV bucket
// (ppm's, published at each install and remove), {"package":"<org>/<name>","schedule":<its
// meta.schedule>}. Declared gives them (internal/kv's view); read at start, on Reload (SIGHUP, a
// key changed) and every RediscoverEvery; while they cannot be read the jobs known are kept. A job runs
// when every has passed since its last start (status.json's, so a restart does not run it again
// early); never twice at once. Its process: anfsd's allow-listed environment
// (supervise.RunEnv(nil, "")) and ANFS_ACTOR=anfsd, in HOME, stdin /dev/null, a process group of
// its own (killed whole at the timeout). Its state, $XDG_STATE_HOME/anfs/tools/anfsd/schedule/<org>/<package>/<name>/:
// status.json (the job, last start and end, exit, reason) and out.log (the last run's output, at
// most MaxLog bytes). An exit that is not 0, or the timeout, is a schedule.failed event in the
// machine scope (data: package, name, exit, reason).
package schedule

import (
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
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// Defaults and bounds.
const (
	DefaultTick     = time.Minute
	DefaultTimeout  = 10 * time.Minute
	MaxTimeout      = 2 * time.Hour
	MinEvery        = time.Minute
	RediscoverEvery = 5 * time.Minute
	MaxLog          = 256 << 10
	actorAnfsd      = "anfsd"
	defaultName     = "default"
	eventFailed     = "schedule.failed"
	statusFile      = "status.json"
	logFile         = "out.log"
	reasonTimeout   = "timeout"
	reasonExit      = "exit"
	reasonStart     = "start"
)

var (
	nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,39}$`)
	toolRE = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)
	pkgRE  = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*/[a-z0-9][a-z0-9._-]*$`)
	durRE  = regexp.MustCompile(`^([0-9]+)(s|m|h|d)$`)
)

// Job is one declared command.
type Job struct {
	Package string        `json:"package"`
	Name    string        `json:"name"`
	Every   time.Duration `json:"-"`
	Run     []string      `json:"run"`
	Timeout time.Duration `json:"-"`
}

// Key is the job's id: <package>/<name>.
func (j Job) Key() string { return j.Package + "/" + j.Name }

// Status is a job's status.json.
type Status struct {
	Package   string   `json:"package"`
	Name      string   `json:"name"`
	Run       []string `json:"run"`
	Every     string   `json:"every"`
	Timeout   string   `json:"timeout"`
	State     string   `json:"state"` // running, ok, failed
	LastStart string   `json:"last_start,omitempty"`
	LastEnd   string   `json:"last_end,omitempty"`
	Exit      *int     `json:"exit,omitempty"`
	Reason    string   `json:"reason,omitempty"`
	Seconds   float64  `json:"seconds,omitempty"`
}

// ParseDuration reads 30s, 15m, 6h, 1d.
func ParseDuration(v string) (time.Duration, error) {
	m := durRE.FindStringSubmatch(strings.TrimSpace(v))
	if m == nil {
		return 0, fmt.Errorf("%q: a duration (15m, 6h, 1d)", v)
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		return 0, err
	}
	u := map[string]time.Duration{"s": time.Second, "m": time.Minute, "h": time.Hour, "d": 24 * time.Hour}[m[2]]
	return time.Duration(n) * u, nil
}

type rawJob struct {
	Name    string   `json:"name"`
	Every   string   `json:"every"`
	Run     []string `json:"run"`
	Timeout string   `json:"timeout"`
}

// KeyPrefix is the declarations' keys' (handler.<org>.<name>).
const KeyPrefix = "handler."

// Declaration is one package's handlers as the bus holds them.
type Declaration struct {
	Package  string          `json:"package"`
	Schedule json.RawMessage `json:"schedule,omitempty"`
}

// Key is a package's declaration's key: handler.<org>.<name>.
func Key(pkg string) string { return KeyPrefix + strings.Replace(pkg, "/", ".", 1) }

// ParseEntry reads a declaration's key and value; the key must be its package's.
func ParseEntry(key string, value []byte) (Declaration, error) {
	var d Declaration
	if err := json.Unmarshal(value, &d); err != nil {
		return d, fmt.Errorf("%s: %v", key, err)
	}
	if !pkgRE.MatchString(d.Package) {
		return d, fmt.Errorf("%s: %q is not a package name", key, d.Package)
	}
	if Key(d.Package) != key {
		return d, fmt.Errorf("%s: its package is %s (its key would be %s)", key, d.Package, Key(d.Package))
	}
	return d, nil
}

// ParseDeclared reads the declarations: the jobs, sorted by key, and an error for each one that
// is wrong (that one is left out, the others kept).
func ParseDeclared(ds []Declaration) ([]Job, []error) {
	var jobs []Job
	var errs []error
	seen := map[string]bool{}
	for _, r := range ds {
		v := bytes.TrimSpace(r.Schedule)
		if len(v) == 0 || string(v) == "null" || string(v) == "false" {
			continue
		}
		if !pkgRE.MatchString(r.Package) {
			errs = append(errs, fmt.Errorf("%s: not a package name", r.Package))
			continue
		}
		var list []rawJob
		if v[0] == '[' {
			if err := json.Unmarshal(v, &list); err != nil {
				errs = append(errs, fmt.Errorf("%s: meta.schedule: %v", r.Package, err))
				continue
			}
		} else {
			var one rawJob
			if err := json.Unmarshal(v, &one); err != nil {
				errs = append(errs, fmt.Errorf("%s: meta.schedule: a map or a list of maps (%v)", r.Package, err))
				continue
			}
			list = []rawJob{one}
		}
		for _, rj := range list {
			j, err := rj.job(r.Package)
			if err == nil && seen[j.Key()] {
				err = fmt.Errorf("%s: meta.schedule: the name %s twice", r.Package, j.Name)
			}
			if err != nil {
				errs = append(errs, err)
				continue
			}
			seen[j.Key()] = true
			jobs = append(jobs, j)
		}
	}
	sort.Slice(jobs, func(a, b int) bool { return jobs[a].Key() < jobs[b].Key() })
	return jobs, errs
}

func (rj rawJob) job(pkg string) (Job, error) {
	j := Job{Package: pkg, Name: rj.Name, Run: rj.Run, Timeout: DefaultTimeout}
	if j.Name == "" {
		j.Name = defaultName
	}
	if !nameRE.MatchString(j.Name) {
		return j, fmt.Errorf("%s: meta.schedule: name %q: [a-z0-9-]", pkg, j.Name)
	}
	e, err := ParseDuration(rj.Every)
	if err != nil || e < MinEvery {
		return j, fmt.Errorf("%s/%s: meta.schedule.every %q: a duration of a minute or more (15m, 6h, 1d)", pkg, j.Name, rj.Every)
	}
	j.Every = e
	if len(j.Run) == 0 || !toolRE.MatchString(j.Run[0]) {
		return j, fmt.Errorf("%s/%s: meta.schedule.run: a command, its first word a tool's name (cxm), never a path", pkg, j.Name)
	}
	if rj.Timeout != "" {
		t, err := ParseDuration(rj.Timeout)
		if err != nil || t <= 0 || t > MaxTimeout {
			return j, fmt.Errorf("%s/%s: meta.schedule.timeout %q: a duration up to 2h", pkg, j.Name, rj.Timeout)
		}
		j.Timeout = t
	}
	return j, nil
}

// Runner is anfsd's clock for the declared jobs.
type Runner struct {
	// Declared is the packages' declarations on the bus, the ones that cannot be read as errors;
	// ok false while the bus's state cannot be read (the jobs known are kept). nil: none
	Declared func() (ds []Declaration, errs []error, ok bool)
	Dir      string // $XDG_STATE_HOME/anfs/tools/anfsd/schedule
	Events   string // the event log's directory (an outcome's event)
	Tick     time.Duration
	Off      string // why it runs nothing ("": on)
	Logf     func(string, ...any)
	Env      []string // anfsd's environment (nil: os.Environ)
	Now      func() time.Time

	mu        sync.Mutex
	jobs      []Job
	found     time.Time
	reload    bool
	running   map[string]bool
	wg        sync.WaitGroup
	discovers int
	unread    bool
	poke      chan struct{}
}

func (r *Runner) logf(f string, a ...any) {
	if r.Logf != nil {
		r.Logf("schedule: "+f, a...)
	}
}

func (r *Runner) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Reload reads the declarations again now (SIGHUP; a declaration changed on the bus): a running
// clock steps at once, else at its next Step.
func (r *Runner) Reload() {
	r.mu.Lock()
	r.reload = true
	poke := r.poke
	r.mu.Unlock()
	if poke != nil {
		select {
		case poke <- struct{}{}:
		default:
		}
	}
}

// Jobs is what was last discovered.
func (r *Runner) Jobs() []Job {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Job(nil), r.jobs...)
}

// Start runs the clock until ctx is done.
func (r *Runner) Start(ctx context.Context) {
	if r.Off != "" {
		r.logf("off (%s)", r.Off)
		return
	}
	tick := r.Tick
	if tick <= 0 {
		tick = DefaultTick
	}
	poke := make(chan struct{}, 1)
	r.mu.Lock()
	r.poke = poke
	r.mu.Unlock()
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		t := time.NewTicker(tick)
		defer t.Stop()
		r.Step(ctx)
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				r.Step(ctx)
			case <-poke:
				r.Step(ctx)
			}
		}
	}()
}

// Wait is until every run started has ended.
func (r *Runner) Wait() { r.wg.Wait() }

// Step is one tick: the declarations when they are due to be read, then each job whose every has
// passed since its last start, each in its own goroutine.
func (r *Runner) Step(ctx context.Context) {
	now := r.now()
	r.mu.Lock()
	again := r.reload || r.found.IsZero() || now.Sub(r.found) >= RediscoverEvery
	r.reload = false
	r.mu.Unlock()
	if again {
		r.discover(ctx, now)
	}
	for _, j := range r.Jobs() {
		if ctx.Err() != nil {
			return
		}
		if !r.due(j, now) {
			continue
		}
		r.mu.Lock()
		if r.running == nil {
			r.running = map[string]bool{}
		}
		if r.running[j.Key()] {
			r.mu.Unlock()
			continue
		}
		r.running[j.Key()] = true
		r.mu.Unlock()
		r.wg.Add(1)
		go func(j Job) {
			defer r.wg.Done()
			r.RunOne(ctx, j)
			r.mu.Lock()
			delete(r.running, j.Key())
			r.mu.Unlock()
		}(j)
	}
}

func (r *Runner) discover(ctx context.Context, now time.Time) {
	var ds []Declaration
	var errs []error
	ok := true
	if r.Declared != nil {
		ds, errs, ok = r.Declared()
	}
	if !ok {
		// read again at the next tick; said once while it lasts (a start's first ticks are before
		// the bus is read: said only when jobs were known)
		r.mu.Lock()
		say := !r.unread && len(r.jobs) > 0
		r.unread = true
		r.mu.Unlock()
		if say {
			r.logf("the handlers' declarations on the bus cannot be read (keeping the %d jobs known)", len(r.Jobs()))
		}
		return
	}
	r.mu.Lock()
	r.found, r.unread = now, false
	r.discovers++
	r.mu.Unlock()
	jobs, perrs := ParseDeclared(ds)
	for _, e := range append(errs, perrs...) {
		r.logf("%v", e)
	}
	r.mu.Lock()
	changed := len(jobs) != len(r.jobs)
	for i := range jobs {
		if changed || jobs[i].Key() != r.jobs[i].Key() || jobs[i].Every != r.jobs[i].Every {
			changed = true
			break
		}
	}
	r.jobs = jobs
	r.mu.Unlock()
	if changed {
		var ks []string
		for _, j := range jobs {
			ks = append(ks, j.Key()+" every "+j.Every.String())
		}
		if len(ks) == 0 {
			ks = []string{"none"}
		}
		r.logf("jobs: %s", strings.Join(ks, ", "))
	}
}

func (r *Runner) dir(j Job) string {
	org, name, _ := strings.Cut(j.Package, "/")
	return filepath.Join(r.Dir, org, name, j.Name)
}

// ReadStatus is a job's status.json (zero when none).
func (r *Runner) ReadStatus(j Job) Status {
	var st Status
	b, err := os.ReadFile(filepath.Join(r.dir(j), statusFile))
	if err == nil {
		_ = json.Unmarshal(b, &st)
	}
	return st
}

func (r *Runner) due(j Job, now time.Time) bool {
	st := r.ReadStatus(j)
	if st.LastStart == "" {
		return true
	}
	t, err := time.Parse(time.RFC3339, st.LastStart)
	if err != nil {
		return true
	}
	return now.Sub(t) >= j.Every
}

func (r *Runner) writeStatus(j Job, st Status) {
	d := r.dir(j)
	if err := os.MkdirAll(d, 0o755); err != nil {
		r.logf("%s: %v", j.Key(), err)
		return
	}
	b, _ := json.MarshalIndent(st, "", "  ")
	tmp := filepath.Join(d, statusFile+".tmp")
	if err := os.WriteFile(tmp, append(b, '\n'), 0o644); err == nil {
		_ = os.Rename(tmp, filepath.Join(d, statusFile))
	}
}

// capped keeps the first MaxLog bytes written, and says how many more there were.
type capped struct {
	buf  bytes.Buffer
	more int
}

func (c *capped) Write(p []byte) (int, error) {
	room := MaxLog - c.buf.Len()
	if room > len(p) {
		room = len(p)
	}
	if room > 0 {
		c.buf.Write(p[:room])
	}
	c.more += len(p) - room
	return len(p), nil
}

// RunOne runs j once, now: its status before and after, its output, and an event when it failed.
func (r *Runner) RunOne(ctx context.Context, j Job) Status {
	start := r.now()
	st := Status{Package: j.Package, Name: j.Name, Run: j.Run, Every: j.Every.String(), Timeout: j.Timeout.String(),
		State: "running", LastStart: start.UTC().Format(time.RFC3339)}
	r.writeStatus(j, st)
	c, cancel := context.WithTimeout(ctx, j.Timeout)
	defer cancel()
	env := supervise.RunEnv(r.Env, "")
	// the tool is found on the PATH it runs with, never anfsd's own
	path, lerr := lookPath(env, j.Run[0])
	if lerr != nil {
		path = j.Run[0]
	}
	cmd := exec.Command(path, j.Run[1:]...)
	cmd.Env = append(env, "ANFS_ACTOR="+actorAnfsd)
	for _, kv := range env {
		if strings.HasPrefix(kv, "HOME=") {
			cmd.Dir = strings.TrimPrefix(kv, "HOME=")
		}
	}
	out := &capped{}
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	reason, code := "", 0
	if err := cmd.Start(); err != nil {
		reason, code = reasonStart, -1
		fmt.Fprintf(out, "anfsd: %v\n", err)
	} else {
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		var werr error
		select {
		case werr = <-done:
		case <-c.Done():
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
			select {
			case werr = <-done:
			case <-time.After(10 * time.Second):
				_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
				werr = <-done
			}
			if ctx.Err() == nil {
				reason = reasonTimeout
			} else {
				reason = "anfsd stopped"
			}
		}
		code = exitCode(cmd.ProcessState, werr)
		if reason == "" && code != 0 {
			reason = reasonExit
		}
	}
	end := r.now()
	if out.more > 0 {
		fmt.Fprintf(&out.buf, "\n(anfsd: %d more bytes not kept)\n", out.more)
	}
	if err := os.MkdirAll(r.dir(j), 0o755); err == nil {
		_ = os.WriteFile(filepath.Join(r.dir(j), logFile), out.buf.Bytes(), 0o644)
	}
	st.LastEnd = end.UTC().Format(time.RFC3339)
	st.Seconds = float64(end.Sub(start).Milliseconds()) / 1000
	st.Exit = &code
	st.Reason = reason
	st.State = "ok"
	if reason != "" {
		st.State = "failed"
	}
	r.writeStatus(j, st)
	if reason != "" {
		r.logf("%s: failed (%s, exit %d): %s", j.Key(), reason, code, filepath.Join(r.dir(j), logFile))
		r.event(j, code, reason)
	}
	return st
}

func (r *Runner) event(j Job, code int, reason string) {
	if r.Events == "" {
		return
	}
	n := cloudevent.New{Scope: "machine", Type: eventFailed, Subject: j.Key(), Actor: actorAnfsd,
		Data: map[string]string{"package": j.Package, "name": j.Name, "exit": strconv.Itoa(code), "reason": reason}}
	if _, err := cloudevent.Append(r.Events, n); err != nil {
		r.logf("%s: the event: %v", j.Key(), err)
	}
}

// lookPath finds name on env's PATH (a bare name; a path is refused)
func lookPath(env []string, name string) (string, error) {
	if strings.Contains(name, "/") {
		if filepath.IsAbs(name) {
			return name, nil
		}
		return "", fmt.Errorf("%s: a bare name or an absolute path", name)
	}
	p := ""
	for _, kv := range env {
		if strings.HasPrefix(kv, "PATH=") {
			p = strings.TrimPrefix(kv, "PATH=")
		}
	}
	for _, d := range filepath.SplitList(p) {
		if d == "" || !filepath.IsAbs(d) {
			continue
		}
		f := filepath.Join(d, name)
		if fi, err := os.Stat(f); err == nil && !fi.IsDir() && fi.Mode()&0o111 != 0 {
			return f, nil
		}
	}
	return "", fmt.Errorf("%s: not found on PATH", name)
}

func exitCode(ps *os.ProcessState, err error) int {
	if ps != nil {
		if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return 128 + int(ws.Signal())
		}
		return ps.ExitCode()
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}
