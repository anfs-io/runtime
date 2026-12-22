package postmerge

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/testfake"
)

// The post-merge suite in one process: a source is a real git repository in a temp dir whose
// "suite" is a shell script committed in it (told by files in the test's ctl directory what to
// do: pass, fail naming tests, wait), the reports go to testfake's anfs. No real suite, anfs,
// harness or source; this machine's HOME is never the one the runner gets.

const sid = "abcde23456"

type logbuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logbuf) logf(f string, a ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(&l.b, f+"\n", a...)
}

func (l *logbuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type rig struct {
	t       *testing.T
	f       *testfake.Fakes
	root    string
	origin  string
	ctl     string
	scratch string
	p       *Runner
	logs    *logbuf
	cancel  context.CancelFunc
}

func gitIn(t *testing.T, dir string, args ...string) string {
	t.Helper()
	c := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@t"}, args...)...)
	c.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	out, err := c.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

// the suite: records its environment, cwd and HEAD, waits while ctl/hold exists, then passes or
// fails as ctl/fail says (lines file<TAB>test name), writing tests/all's history and summary line
const suite = `#!/bin/sh
ctl=%q
n=$(( $(ls "$ctl" | grep -c '^ran\.') + 1 ))
{ env; echo "PWD=$(pwd -P)"; echo "HEAD=$(git rev-parse HEAD)"; } > "$ctl/ran.$n"
while [ -f "$ctl/hold" ]; do sleep 0.05; done
h="$XDG_STATE_HOME/anfs/tests"; mkdir -p "$h"
mkdir -p "$XDG_CACHE_HOME/anfs" && echo "$n" > "$XDG_CACHE_HOME/anfs/test-times"
echo "ok   3 ok 0 failed 1s  packages/anfs/tests/a.bats"
if [ -f "$ctl/fail" ]; then
  echo
  while IFS='	' read -r f t; do
    echo "== $f"
    echo "not ok 1 $t in 5ms"
    printf '{"kind":"test","run":"x","file":"%%s","n":1,"name":"%%s","ms":5,"ok":false,"skip":false}\n' "$f" "$t" >> "$h/2026-10.jsonl"
    printf '{"kind":"file","run":"x","file":"%%s","secs":1,"passed":0,"failed":1,"timed_out":0}\n' "$f" >> "$h/2026-10.jsonl"
  done < "$ctl/fail"
  echo
  echo "3 passed, $(wc -l < "$ctl/fail" | tr -d ' ') failed, 2 files, 8 at a time, 1s"
  echo; echo "slowest files:"; echo "    1s  packages/anfs/tests/a.bats"
  exit 1
fi
printf '{"kind":"run","id":"x","passed":3,"failed":0}\n' >> "$h/2026-10.jsonl"
echo
echo "3 passed, 0 failed, 1 files, 8 at a time, 1s"
echo; echo "slowest files:"; echo "    1s  packages/anfs/tests/a.bats"
`

func newRig(t *testing.T) *rig {
	f := testfake.New(t)
	root := t.TempDir()
	r := &rig{t: t, f: f, root: root, origin: filepath.Join(root, "sources", "anfs", "kernel"), ctl: filepath.Join(root, "ctl"),
		scratch: filepath.Join(root, "scratch"), logs: &logbuf{}}
	for _, d := range []string{r.origin, r.ctl, r.scratch} {
		os.MkdirAll(d, 0o755)
	}
	gitIn(t, r.origin, "init", "-q", "-b", "main")
	p := filepath.Join(r.origin, "packages", "anfs", "tests", "all")
	os.MkdirAll(filepath.Dir(p), 0o755)
	os.WriteFile(p, []byte(fmt.Sprintf(suite, r.ctl)), 0o755)
	gitIn(t, r.origin, "add", "-A")
	gitIn(t, r.origin, "commit", "-q", "-m", "first")
	env := append(f.Env(), "GIT_CONFIG_GLOBAL=/dev/null", "ANFS_STATE_HOME=/nowhere/anfs", "WSM_SPACES_HOME=/nowhere/spaces",
		"ANFSD_STATE_HOME=/nowhere/anfsd", "GH_TOKEN=secret", "ANFS_RUN=x", "ANFS_WORK=x")
	r.p = &Runner{Dir: filepath.Join(root, "state", "post-merge"), Sources: filepath.Join(root, "sources"), Events: filepath.Join(root, "events"),
		Env: env, Scratch: r.scratch, Grace: 300 * time.Millisecond, Logf: r.logs.logf}
	r.configure("post_merge: {anfs/kernel: [packages/anfs/tests/all, --rerun]}")
	return r
}

func (r *rig) configure(yml string) {
	e := space.Env{Home: r.f.Home, LookPath: r.f.LookPath}
	r.p.Spaces([]*space.Space{space.Parse([]byte("id: "+sid+"\n"+yml+"\n"), "anfs", r.root, e)})
}

func (r *rig) start() {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.p.Start(ctx)
	r.t.Cleanup(func() { cancel(); r.p.Wait() })
}

// a commit on main; its sha
func (r *rig) commit(msg string) string {
	os.WriteFile(filepath.Join(r.origin, "README"), []byte(msg+"\n"), 0o644)
	gitIn(r.t, r.origin, "add", "-A")
	gitIn(r.t, r.origin, "commit", "-q", "-m", msg)
	return gitIn(r.t, r.origin, "rev-parse", "HEAD")
}

func (r *rig) result(commit string) *Result {
	r.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		b, err := os.ReadFile(filepath.Join(r.p.Dir, "anfs/kernel", commit, "result.json"))
		if err == nil {
			var res Result
			if err := json.Unmarshal(b, &res); err != nil {
				r.t.Fatal(err)
			}
			return &res
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("no result for %s\nlog:\n%s", short(commit), r.logs)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (r *rig) status() *Status {
	r.t.Helper()
	st, err := r.p.readStatus("anfs/kernel")
	if err != nil {
		r.t.Fatal(err)
	}
	return st
}

// the suite's n-th start: its environment
func (r *rig) ran(n int) map[string]string {
	b, err := os.ReadFile(filepath.Join(r.ctl, fmt.Sprintf("ran.%d", n)))
	if err != nil {
		return nil
	}
	m := map[string]string{}
	for _, l := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(l, "="); ok {
			m[k] = v
		}
	}
	return m
}

func (r *rig) waitFor(what string, ok func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out waiting for %s\nlog:\n%s", what, r.logs)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// the events: "<short type> <scope> <subject> k=v..." for the keys asked
func (r *rig) evs(keys ...string) []string {
	var out []string
	files, _ := filepath.Glob(filepath.Join(r.p.Events, "*", "*.jsonl"))
	for _, f := range files {
		fh, _ := os.Open(f)
		sc := bufio.NewScanner(fh)
		for sc.Scan() {
			e, err := cloudevent.Parse(sc.Bytes())
			if err != nil {
				r.t.Fatalf("not a valid line: %v: %s", err, sc.Text())
			}
			s := e.Short() + " " + e.Scope + " " + e.Subject
			for _, k := range keys {
				s += " " + k + "=" + e.Data[k]
			}
			out = append(out, s)
		}
		fh.Close()
	}
	return out
}

func TestPassed(t *testing.T) {
	r := newRig(t)
	r.start()
	c := r.commit("second")
	r.p.Updated("anfs/kernel", c, "ev-1")
	res := r.result(c)
	if res.Result != Passed || res.Exit != 0 || res.Summary != "3 passed, 0 failed, 1 files, 8 at a time, 1s" || res.Report != "" || res.Trigger != "ev-1" {
		t.Errorf("%+v", res)
	}
	if got := r.evs("commit", "summary", "report"); len(got) != 1 || got[0] != "tests.passed "+sid+" anfs/kernel commit="+c+" summary=3 passed, 0 failed, 1 files, 8 at a time, 1s report=" {
		t.Errorf("events: %q", got)
	}
	st := r.status()
	if st.Running != nil || st.Queued != "" || st.Last == nil || st.Last.Commit != c || st.Last.Result != Passed || st.Space != "anfs" {
		t.Errorf("status: %+v", st)
	}
	// the run: a checkout of the commit in the scratch dir (not the live one), a HOME and every
	// XDG_* and TMPDIR there, nothing of anfsd's paths, credentials or run variables
	env := r.ran(1)
	if env["HEAD"] != c || !strings.HasPrefix(env["PWD"], evalDir(r.scratch)+"/anfsd-pm-") || !strings.HasSuffix(env["PWD"], "/kernel") {
		t.Errorf("cwd %s head %s", env["PWD"], env["HEAD"])
	}
	scratch := filepath.Dir(env["PWD"])
	for _, k := range []string{"HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "XDG_RUNTIME_DIR", "TMPDIR"} {
		// the scratch dir is gone: compare without macOS's /private
		if !strings.HasPrefix(strings.TrimPrefix(env[k], "/private"), strings.TrimPrefix(scratch, "/private")+"/") {
			t.Errorf("%s=%s, not under %s", k, env[k], scratch)
		}
	}
	for _, k := range []string{"ANFS_STATE_HOME", "WSM_SPACES_HOME", "ANFSD_STATE_HOME", "GH_TOKEN", "ANFS_RUN", "ANFS_WORK", "FAKE_CTL", "ANFS_EVENT_LOG"} {
		if v, ok := env[k]; ok {
			t.Errorf("%s=%s passed", k, v)
		}
	}
	if env["GIT_TERMINAL_PROMPT"] != "0" || env["PATH"] != r.f.Path() {
		t.Errorf("git prompt %q path %q", env["GIT_TERMINAL_PROMPT"], env["PATH"])
	}
	// the scratch dir is gone; the live checkout is as it was (no worktree, clean)
	if ents, _ := os.ReadDir(r.scratch); len(ents) != 0 {
		t.Errorf("scratch left: %v", ents)
	}
	if wt := gitIn(t, r.origin, "worktree", "list"); strings.Count(wt, "\n") != 0 {
		t.Errorf("worktrees: %s", wt)
	}
	if s := gitIn(t, r.origin, "status", "--porcelain"); s != "" {
		t.Errorf("the live checkout changed: %s", s)
	}
	// the runner's history went to this machine's state; its cache is this machine's
	if b, _ := os.ReadFile(filepath.Join(r.f.Home, ".local", "state", "anfs", "tests", "2026-10.jsonl")); string(b) != `{"kind":"run","id":"x","passed":3,"failed":0}`+"\n" {
		t.Errorf("history: %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(r.f.Home, ".cache", "anfs", "test-times")); string(b) != "1\n" {
		t.Errorf("cache: %q", b)
	}
	if b, _ := os.ReadFile(res.Log); !strings.Contains(string(b), "$ packages/anfs/tests/all --rerun  (anfs/kernel at "+c+")") || !strings.HasSuffix(string(b), "exit 0\n") {
		t.Errorf("log: %s", b)
	}
	// the same commit again: nothing (it has a result)
	r.p.Updated("anfs/kernel", c, "ev-2")
	time.Sleep(200 * time.Millisecond)
	if r.ran(2) != nil {
		t.Error("ran twice")
	}
	if r.f.AnfsCalls() != nil {
		t.Errorf("anfs called: %q", r.f.AnfsCalls())
	}
}

func evalDir(p string) string {
	if e, err := filepath.EvalSymlinks(p); err == nil {
		return e
	}
	return p
}

func TestFailedFilesThenNotes(t *testing.T) {
	r := newRig(t)
	r.start()
	os.WriteFile(filepath.Join(r.ctl, "fail"), []byte("packages/pcm/tests/up.bats\tup: waits for health\npackages/anfs/tests/b.bats\tb works\n"), 0o644)
	c1 := r.commit("second")
	r.p.Updated("anfs/kernel", c1, "ev-1")
	res := r.result(c1)
	if res.Result != Failed || res.Exit != 1 || res.Summary != "3 passed, 2 failed, 2 files, 8 at a time, 1s" || res.Report != "r-20261024-1" || res.Noted ||
		strings.Join(res.Files, " ") != "packages/pcm/tests/up.bats packages/anfs/tests/b.bats" || len(res.Tests) != 2 || res.Tests[0].Name != "up: waits for health" {
		t.Errorf("%+v", res)
	}
	calls := r.f.AnfsCalls()
	if len(calls) != 1 || calls[0] != "report new --json -y --title anfs/kernel main fails at "+short(c1)+": packages/pcm/tests/up.bats (2 tests) --body-file - --package anfs/pcm" {
		t.Errorf("calls: %q", calls)
	}
	body, _ := os.ReadFile(filepath.Join(r.f.Log, "report-new.1"))
	for _, want := range []string{"main at " + c1, "after source.updated ev-1", "Summary: `3 passed, 2 failed, 2 files, 8 at a time, 1s`",
		"- `packages/pcm/tests/up.bats`: up: waits for health", "- `packages/anfs/tests/b.bats`: b works", "Command: `packages/anfs/tests/all --rerun`", res.Log} {
		if !strings.Contains(string(body), want) {
			t.Errorf("body lacks %q:\n%s", want, body)
		}
	}
	env := map[string]string{}
	b, _ := os.ReadFile(filepath.Join(r.f.Log, "anfs.env"))
	for _, l := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(l, "="); ok {
			env[k] = v
		}
	}
	if env["ANFS_ACTOR"] != "anfsd" || env["ANFS_RUN"] != "" || env["ANFS_WORK"] != "" {
		t.Errorf("anfs ran with actor %q run %q work %q", env["ANFS_ACTOR"], env["ANFS_RUN"], env["ANFS_WORK"])
	}
	if got := r.evs("commit", "report", "first", "files", "tests", "noted"); len(got) != 1 ||
		got[0] != "tests.failed "+sid+" anfs/kernel commit="+c1+" report=r-20261024-1 first=packages/pcm/tests/up.bats files=2 tests=2 noted=" {
		t.Errorf("events: %q", got)
	}

	// a later commit fails one of the same tests while the report is open: a note on it
	os.WriteFile(filepath.Join(r.ctl, "fail"), []byte("packages/anfs/tests/b.bats\tb works\n"), 0o644)
	c2 := r.commit("third")
	r.p.Updated("anfs/kernel", c2, "ev-2")
	res = r.result(c2)
	if res.Report != "r-20261024-1" || !res.Noted {
		t.Errorf("%+v", res)
	}
	calls = r.f.AnfsCalls()
	if len(calls) != 3 || calls[1] != "report status r-20261024-1 --json" || calls[2] != "report note r-20261024-1 --body-file -" {
		t.Errorf("calls: %q", calls)
	}
	note, _ := os.ReadFile(filepath.Join(r.f.Log, "report-note.1"))
	if !strings.Contains(string(note), "Failed again on anfs/kernel's main at "+c2) || !strings.Contains(string(note), "- `packages/anfs/tests/b.bats`: b works") {
		t.Errorf("note: %s", note)
	}
	if got := r.evs("report", "noted"); len(got) != 2 || got[1] != "tests.failed "+sid+" anfs/kernel report=r-20261024-1 noted=true" {
		t.Errorf("events: %q", got)
	}

	// once it is closed, the same failure is a new report; another test's failure is too
	os.WriteFile(filepath.Join(r.f.Ctl, "status-r-20261024-1"), []byte("fixed"), 0o644)
	c3 := r.commit("fourth")
	r.p.Updated("anfs/kernel", c3, "")
	if res = r.result(c3); res.Report != "r-20261024-2" || res.Noted {
		t.Errorf("%+v", res)
	}
	os.WriteFile(filepath.Join(r.ctl, "fail"), []byte("packages/wsm/tests/c.bats\tc\n"), 0o644)
	c4 := r.commit("fifth")
	r.p.Updated("anfs/kernel", c4, "")
	if res = r.result(c4); res.Report != "r-20261024-3" || res.Noted {
		t.Errorf("%+v", res)
	}
	var filed []Filed
	b, _ = os.ReadFile(filepath.Join(r.p.Dir, "anfs/kernel", "reports.json"))
	json.Unmarshal(b, &filed)
	if len(filed) != 3 || strings.Join(filed[0].Commits, " ") != c1+" "+c2 || filed[2].Package != "anfs/wsm" {
		t.Errorf("reports.json: %s", b)
	}
}

func TestFailedWithNoTestsFilesNothing(t *testing.T) {
	r := newRig(t)
	r.configure("post_merge: {anfs/kernel: [packages/anfs/tests/all, --nosuch]}")
	os.WriteFile(filepath.Join(r.origin, "packages", "anfs", "tests", "all"), []byte("#!/bin/sh\necho \"all: unknown option $1\" >&2\nexit 64\n"), 0o755)
	r.start()
	c := r.commit("second")
	r.p.Updated("anfs/kernel", c, "")
	res := r.result(c)
	if res.Result != Failed || res.Exit != 64 || res.Detail != "exit 64: all: unknown option --nosuch" || res.Report != "" || res.Summary != "" {
		t.Errorf("%+v", res)
	}
	if r.f.AnfsCalls() != nil {
		t.Errorf("calls: %q", r.f.AnfsCalls())
	}
	if got := r.evs("detail"); len(got) != 1 || got[0] != "tests.failed "+sid+" anfs/kernel detail=exit 64: all: unknown option --nosuch" {
		t.Errorf("events: %q", got)
	}
}

// one running and one queued per source: a newer commit replaces the queued one
func TestQueue(t *testing.T) {
	r := newRig(t)
	r.start()
	os.WriteFile(filepath.Join(r.ctl, "hold"), nil, 0o644)
	c1 := r.commit("one")
	c2 := r.commit("two")
	c3 := r.commit("three")
	r.p.Updated("anfs/kernel", c1, "")
	r.waitFor("the first run", func() bool { return r.ran(1) != nil })
	r.p.Updated("anfs/kernel", c2, "")
	r.p.Updated("anfs/kernel", c3, "")
	st := r.status()
	if st.Running == nil || st.Running.Commit != c1 || st.Queued != c3 {
		t.Errorf("status: %+v", st)
	}
	os.Remove(filepath.Join(r.ctl, "hold"))
	if res := r.result(c3); res.Result != Passed {
		t.Errorf("%+v", res)
	}
	r.result(c1)
	if _, err := os.Stat(filepath.Join(r.p.Dir, "anfs/kernel", c2)); err == nil {
		t.Error("the replaced commit ran")
	}
	if r.ran(3) != nil || r.ran(2)["HEAD"] != c3 {
		t.Errorf("runs: %v %v", r.ran(2)["HEAD"], r.ran(3) != nil)
	}
	if !strings.Contains(r.logs.String(), "post-merge anfs/kernel: "+short(c3)+" queued, replacing "+short(c2)) {
		t.Errorf("log:\n%s", r.logs)
	}
	if st := r.status(); st.Running != nil || st.Queued != "" || st.Last.Commit != c3 {
		t.Errorf("status: %+v", st)
	}
}

// nothing to do: a source no space names, a commit not on main, no commit
func TestNothingToRun(t *testing.T) {
	r := newRig(t)
	r.start()
	r.p.Updated("anfs/extensions", strings.Repeat("a", 40), "")
	gitIn(t, r.origin, "checkout", "-q", "-b", "side")
	side := r.commit("side")
	gitIn(t, r.origin, "checkout", "-q", "main")
	r.p.Updated("anfs/kernel", side, "")
	r.p.Updated("anfs/kernel", "abc", "")
	r.p.Updated("anfs/kernel", strings.Repeat("0", 40), "")
	time.Sleep(200 * time.Millisecond)
	if r.ran(1) != nil {
		t.Error("ran")
	}
	if !strings.Contains(r.logs.String(), "post-merge anfs/kernel: "+short(side)+" is not on main") || !strings.Contains(r.logs.String(), `"abc" is no commit`) {
		t.Errorf("log:\n%s", r.logs)
	}
	// an invalid post_merge: is none
	r.configure("post_merge: {anfs/kernel: [/bin/sh]}")
	if _, ok := r.p.Configured("anfs/kernel"); ok {
		t.Error("configured")
	}
	if !strings.Contains(r.logs.String(), "space anfs: post_merge: invalid, none: post_merge.anfs/kernel: /bin/sh: a path inside the checkout") {
		t.Errorf("log:\n%s", r.logs)
	}
}

// the first space by id names a source; another naming it too is left out
func TestSpaces(t *testing.T) {
	r := newRig(t)
	e := space.Env{Home: r.f.Home, LookPath: r.f.LookPath}
	r.p.Spaces([]*space.Space{
		space.Parse([]byte("id: zzzzz23456\npost_merge: {anfs/kernel: [b/all]}\n"), "later", r.root, e),
		space.Parse([]byte("id: aaaaa23456\npost_merge: {anfs/kernel: [a/all]}\n"), "first", r.root, e),
	})
	if c, _ := r.p.Configured("anfs/kernel"); c.Space != "first" || c.Argv[0] != "a/all" {
		t.Errorf("%+v", c)
	}
	if !strings.Contains(r.logs.String(), "space later: post_merge.anfs/kernel left out: first's is in force") {
		t.Errorf("log:\n%s", r.logs)
	}
}

// anfsd stops during a run: no result, the status still running; the next start runs it again
func TestInterrupted(t *testing.T) {
	r := newRig(t)
	ctx, cancel := context.WithCancel(context.Background())
	r.p.Start(ctx)
	os.WriteFile(filepath.Join(r.ctl, "hold"), nil, 0o644)
	c := r.commit("second")
	r.p.Updated("anfs/kernel", c, "ev-1")
	r.waitFor("the run", func() bool { return r.ran(1) != nil })
	cancel()
	r.p.Wait()
	if _, err := os.Stat(filepath.Join(r.p.Dir, "anfs/kernel", c, "result.json")); err == nil {
		t.Error("a result")
	}
	if st := r.status(); st.Running == nil || st.Running.Commit != c {
		t.Errorf("status: %+v", st)
	}
	if ents, _ := os.ReadDir(r.scratch); len(ents) != 0 {
		t.Errorf("scratch left: %v", ents)
	}
	os.Remove(filepath.Join(r.ctl, "hold"))
	p2 := &Runner{Dir: r.p.Dir, Sources: r.p.Sources, Events: r.p.Events, Env: r.p.Env, Scratch: r.scratch, Logf: r.logs.logf}
	p2.Spaces([]*space.Space{space.Parse([]byte("id: "+sid+"\npost_merge: {anfs/kernel: [packages/anfs/tests/all]}\n"), "anfs", r.root,
		space.Env{Home: r.f.Home, LookPath: r.f.LookPath})})
	r.p = p2
	r.start()
	if res := r.result(c); res.Result != Passed || res.Trigger != "ev-1" {
		t.Errorf("%+v", res)
	}
	if !strings.Contains(r.logs.String(), "post-merge anfs/kernel: "+short(c)+" was interrupted (anfsd stopped): queued again") {
		t.Errorf("log:\n%s", r.logs)
	}
}

func TestTimeout(t *testing.T) {
	r := newRig(t)
	r.p.Timeout = 300 * time.Millisecond
	r.start()
	os.WriteFile(filepath.Join(r.ctl, "hold"), nil, 0o644)
	c := r.commit("second")
	r.p.Updated("anfs/kernel", c, "")
	res := r.result(c)
	if res.Result != Failed || res.Detail != "timeout after 300ms" {
		t.Errorf("%+v", res)
	}
}

func TestParse(t *testing.T) {
	d := t.TempDir()
	out := filepath.Join(d, "out")
	os.WriteFile(out, []byte("FAIL 1 ok 1 failed 2s  packages/x/tests/a.bats\n\n== packages/x/tests/a.bats\nnot ok 2 a thing in 30ms\n# (in test file ...)\n"+
		"== packages/y/tests/b.bats\nnot ok 1 b # timeout after 60s\n\n== packages/z/tests/c.bats (flaky: its first run)\nnot ok 1 c\n\n"+
		"flaky: packages/z/tests/c.bats (failed, then passed alone)\n2 passed, 2 failed, 3 files (pmm and pcm off), 8 at a time, 12s\n\nslowest files:\n   2s  x\n"), 0o644)
	files, tests := failingFromOutput(out)
	if strings.Join(files, " ") != "packages/x/tests/a.bats packages/y/tests/b.bats" || len(tests) != 2 || tests[0] != (Test{"packages/x/tests/a.bats", "a thing"}) || tests[1].Name != "b" {
		t.Errorf("%q %q", files, tests)
	}
	if s := summaryLine(out); s != "2 passed, 2 failed, 3 files (pmm and pcm off), 8 at a time, 12s" {
		t.Errorf("%q", s)
	}
	if p := packageOf("anfs/kernel", "packages/pcm/tests/x.bats"); p != "anfs/pcm" {
		t.Error(p)
	}
	if p := packageOf("anfs/kernel", "tests/x.bats"); p != "" {
		t.Error(p)
	}
	// a package's id is its source's organisation's: rjayroach/dots's packages/zsh is rjayroach/zsh
	if p := packageOf("rjayroach/dots", "packages/zsh/tests/x.bats"); p != "rjayroach/zsh" {
		t.Error(p)
	}
	if p := packageOf("kernel", "packages/pcm/tests/x.bats"); p != "" {
		t.Error("no source id:", p)
	}
}
