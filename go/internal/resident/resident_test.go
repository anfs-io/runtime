package resident

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/space"
)

// fakeAgm is agm as anfsd sees it: status --json prints $ANFS_FAKE_DIR/status.json; __exec
// records its start and environment and then does what $ANFS_FAKE_DIR/mode says: run (until
// SIGTERM), exit (exit 3 at once), spend (a spend line, then run) or child (a child in its
// session that ignores TERM, then run). It ends by itself when the test process
// ($ANFS_FAKE_DIR/testpid) is gone, so a killed or crashed test run leaves nothing running
const fakeAgm = `#!/bin/sh
f="$ANFS_FAKE_DIR"
case "$1" in
status) cat "$f/status.json"; exit 0 ;;
__exec) ;;
*) exit 64 ;;
esac
echo "$2 $$" >> "$f/starts"
env | sort > "$AGM_AGENT_DIR/env"
echo "started $2"
case "$(cat "$f/mode" 2>/dev/null)" in
exit) exit 3 ;;
spend) printf '{"time":"%s","usd":0.75}\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$AGM_AGENT_DIR/spend.jsonl" ;;
child) (trap '' TERM; t="$(cat "$f/testpid")"; while kill -0 "$t" 2>/dev/null; do sleep 0.1; done) &
  echo $! > "$f/child" ;;
esac
trap 'echo stopped; exit 0' TERM
t="$(cat "$f/testpid")"
while kill -0 "$t" 2>/dev/null; do sleep 0.1; done
`

type rig struct {
	t      *testing.T
	fake   string
	dir    string
	events string
	m      *Manager
	ctx    context.Context
	stop   context.CancelFunc
	mu     sync.Mutex
	logs   []string
	// what the tests turn: dispatch paused, the daily ceiling reached
	paused  atomic.Bool
	ceiling atomic.Bool
}

func (r *rig) log() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.logs...)
}

func newRig(t *testing.T) *rig {
	t.Helper()
	base := t.TempDir()
	r := &rig{t: t, fake: filepath.Join(base, "fake"), dir: filepath.Join(base, "state", "agents"), events: filepath.Join(base, "events")}
	os.MkdirAll(r.fake, 0o700)
	os.WriteFile(filepath.Join(r.fake, "agm"), []byte(fakeAgm), 0o755)
	os.WriteFile(filepath.Join(r.fake, "testpid"), []byte(strconv.Itoa(os.Getpid())), 0o600)
	r.status(`[{"agent":"anfs/coordinator","status":"not started","space":"anfs","space_id":"abcde23456","role":"coordinator","definition":"anfs/coordinator","session":"interactive","harness":"claude","budget_usd":"","dir":"x"}]`)
	r.m = r.manager()
	t.Cleanup(r.kill)
	return r
}

func (r *rig) manager() *Manager {
	return &Manager{Agm: filepath.Join(r.fake, "agm"), Dir: r.dir, Tick: 30 * time.Millisecond, Grace: 2 * time.Second, Events: r.events,
		Env:     []string{"PATH=" + os.Getenv("PATH"), "HOME=" + r.t.TempDir(), "ANFS_FAKE_DIR=" + r.fake, "ANFS_RUN=r1", "GH_TOKEN=secret", "ANFS_ACTOR=shell:x"},
		Backoff: func(int) time.Duration { return 20 * time.Millisecond },
		Paused: func() string {
			if r.paused.Load() {
				return "since x by shell:t: maintenance"
			}
			return ""
		},
		DayOver: func() string {
			if r.ceiling.Load() {
				return "daily ceiling 20.00 USD"
			}
			return ""
		},
		Logf: func(f string, a ...any) {
			r.mu.Lock()
			r.logs = append(r.logs, fmt.Sprintf(f, a...))
			r.mu.Unlock()
		}}
}

func (r *rig) status(js string) {
	os.WriteFile(filepath.Join(r.fake, "status.json"), []byte(js), 0o600)
}
func (r *rig) mode(m string) { os.WriteFile(filepath.Join(r.fake, "mode"), []byte(m), 0o600) }

func (r *rig) start() {
	r.ctx, r.stop = context.WithCancel(context.Background())
	r.m.Start(r.ctx)
}

// the end of a test: anfsd stops, and every agent it started (each the leader of its session) is
// killed with its group; one still there after is the test's failure
func (r *rig) kill() {
	if r.stop != nil {
		r.stop()
		r.m.Wait()
	}
	var pids []int
	for _, l := range r.starts() {
		if _, pid, ok := strings.Cut(l, " "); ok {
			if n, err := strconv.Atoi(pid); err == nil && n > 1 {
				pids = append(pids, n)
				syscall.Kill(-n, syscall.SIGKILL)
			}
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for _, n := range pids {
		for syscall.Kill(-n, 0) == nil && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		if syscall.Kill(-n, 0) == nil {
			r.t.Errorf("the agent's session %d still runs after the test", n)
		}
	}
}

// evs is the agent.* events written, "<type> <data key=value ...>" each, subject and scope checked
func (r *rig) evs() []string {
	r.t.Helper()
	files, _ := filepath.Glob(filepath.Join(r.events, "*", "*.jsonl"))
	var out []string
	for _, f := range files {
		b, _ := os.ReadFile(f)
		for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			if l == "" {
				continue
			}
			var e struct {
				Type, Subject, Source, Actor, Spacepath string
				Data                                    map[string]string
			}
			if err := json.Unmarshal([]byte(l), &e); err != nil {
				r.t.Fatalf("%s: %v", l, err)
			}
			if e.Subject != "coordinator" || e.Actor != "anfsd" || !strings.Contains(e.Source, "/abcde23456") {
				r.t.Errorf("event %s", l)
			}
			keys := make([]string, 0, len(e.Data))
			for k, v := range e.Data {
				if k == "reason" || k == "by" || k == "limit" || k == "restarts" || k == "exit" {
					keys = append(keys, k+"="+v)
				}
			}
			sort.Strings(keys)
			out = append(out, strings.TrimSpace(strings.TrimPrefix(e.Type, "io.anfs.")+" "+strings.Join(keys, " ")))
		}
	}
	return out
}

// untilEv waits for an event (its line in evs) to be written
func (r *rig) untilEv(want string) {
	r.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !slices.Contains(r.evs(), want) {
		if time.Now().After(deadline) {
			r.t.Fatalf("no %q in %q", want, r.evs())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (r *rig) agentDir() string { return filepath.Join(r.dir, "abcde23456", "coordinator") }

func (r *rig) marker(name string) {
	os.MkdirAll(r.agentDir(), 0o700)
	os.WriteFile(filepath.Join(r.agentDir(), name), []byte(name+" "+time.Now().UTC().Format(time.RFC3339Nano)+" by shell:t\n"), 0o600)
}

func (r *rig) unmark(name string) { os.Remove(filepath.Join(r.agentDir(), name)) }

// starts is each start's line, "<space>/<role> <pid>"
func (r *rig) starts() []string {
	b, _ := os.ReadFile(filepath.Join(r.fake, "starts"))
	if s := strings.TrimSpace(string(b)); s != "" {
		return strings.Split(s, "\n")
	}
	return nil
}

func (r *rig) startsN() int {
	b, err := os.ReadFile(filepath.Join(r.fake, "starts"))
	if err != nil {
		return 0
	}
	return strings.Count(string(b), "\n")
}

func (r *rig) state() State {
	var st State
	b, _ := os.ReadFile(filepath.Join(r.agentDir(), "state.json"))
	json.Unmarshal(b, &st)
	return st
}

// until waits for the agent's state (and what else must hold)
func (r *rig) until(state string, also ...func(State) bool) State {
	r.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st := r.state()
		ok := st.State == state
		for _, f := range also {
			ok = ok && f(st)
		}
		if ok {
			return st
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("state %q (%s), want %q; log %q", st.State, st.Reason, state, r.log())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func gone(pid int) bool { return syscall.Kill(pid, 0) != nil }

func (r *rig) waitGone(pid int) {
	r.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !gone(pid) {
		if time.Now().After(deadline) {
			r.t.Fatalf("pid %d still runs", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestNothingStartsWithoutUp(t *testing.T) {
	r := newRig(t)
	r.start()
	time.Sleep(200 * time.Millisecond)
	if r.startsN() != 0 {
		t.Fatalf("started without agm up: %v", r.starts())
	}
	if _, err := os.Stat(filepath.Join(r.agentDir(), "state.json")); err == nil {
		t.Error("state.json written for an agent never up")
	}
}

func TestUpRunsItDownStopsIt(t *testing.T) {
	r := newRig(t)
	r.marker("up")
	r.start()
	st := r.until(StateRunning, func(s State) bool { return s.Pid > 0 })
	if st.Space != "anfs" || st.Role != "coordinator" || st.PidStart == "" || st.Started == "" || st.Restarts != 0 {
		t.Errorf("%+v", st)
	}
	// its environment: the allow-list, the agent's own names; never ANFS_RUN or a token
	deadline := time.Now().Add(5 * time.Second)
	var env string
	for env == "" && time.Now().Before(deadline) {
		b, _ := os.ReadFile(filepath.Join(r.agentDir(), "env"))
		env = string(b)
		time.Sleep(20 * time.Millisecond)
	}
	for _, want := range []string{"AGM_AGENT_DIR=" + r.agentDir() + "\n", "ANFS_AS=anfs/coordinator\n", "ANFS_ACTOR=agent:coordinator\n", "ANFS_SPACE_ID=abcde23456\n"} {
		if !strings.Contains(env, want) {
			t.Errorf("env lacks %q:\n%s", want, env)
		}
	}
	for _, not := range []string{"ANFS_RUN=", "GH_TOKEN", "ANFS_ACTOR=shell"} {
		if strings.Contains(env, not) {
			t.Errorf("env has %q", not)
		}
	}
	// a session of its own
	if pgid, _ := syscall.Getpgid(st.Pid); pgid != st.Pid {
		t.Errorf("pgid %d, pid %d", pgid, st.Pid)
	}
	// the session host says it is blocked (agm __exec's session.json): agent.waiting, once
	os.WriteFile(filepath.Join(r.agentDir(), "session.json"), []byte(`{"status":"blocked","reason":"permission"}`), 0o600)
	r.untilEv("agent.waiting reason=permission")
	if w := r.until(StateRunning, func(s State) bool { return s.Waiting == "permission" }); w.Session != "blocked" {
		t.Errorf("%+v", w)
	}
	time.Sleep(100 * time.Millisecond)
	os.WriteFile(filepath.Join(r.agentDir(), "session.json"), []byte(`{"status":"running"}`), 0o600)
	r.until(StateRunning, func(s State) bool { return s.Session == "running" && s.Waiting == "" })
	r.marker("down")
	r.unmark("up")
	r.until(StateDown)
	r.waitGone(st.Pid)
	if got, want := r.evs(), []string{"agent.started by=shell:t", "agent.waiting reason=permission", "agent.stopped by=shell:t reason=down"}; !slices.Equal(got, want) {
		t.Errorf("events %q, want %q", got, want)
	}
	if b, _ := os.ReadFile(filepath.Join(r.agentDir(), "out.log")); !strings.Contains(string(b), "started anfs/coordinator") || !strings.Contains(string(b), "stopped") {
		t.Errorf("out.log %q", b)
	}
	if n := r.startsN(); n != 1 {
		t.Errorf("%d starts", n)
	}
}

func TestEndsBackoffThenCrashedUntilUpAgain(t *testing.T) {
	r := newRig(t)
	r.mode("exit")
	r.marker("up")
	r.start()
	st := r.until(StateCrashed)
	if r.startsN() != DefaultCrashAfter || len(st.Ends) != DefaultCrashAfter || st.Exit == nil || *st.Exit != 3 || !strings.Contains(st.Reason, "agm up") {
		t.Errorf("%d starts; %+v", r.startsN(), st)
	}
	if st.Restarts != DefaultCrashAfter-1 {
		t.Errorf("restarts %d", st.Restarts)
	}
	if got, want := r.evs(), []string{"agent.started by=shell:t", "agent.restarted exit=3 restarts=1", "agent.restarted exit=3 restarts=2",
		"agent.restarted exit=3 restarts=3", "agent.restarted exit=3 restarts=4", "agent.failed exit=3 reason=crashed"}; !slices.Equal(got, want) {
		t.Errorf("events %q, want %q", got, want)
	}
	time.Sleep(150 * time.Millisecond)
	if r.startsN() != DefaultCrashAfter {
		t.Errorf("a crashed agent started again: %d", r.startsN())
	}
	// agm up again: afresh
	r.mode("run")
	time.Sleep(5 * time.Millisecond)
	r.marker("up")
	r.m.Reload()
	st = r.until(StateRunning, func(s State) bool { return s.Pid > 0 })
	if st.Restarts != 0 || len(st.Ends) != 0 {
		t.Errorf("%+v", st)
	}
}

func TestBackoffBetweenEnds(t *testing.T) {
	r := newRig(t)
	r.mode("exit")
	r.m.Backoff = func(int) time.Duration { return time.Hour }
	r.marker("up")
	r.start()
	st := r.until(StateBackoff)
	if r.startsN() != 1 || st.Next == "" || !strings.Contains(st.Reason, "exit 3") {
		t.Errorf("%d starts; %+v", r.startsN(), st)
	}
}

func TestPausedStopsItResumeStartsIt(t *testing.T) {
	r := newRig(t)
	r.marker("up")
	r.start()
	st := r.until(StateRunning, func(s State) bool { return s.Pid > 0 })
	r.paused.Store(true)
	ps := r.until(StatePaused)
	if !strings.Contains(ps.Reason, "maintenance") {
		t.Error(ps.Reason)
	}
	r.waitGone(st.Pid)
	r.paused.Store(false)
	r.until(StateRunning, func(s State) bool { return s.Pid > 0 && s.Pid != st.Pid })
	if got, want := r.evs(), []string{"agent.started by=shell:t", "agent.stopped reason=paused", "agent.started by=shell:t"}; !slices.Equal(got, want) {
		t.Errorf("events %q, want %q", got, want)
	}
}

func TestOff(t *testing.T) {
	r := newRig(t)
	r.m.Off = "ANFSD_AGENTS=off"
	r.marker("up")
	r.start()
	st := r.until(StateOff)
	if st.Reason != "ANFSD_AGENTS=off" || r.startsN() != 0 {
		t.Errorf("%+v %d", st, r.startsN())
	}
}

func TestSpaceDispatcherNoneAndInvalidRole(t *testing.T) {
	r := newRig(t)
	r.marker("up")
	r.m.Spaces([]*space.Space{space.Parse([]byte("id: abcde23456\nanfsd: {dispatcher: none}\nagm: {agents: {coordinator: {agent: anfs/coordinator, run: always}}}\n"), "anfs", "/sp", testEnv())})
	r.start()
	if st := r.until(StateOff); !strings.Contains(st.Reason, "anfsd.dispatcher: none") {
		t.Error(st.Reason)
	}
	r.m.Spaces([]*space.Space{space.Parse([]byte("id: abcde23456\nagm: {agents: {coordinator: {agent: anfs/coordinator, run: forever}}}\n"), "anfs", "/sp", testEnv())})
	if st := r.until(StateInvalid); !strings.Contains(st.Reason, "event or always") {
		t.Error(st.Reason)
	}
	r.m.Spaces([]*space.Space{space.Parse([]byte("id: abcde23456\nagm: {agents: {coordinator: {agent: anfs/coordinator, run: always}}}\n"), "anfs", "/sp", testEnv())})
	r.until(StateRunning)
}

func testEnv() space.Env {
	return space.Env{Home: os.TempDir(), Getenv: func(string) string { return "" }, LookPath: func(p string) (string, error) { return p, nil }}
}

func TestBudgetFromSpendAndCeiling(t *testing.T) {
	r := newRig(t)
	r.status(`[{"space":"anfs","space_id":"abcde23456","role":"coordinator","harness":"claude","session":"headless","budget_usd":"1.5"}]`)
	r.mode("spend")
	r.marker("up")
	// older spend, out of the window: not counted
	os.WriteFile(filepath.Join(r.agentDir(), "spend.jsonl"), []byte(`{"time":"2020-01-01T00:00:00Z","usd":100}`+"\n"+`{"time":"`+time.Now().UTC().Format(time.RFC3339)+`","usd":0.5}`+"\n"), 0o600)
	r.start()
	// 0.5 + 0.75 a start: under 1.5 after one, over after two
	st := r.until(StateRunning, func(s State) bool { return s.SpentUSD == 1.25 })
	if got := r.m.SpentSince(time.Now().Add(-SpendWindow)); got != 1.25 {
		t.Errorf("SpentSince %v", got)
	}
	syscall.Kill(-st.Pid, syscall.SIGKILL) // it ends: started again, it spends past its budget
	bs := r.until(StateBudget)
	if bs.SpentUSD != 2 || bs.BudgetUSD != 1.5 || !strings.Contains(bs.Reason, "budget_usd 1.50") {
		t.Errorf("%+v", bs)
	}
	n := r.startsN()
	time.Sleep(150 * time.Millisecond)
	if r.startsN() != n {
		t.Error("started over its budget")
	}
	// the machine's ceiling stops one under its own budget too
	os.WriteFile(filepath.Join(r.agentDir(), "spend.jsonl"), nil, 0o600)
	r.ceiling.Store(true)
	if st := r.until(StateBudget, func(s State) bool { return strings.Contains(s.Reason, "daily ceiling") }); st.SpentUSD != 0 {
		t.Errorf("%+v", st)
	}
	// one budget-exceeded: the state it entered, not each look
	if got, want := r.evs(), []string{"agent.started by=shell:t", "agent.restarted exit=137 restarts=1", "agent.budget-exceeded limit=agent"}; !slices.Equal(got, want) {
		t.Errorf("events %q, want %q", got, want)
	}
}

func TestAdoptedAfterRestart(t *testing.T) {
	r := newRig(t)
	r.marker("up")
	r.start()
	st := r.until(StateRunning, func(s State) bool { return s.Pid > 0 })
	// anfsd stops: the agent runs on
	r.stop()
	r.m.Wait()
	if gone(st.Pid) {
		t.Fatal("the agent stopped with anfsd")
	}
	r.m = r.manager()
	r.start()
	time.Sleep(200 * time.Millisecond)
	if n := r.startsN(); n != 1 {
		t.Fatalf("%d starts: not adopted (%q)", n, r.log())
	}
	if again := r.until(StateRunning); again.Pid != st.Pid {
		t.Errorf("pid %d, was %d", again.Pid, st.Pid)
	}
	r.untilEv("agent.adopted")
	// adopted, it is still stopped by down
	r.unmark("up")
	r.marker("down")
	r.until(StateDown)
	r.waitGone(st.Pid)
}

func TestAdoptedThatEndsStartsAgain(t *testing.T) {
	r := newRig(t)
	r.marker("up")
	r.start()
	st := r.until(StateRunning, func(s State) bool { return s.Pid > 0 })
	r.stop()
	r.m.Wait()
	r.m = r.manager()
	r.start()
	r.until(StateRunning)
	syscall.Kill(-st.Pid, syscall.SIGKILL)
	r.until(StateRunning, func(s State) bool { return s.Pid > 0 && s.Pid != st.Pid && s.Restarts == 1 })
}

func TestNoLongerDeclared(t *testing.T) {
	r := newRig(t)
	r.marker("up")
	r.start()
	st := r.until(StateRunning, func(s State) bool { return s.Pid > 0 })
	r.status(`[]`)
	r.m.Reload()
	if off := r.until(StateOff); !strings.Contains(off.Reason, "no longer declared") {
		t.Error(off.Reason)
	}
	r.waitGone(st.Pid)
}

func TestParseStatus(t *testing.T) {
	a, err := ParseStatus([]byte(`[{"space":"anfs","space_id":"x1","role":"c","budget_usd":"2.5","harness":"h","session":"headless","definition":"anfs/c"},{"space":"b","space_id":"y","role":"r","budget_usd":3}]`))
	if err != nil || len(a) != 2 || a[0].BudgetUSD != 2.5 || a[0].Session != "headless" || a[0].Key() != "x1/c" || a[1].BudgetUSD != 3 {
		t.Fatalf("%+v %v", a, err)
	}
	for _, bad := range []string{`{}`, `[{"space":"a","role":"r"}]`, `[{"space":"a","space_id":"i","role":"r","budget_usd":"lots"}]`} {
		if _, err := ParseStatus([]byte(bad)); err == nil {
			t.Errorf("%s parsed", bad)
		}
	}
}

func TestBackoffDefault(t *testing.T) {
	if Backoff(1) != 2*time.Second || Backoff(2) != 4*time.Second || Backoff(9) != time.Minute || Backoff(0) != 0 {
		t.Error(Backoff(1), Backoff(2), Backoff(9))
	}
}

// On Linux an agent starts in a scope of its own: systemd-run --user --scope ... -- agm __exec,
// which execs the command itself (the pid anfsd records is the agent's)
func TestScope(t *testing.T) {
	r := newRig(t)
	run := filepath.Join(r.fake, "systemd-run")
	os.WriteFile(run, []byte("#!/bin/sh\necho \"$@\" > \"$ANFS_FAKE_DIR/systemd-run.args\"\nwhile [ \"$1\" != -- ]; do shift; done; shift\nexec \"$@\"\n"), 0o755)
	r.m.SystemdRun = run
	r.marker("up")
	r.start()
	st := r.until(StateRunning, func(s State) bool { return s.Pid > 0 })
	deadline := time.Now().Add(5 * time.Second)
	for r.startsN() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := r.starts(); len(got) != 1 || got[0] != "anfs/coordinator "+strconv.Itoa(st.Pid) {
		t.Errorf("starts %q, pid %d", got, st.Pid)
	}
	b, _ := os.ReadFile(filepath.Join(r.fake, "systemd-run.args"))
	args := strings.Fields(string(b))
	if len(args) != 9 || strings.Join(args[:4], " ") != "--user --scope --quiet --collect" ||
		!strings.HasPrefix(args[4], "--unit=anfs-agent-abcde23456-coordinator-") || !strings.HasSuffix(args[4], ".scope") ||
		strings.Join(args[5:], " ") != "-- "+filepath.Join(r.fake, "agm")+" __exec anfs/coordinator" {
		t.Errorf("systemd-run %q", args)
	}
	if n := ScopeName(Agent{SpaceID: "abcde23456", Role: "coordinator"}, time.Unix(1766448000, 0)); n != "anfs-agent-abcde23456-coordinator-1766448000.scope" {
		t.Error(n)
	}
}

// A child of the agent's that outlives TERM (it ignores it) ends with its session: the group is
// killed when the agent ended, not left to run on
func TestDownKillsTheSession(t *testing.T) {
	r := newRig(t)
	r.mode("child")
	r.marker("up")
	r.start()
	st := r.until(StateRunning, func(s State) bool { return s.Pid > 0 })
	var child int
	deadline := time.Now().Add(5 * time.Second)
	for child == 0 && time.Now().Before(deadline) {
		b, _ := os.ReadFile(filepath.Join(r.fake, "child"))
		child, _ = strconv.Atoi(strings.TrimSpace(string(b)))
		time.Sleep(20 * time.Millisecond)
	}
	if child == 0 || gone(child) {
		t.Fatalf("no child (%d)", child)
	}
	r.unmark("up")
	r.marker("down")
	r.until(StateDown)
	r.waitGone(st.Pid)
	r.waitGone(child)
}
