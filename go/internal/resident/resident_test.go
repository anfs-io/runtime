package resident

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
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
// SIGTERM), exit (exit 3 at once) or spend (a spend line, then run)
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
esac
trap 'echo stopped; exit 0' TERM
while :; do sleep 0.05; done
`

type rig struct {
	t    *testing.T
	fake string
	dir  string
	m    *Manager
	ctx  context.Context
	stop context.CancelFunc
	mu   sync.Mutex
	logs []string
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
	r := &rig{t: t, fake: filepath.Join(base, "fake"), dir: filepath.Join(base, "state", "agents")}
	os.MkdirAll(r.fake, 0o700)
	os.WriteFile(filepath.Join(r.fake, "agm"), []byte(fakeAgm), 0o755)
	r.status(`[{"agent":"anfs/coordinator","status":"not started","space":"anfs","space_id":"abcde23456","role":"coordinator","definition":"anfs/coordinator","session":"interactive","harness":"claude","budget_usd":"","dir":"x"}]`)
	r.m = r.manager()
	t.Cleanup(r.kill)
	return r
}

func (r *rig) manager() *Manager {
	return &Manager{Agm: filepath.Join(r.fake, "agm"), Dir: r.dir, Tick: 30 * time.Millisecond, Grace: 2 * time.Second,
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

// the end of a test: anfsd stops, and the agents it left are killed
func (r *rig) kill() {
	if r.stop != nil {
		r.stop()
		r.m.Wait()
	}
	for _, l := range r.starts() {
		if _, pid, ok := strings.Cut(l, " "); ok {
			if n, err := strconv.Atoi(pid); err == nil {
				syscall.Kill(-n, syscall.SIGKILL)
			}
		}
	}
}

func (r *rig) agentDir() string { return filepath.Join(r.dir, "abcde23456", "coordinator") }

func (r *rig) marker(name string) {
	os.MkdirAll(r.agentDir(), 0o700)
	os.WriteFile(filepath.Join(r.agentDir(), name), []byte(name+" "+time.Now().UTC().Format(time.RFC3339Nano)+" by shell:t\n"), 0o600)
}

func (r *rig) unmark(name string) { os.Remove(filepath.Join(r.agentDir(), name)) }

func (r *rig) starts() []string {
	b, _ := os.ReadFile(filepath.Join(r.fake, "starts"))
	return strings.Fields(strings.ReplaceAll(strings.TrimSpace(string(b)), "\n", "\x00"))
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
	r.marker("down")
	r.unmark("up")
	r.until(StateDown)
	r.waitGone(st.Pid)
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
	r.m.Spaces([]*space.Space{space.Parse([]byte("id: abcde23456\ndispatcher: none\nagents: {coordinator: {agent: anfs/coordinator, run: always}}\n"), "anfs", "/sp", testEnv())})
	r.start()
	if st := r.until(StateOff); !strings.Contains(st.Reason, "dispatcher: none") {
		t.Error(st.Reason)
	}
	r.m.Spaces([]*space.Space{space.Parse([]byte("id: abcde23456\nagents: {coordinator: {agent: anfs/coordinator, run: forever}}\n"), "anfs", "/sp", testEnv())})
	if st := r.until(StateInvalid); !strings.Contains(st.Reason, "event or always") {
		t.Error(st.Reason)
	}
	r.m.Spaces([]*space.Space{space.Parse([]byte("id: abcde23456\nagents: {coordinator: {agent: anfs/coordinator, run: always}}\n"), "anfs", "/sp", testEnv())})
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
