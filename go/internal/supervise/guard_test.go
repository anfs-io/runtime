package supervise

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// the fake harness's result line with a cost
func (r *rig) cost(usd float64) {
	b, _ := json.Marshal(map[string]any{"type": "result", "subtype": "success", "num_turns": 1, "total_cost_usd": usd, "result": "done"})
	r.f.Touch("result-line", string(b)+"\n")
}

// stays: the run is still submitted (not started) after d
func (r *rig) stays(id string, d time.Duration) {
	r.t.Helper()
	time.Sleep(d)
	rc, err := r.sup.Store.Load(id)
	if err != nil || rc.State != Submitted {
		r.t.Fatalf("run %s: %+v, wanted it still submitted\nlog:\n%s", id, rc, r.logs)
	}
}

// a pause in memory (internal/kv's View on the bus is the daemon's)
type memPause struct {
	mu   sync.Mutex
	line string
}

func (m *memPause) Paused() string { m.mu.Lock(); defer m.mu.Unlock(); return m.line }
func (m *memPause) Pause(by, why string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.line = "since now by " + by + ": " + why
	return nil
}
func (m *memPause) set(line string) { m.mu.Lock(); m.line = line; m.mu.Unlock() }

// the pause: nothing starts while it holds, what is queued waits (not dropped); lifted and the
// scheduler woken (the view's OnChange), the run starts
func TestPauseHoldsRuns(t *testing.T) {
	r := newRig(t, 2)
	p := &memPause{line: "since now by person: looking at the spend"}
	r.sup.Pause = p
	r.start()
	rc := rec("r", "claude", "")
	r.submit(rc)
	r.stays(rc.ID, 400*time.Millisecond)
	if !strings.Contains(r.logs.String(), "dispatch paused (since now by person: looking at the spend): 1 runs wait") {
		t.Errorf("log:\n%s", r.logs)
	}
	p.set("")
	r.sup.Wake()
	r.waitState(rc.ID, Completed, 10*time.Second)
	if !strings.Contains(r.logs.String(), "dispatch resumed") {
		t.Errorf("log:\n%s", r.logs)
	}
}

// the breaker: BreakAfter failures in a row pause dispatch (the bus's pause, anfsd's own); the
// next run waits; a failed run with a budget and no figure from its harness is charged its
// allowance (estimated)
func TestBreakerPauses(t *testing.T) {
	r := newRig(t, 1)
	p := &memPause{}
	r.sup.Pause = p
	r.sup.BreakAfter = 2
	r.f.Mode("exit 3")
	r.start()
	var ids []string
	for i := 0; i < 2; i++ {
		rc := rec("r", "claude", "")
		rc.BudgetUSD = 0.25
		r.submit(rc)
		ids = append(ids, rc.ID)
		r.waitState(rc.ID, Failed, 10*time.Second)
	}
	if l := p.Paused(); !strings.Contains(l, "by anfsd: breaker: 2 runs failed in a row, the last "+ids[1]) {
		t.Fatalf("pause %q\nlog:\n%s", l, r.logs)
	}
	d, _ := r.sup.Store.Load(ids[0])
	if d.CostUSD != 0.25 || !d.CostEstimated {
		t.Errorf("charged %v estimated %v", d.CostUSD, d.CostEstimated)
	}
	third := rec("r", "claude", "")
	r.submit(third)
	r.stays(third.ID, 300*time.Millisecond)
	ev := strings.Join(r.events_("spent_usd", "spent_estimated"), "\n")
	if !strings.Contains(ev, "run.failed spent_usd=0.2500 spent_estimated=true") {
		t.Errorf("events:\n%s", ev)
	}
}

// the budget per event: runs of one event (a retry, a redispatch) share its budget_usd: the second
// gets what is left as --max-budget-usd, the third is rejected (budget)
func TestBudgetPerEvent(t *testing.T) {
	r := newRig(t, 1)
	r.cost(0.6)
	r.start()
	event := NewID()
	var ids []string
	for i := 0; i < 3; i++ {
		rc := rec("r", "claude", "")
		rc.Event, rc.BudgetUSD = event, 1
		r.submit(rc)
		ids = append(ids, rc.ID)
		r.waitState(rc.ID, Ended_, 10*time.Second)
	}
	starts := r.f.Starts()
	if len(starts) != 2 {
		t.Fatalf("%d starts, want 2", len(starts))
	}
	budgets := []string{}
	for _, s := range starts {
		for i, a := range s.Argv {
			if a == "--max-budget-usd" {
				budgets = append(budgets, s.Argv[i+1])
			}
		}
	}
	if strings.Join(budgets, " ") != "1 0.4" && strings.Join(budgets, " ") != "0.4 1" {
		t.Errorf("budgets %v", budgets)
	}
	d, _ := r.sup.Store.Load(ids[2])
	if d.State != Rejected || d.Reason != "budget" || !strings.Contains(d.Detail, "spent 1.20 USD of budget_usd 1.00") {
		t.Errorf("%+v", d)
	}
	if c, _ := r.sup.Store.Load(ids[0]); c.CostUSD != 0.6 || c.CostEstimated {
		t.Errorf("cost %v", c.CostUSD)
	}
}

// the daily ceiling: the last day's spend, what working runs hold and the next run's allowance
// stay under DailyUSD, else the run waits; the ledger is read back from the records at start
func TestDailyCeiling(t *testing.T) {
	r := newRig(t, 2)
	r.sup.DailyUSD = 1
	r.cost(0.5)
	r.start()
	first := rec("r", "claude", "")
	first.BudgetUSD = 0.5
	r.submit(first)
	r.waitState(first.ID, Completed, 10*time.Second)
	next := rec("r", "claude", "")
	next.BudgetUSD = 0.6
	r.submit(next)
	r.stays(next.ID, 300*time.Millisecond)
	if !strings.Contains(r.logs.String(), "dispatch waits: daily ceiling 1.00 USD: 0.50 spent in 24 h, 0.00 held by working runs, 0.60 for run "+next.ID) {
		t.Errorf("log:\n%s", r.logs)
	}
	day, held, ceiling := r.sup.Spend()
	if day != 0.5 || held != 0 || ceiling != 1 {
		t.Errorf("spend %v %v %v", day, held, ceiling)
	}
	// a supervisor started on the same records knows the spend
	r.cancel()
	r.sup.Wait()
	again := r.newSup(r.sup.Store.Dir, 2)
	again.DailyUSD = 1
	if err := again.Open(); err != nil {
		t.Fatal(err)
	}
	if day, _, _ := again.Spend(); day != 0.5 {
		t.Errorf("spend after a restart %v", day)
	}
}

// TRACEPARENT: the trigger's trace context reaches the run's environment (anfsd's own never does)
func TestTraceParentPassed(t *testing.T) {
	r := newRig(t, 1)
	r.sup.Env = append(r.sup.Env, "TRACEPARENT=00-ffffffffffffffffffffffffffffffff-ffffffffffffffff-01")
	r.start()
	rc := rec("r", "claude", "")
	rc.TraceParent, rc.TraceState = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "anfs=1"
	r.submit(rc)
	r.waitState(rc.ID, Completed, 10*time.Second)
	s := r.f.Starts()[0]
	if s.Env["TRACEPARENT"] != rc.TraceParent || s.Env["TRACESTATE"] != "anfs=1" {
		t.Errorf("env %v %v", s.Env["TRACEPARENT"], s.Env["TRACESTATE"])
	}
	plain := rec("r", "claude", "")
	r.submit(plain)
	r.waitState(plain.ID, Completed, 10*time.Second)
	for _, s := range r.f.Starts() {
		if strings.HasPrefix(s.Env["TRACEPARENT"], "00-ffff") {
			t.Errorf("anfsd's own TRACEPARENT reached a run")
		}
	}
}

// systemd units (ANFS_ANFSD_RUN_UNITS=systemd): the command line systemd-run gets
func TestUnitArgv(t *testing.T) {
	got := UnitArgv("systemd-run", "anfs-run-x.service", "/w/j", []string{"PATH=/bin", "ANFS_RUN=r1", "bad"}, "/r/out.log",
		2*time.Hour, 30*time.Second, []string{"/bin/sh", "-c", "w", "anfsd-run", "/r/exit", "claude", "-p"})
	want := "systemd-run --user --unit=anfs-run-x.service --collect --quiet --wait --service-type=exec --working-directory=/w/j " +
		"-p KillMode=control-group -p TimeoutStopSec=30 -p RuntimeMaxSec=7230 -p StandardInput=null " +
		"-p StandardOutput=append:/r/out.log -p StandardError=append:/r/out.log --setenv=PATH=/bin --setenv=ANFS_RUN=r1 " +
		"-- /bin/sh -c w anfsd-run /r/exit claude -p"
	if strings.Join(got, " ") != want {
		t.Errorf("\n got %s\nwant %s", strings.Join(got, " "), want)
	}
	if UnitName("01a1") != "anfs-run-01a1.service" {
		t.Error(UnitName("01a1"))
	}
	env := unitClientEnv([]string{"PATH=/bin", "XDG_RUNTIME_DIR=/run/user/1000", "GH_TOKEN=x", "DBUS_SESSION_BUS_ADDRESS=unix:path=/b"})
	if strings.Join(env, " ") != "PATH=/bin XDG_RUNTIME_DIR=/run/user/1000 DBUS_SESSION_BUS_ADDRESS=unix:path=/b" {
		t.Errorf("client env %v", env)
	}
}

// a run as a unit, through the fakes: the harness gets the run's environment (and only it) and
// its directory, its output lands in out.log, its exit is the run's; a timeout is systemctl kill
// on the unit, which ends every process of it
func TestRunAsUnit(t *testing.T) {
	r := newRig(t, 2)
	r.sup.Units = UnitsSystemd
	r.sup.SystemdRun, r.sup.Systemctl = filepath.Join(r.f.Bin, "systemd-run"), filepath.Join(r.f.Bin, "systemctl")
	r.sup.Env = append(r.sup.Env, "GH_TOKEN=secret")
	r.start()
	rc := rec("r", "claude", "")
	rc.SpaceDir = r.f.Home
	r.submit(rc)
	d := r.waitState(rc.ID, Completed, 10*time.Second)
	if d.Unit != "anfs-run-"+rc.ID+".service" {
		t.Errorf("unit %q", d.Unit)
	}
	s := r.f.Starts()[0]
	if _, has := s.Env["ANFS_AS"]; has || s.Env["GH_TOKEN"] != "" || s.Env["_FAKE_LOG"] != "" || !strings.HasSuffix(s.Cwd, "/home") {
		t.Errorf("env %v cwd %s", s.Env, s.Cwd)
	}
	out, _ := os.ReadFile(filepath.Join(r.sup.Store.RunDir(rc.ID), "out.log"))
	if !strings.Contains(string(out), `"type":"result"`) || d.Summary == "" {
		t.Errorf("out.log %s summary %q", out, d.Summary)
	}
	calls, _ := filepath.Glob(filepath.Join(r.f.Log, "systemd-run.*"))
	if len(calls) != 1 {
		t.Fatalf("systemd-run calls %v", calls)
	}
	argv, _ := os.ReadFile(calls[0])
	if !strings.Contains(string(argv), "--unit=anfs-run-"+rc.ID+".service\x00") || !strings.Contains(string(argv), "--setenv=ANFS_RUN="+rc.ID+"\x00") {
		t.Errorf("argv %q", argv)
	}
	// the exit status passes through
	r.f.Mode("exit 4")
	bad := rec("r", "claude", "")
	r.submit(bad)
	if d := r.waitState(bad.ID, Failed, 10*time.Second); d.Reason != "exit" || d.Exit == nil || *d.Exit != 4 {
		t.Errorf("%+v", d)
	}
	// a timeout: systemctl kill on the unit, the fake's child gone too
	r.f.Mode("child")
	slow := rec("r", "claude", "")
	slow.Timeout = "1s"
	r.submit(slow)
	child := pidOf(t, r.f, "child")
	if d := r.waitState(slow.ID, Failed, 10*time.Second); d.Reason != "timeout" {
		t.Errorf("%+v", d)
	}
	b, _ := os.ReadFile(filepath.Join(r.f.Log, "systemctl.log"))
	if !strings.Contains(string(b), "--user kill --kill-whom=all --signal=SIGTERM anfs-run-"+slow.ID+".service") {
		t.Errorf("systemctl: %s", b)
	}
	deadline := time.Now().Add(3 * time.Second)
	for alive(child) {
		if time.Now().After(deadline) {
			t.Fatal("the unit's child is alive")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// dispatch.json (anfs bus status's spend row): written at start and after a run is charged; the
// run's tool set reaches its command line (anfs-f03d)
func TestSpendFileAndTools(t *testing.T) {
	r := newRig(t, 1)
	r.sup.DailyUSD = 5
	r.sup.SpendFile = filepath.Join(t.TempDir(), "dispatch.json")
	r.cost(0.25)
	r.start()
	read := func() SpendState {
		var s SpendState
		b, err := os.ReadFile(r.sup.SpendFile)
		if err != nil || json.Unmarshal(b, &s) != nil {
			t.Fatalf("dispatch.json %q %v", b, err)
		}
		return s
	}
	if s := read(); s.DayUSD != 0 || s.CeilingUSD != 5 || s.At == "" {
		t.Errorf("at start %+v", s)
	}
	rc := rec("r", "claude", "")
	rc.BudgetUSD, rc.Tools = 1, []string{"Read", "Bash(agm job run:*)"}
	r.submit(rc)
	r.waitState(rc.ID, Completed, 10*time.Second)
	if s := read(); s.DayUSD != 0.25 || s.ReservedUSD != 0 || s.CeilingUSD != 5 {
		t.Errorf("after the run %+v", s)
	}
	a := strings.Join(r.f.Starts()[0].Argv, " ")
	if !strings.Contains(a, " --tools Read,Bash --allowedTools Bash(agm job run:*) ") || strings.Contains(a, "dontAsk") {
		t.Errorf("argv %s", a)
	}
}
