// Package resident is anfsd's supervision of a space's long-running agents (anfs-1msga): the
// agm.agents entries with run: always (the entry's or its definition's), which agm declares and
// anfsd keeps running. agm owns what an agent is; anfsd only starts, watches and stops it.
//
// The contract with agm (the kernel's packages/agm) is a directory per agent in anfsd's state,
// $ANFSD_STATE_HOME/agents/<space id>/<role>/:
//
//   - up and down, agm's markers (agm up, agm down): one line, "up <time> by <who>". The agent
//     runs while up is there and down is not; nothing starts without agm up (consent). An up
//     line anfsd has not acted on yet starts a crashed agent afresh.
//   - state.json, anfsd's: state (running, backoff, crashed, budget, paused, down, off, invalid),
//     pid and its start, restarts, reason, spent_usd (24 h), since, started, updated. agm status
//     reads it.
//   - agent.json and session.env, agm's (agm __exec writes them); spend.jsonl, the harness
//     adapter's ({"time":"<UTC>","usd":0.12} a line); out.log, the process's output (anfsd's).
//
// Which agents there are is agm's answer: `agm status --json` (ANFSD_AGM), read at start and on
// each reload (SIGHUP: agm up and down send one). Each is `agm __exec <space>/<role>` in a session
// of its own (setsid), its environment anfsd's allow-list (supervise.RunEnv) plus AGM_AGENT_DIR,
// ANFS_AS, ANFS_ACTOR=agent:<role> and ANFS_SPACE_ID; never ANFS_RUN (an agent is not a run).
//
// On a tick (ANFSD_AGENTS_TICK) each agent is held to: anfsd's switch (ANFSD_AGENTS=off) and its
// space's anfsd.dispatcher: none (off); the pause flag (paused: stopped while dispatch is paused); its
// budget_usd over the last 24 h of spend.jsonl, and the machine's daily ceiling, which counts that
// spend too (budget). One that ends is started again after a backoff; CrashAfter ends within
// CrashWindow leave it crashed until agm up again. anfsd stopping leaves the agents running: its
// next start adopts each whose pid still runs (and started when state.json says). On Linux each
// agent runs in a transient scope of its own (systemd-run --user --scope: anfs-agent-<space
// id>-<role>-<epoch>.scope), outside anfsd.service's control group, so no stop or restart of the
// unit, whatever its KillMode, reaches it.
//
// What happens to an agent is an agent.* event in its space (subject the role, actor anfsd; the
// registry's "Long-running agents"): started, restarted, adopted, stopped, budget-exceeded,
// failed (crashed), and waiting, read from session.json, which agm __exec writes from the session
// host's status ({"status":"blocked","reason":"permission"}).
package resident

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
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// States of an agent (state.json's state; agm status shows them).
const (
	StateRunning = "running"
	StateBackoff = "backoff"
	StateCrashed = "crashed"
	StateBudget  = "budget"
	StatePaused  = "paused"
	StateDown    = "down"
	StateOff     = "off"
	StateInvalid = "invalid"
)

// Defaults of the supervision.
const (
	DefaultTick        = 10 * time.Second
	DefaultGrace       = 10 * time.Second
	DefaultCrashAfter  = 5
	DefaultCrashWindow = 10 * time.Minute
	SpendWindow        = 24 * time.Hour
)

// Agent is one long-running agent, as agm status --json says it.
type Agent struct {
	Space      string  // the space's wsm path (anfs)
	SpaceID    string  // its id
	Role       string  // the agm.agents key
	Definition string  // the agent definition (<org>/<name>), "" none
	Harness    string  // agm's harness name
	Session    string  // interactive or headless
	BudgetUSD  float64 // 0: none
}

// Key is the agent's identity: <space id>/<role>.
func (a Agent) Key() string { return a.SpaceID + "/" + a.Role }

// State is state.json.
type State struct {
	State     string   `json:"state"`
	Pid       int      `json:"pid,omitempty"`
	PidStart  string   `json:"pid_start,omitempty"`
	Restarts  int      `json:"restarts"`
	Reason    string   `json:"reason,omitempty"`
	Exit      *int     `json:"exit,omitempty"` // the last end's exit code
	SpentUSD  float64  `json:"spent_usd"`
	BudgetUSD float64  `json:"budget_usd,omitempty"`
	Since     string   `json:"since,omitempty"`   // in this state since
	Started   string   `json:"started,omitempty"` // the process's start
	Next      string   `json:"next,omitempty"`    // backoff: when it starts again
	Up        string   `json:"up,omitempty"`      // the up line acted on
	Ends      []string `json:"ends,omitempty"`    // its ends within the crash window
	Session   string   `json:"session,omitempty"` // the session host's last status (session.json)
	Waiting   string   `json:"waiting,omitempty"` // blocked: on what (the host's reason)
	Updated   string   `json:"updated"`
	Space     string   `json:"space,omitempty"`
	Role      string   `json:"role,omitempty"`
}

// Manager supervises the long-running agents.
type Manager struct {
	Agm  string // the agm program (ANFSD_AGM)
	Dir  string // $ANFSD_STATE_HOME/agents
	Env  []string
	Tick time.Duration
	// Grace is the wait between SIGTERM and SIGKILL when an agent is stopped
	Grace time.Duration
	// Off is why none runs ("" they do): ANFSD_AGENTS=off
	Off string
	// Paused is the pause flag's line ("" not paused); DayOver why the machine's daily ceiling is
	// reached ("" it is not). Either may be nil
	Paused  func() string
	DayOver func() string
	Logf    func(string, ...any)
	// CrashAfter ends within CrashWindow: crashed; Backoff is the wait before a start after n ends
	// in the window
	CrashAfter  int
	CrashWindow time.Duration
	Backoff     func(n int) time.Duration
	// Discover lists the agents (nil: agm status --json)
	Discover func(ctx context.Context) ([]Agent, error)
	Now      func() time.Time
	// Events is the event log's directory, where the agent.* events go ("" none)
	Events string
	// SystemdRun, when set, starts each agent in a scope of its own (see SystemdRun)
	SystemdRun string

	reload chan struct{}
	wg     sync.WaitGroup
	ctx    context.Context

	// the loop's own (no lock: one goroutine)
	agents map[string]Agent
	states map[string]*State
	procs  map[string]*proc

	spacesMu sync.Mutex
	loaded   map[string]*space.Space // by id, as the dispatcher last loaded them

	spendMu sync.Mutex
	spend   map[string][]spendLine // per agent, the last 24 h
}

type spendLine struct {
	at  time.Time
	usd float64
}

type proc struct {
	pid      int
	start    string
	done     chan struct{} // closed when it ended (started here)
	exit     int
	adopted  bool
	stopping bool
}

func (m *Manager) logf(f string, a ...any) {
	if m.Logf != nil {
		m.Logf(f, a...)
	}
}

func (m *Manager) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// Reload has the agents listed again (SIGHUP; agm up and down).
func (m *Manager) Reload() {
	select {
	case m.reload <- struct{}{}:
	default:
	}
}

// Spaces is what the dispatcher loaded: a space's anfsd.dispatcher: none and an invalid role reach its
// agents at the next look.
func (m *Manager) Spaces(s []*space.Space) {
	by := map[string]*space.Space{}
	for _, sp := range s {
		if sp.ID != "" {
			by[sp.ID] = sp
		}
	}
	m.spacesMu.Lock()
	m.loaded = by
	m.spacesMu.Unlock()
}

// SpentSince is what the agents spent since t (counted in the daily ceiling with the runs').
func (m *Manager) SpentSince(t time.Time) float64 {
	m.spendMu.Lock()
	defer m.spendMu.Unlock()
	var sum float64
	for _, ls := range m.spend {
		for _, l := range ls {
			if !l.at.Before(t) {
				sum += l.usd
			}
		}
	}
	return sum
}

// Start adopts the agents still running from anfsd's last run and supervises until ctx ends; the
// agents are left running then (the next start adopts them).
func (m *Manager) Start(ctx context.Context) {
	if m.Tick <= 0 {
		m.Tick = DefaultTick
	}
	if m.Grace <= 0 {
		m.Grace = DefaultGrace
	}
	if m.CrashAfter <= 0 {
		m.CrashAfter = DefaultCrashAfter
	}
	if m.CrashWindow <= 0 {
		m.CrashWindow = DefaultCrashWindow
	}
	if m.Backoff == nil {
		m.Backoff = Backoff
	}
	if m.Discover == nil {
		m.Discover = m.agmStatus
	}
	m.ctx = ctx
	m.reload = make(chan struct{}, 1)
	m.agents, m.states, m.procs = map[string]Agent{}, map[string]*State{}, map[string]*proc{}
	m.spend = map[string][]spendLine{}
	m.adopt()
	if m.Off != "" {
		m.logf("agents: off (%s)", m.Off)
	}
	if m.SystemdRun != "" {
		m.logf("agents: each in a scope of its own (%s --user --scope)", m.SystemdRun)
	}
	m.wg.Add(1)
	go m.loop()
}

// Wait waits for the loop to end (after ctx).
func (m *Manager) Wait() { m.wg.Wait() }

// Backoff is the default wait before a start after n ends in the crash window: 2 s, 4, 8, ...,
// at most a minute.
func Backoff(n int) time.Duration {
	if n < 1 {
		return 0
	}
	d := time.Second << min(n, 6)
	return min(d, time.Minute)
}

func (m *Manager) loop() {
	defer m.wg.Done()
	t := time.NewTicker(m.Tick)
	defer t.Stop()
	m.discover()
	m.step()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.reload:
			m.discover()
		case <-t.C:
		}
		m.step()
	}
}

// discover lists the agents again; when agm cannot say, the last list stays
func (m *Manager) discover() {
	ctx, cancel := context.WithTimeout(m.ctx, time.Minute)
	defer cancel()
	list, err := m.Discover(ctx)
	if err != nil {
		m.logf("agents: not listed (%v): the last list stays", err)
		return
	}
	next := map[string]Agent{}
	for _, a := range list {
		if a.SpaceID == "" || a.Role == "" {
			continue
		}
		next[a.Key()] = a
	}
	for k, a := range m.agents {
		if _, ok := next[k]; !ok {
			m.logf("agents: %s/%s is no longer declared: stopped", a.Space, a.Role)
			m.halt(k, a, StateOff, "no longer declared (agm.agents ... run: always)", "undeclared")
		}
	}
	m.agents = next
}

// step holds each agent to its wishes and limits
func (m *Manager) step() {
	keys := make([]string, 0, len(m.agents))
	for k := range m.agents {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	// adopted processes of agents no longer listed are still watched until they end
	for k, p := range m.procs {
		if _, ok := m.agents[k]; !ok && m.ended(p) {
			reap(p)
			delete(m.procs, k)
		}
	}
	for _, k := range keys {
		m.stepOne(k, m.agents[k])
	}
}

func (m *Manager) dir(a Agent) string { return filepath.Join(m.Dir, a.SpaceID, a.Role) }

func (m *Manager) state(k string, a Agent) *State {
	if st := m.states[k]; st != nil {
		return st
	}
	st := &State{}
	if b, err := os.ReadFile(filepath.Join(m.dir(a), "state.json")); err == nil {
		_ = json.Unmarshal(b, st)
	}
	m.states[k] = st
	return st
}

func (m *Manager) stepOne(k string, a Agent) {
	d := m.dir(a)
	st := m.state(k, a)
	now := m.now()
	// what it spent (24 h)
	spent := m.readSpend(k, filepath.Join(d, "spend.jsonl"), now)
	st.SpentUSD, st.BudgetUSD = round4(spent), a.BudgetUSD
	// an end since the last look (not one anfsd asked for)
	if p := m.procs[k]; p != nil && m.ended(p) {
		delete(m.procs, k)
		if !p.stopping {
			reap(p)
			m.ends(k, a, st, p, now)
		}
	}
	up, hasUp := marker(filepath.Join(d, "up"))
	down, hasDown := marker(filepath.Join(d, "down"))
	if hasUp && up != st.Up {
		// agm up (again): a crashed agent starts afresh
		st.Up, st.Ends, st.Restarts, st.Next = up, nil, 0, ""
		if st.State == StateCrashed {
			st.State = ""
		}
	}
	m.spacesMu.Lock()
	sp := m.loaded[a.SpaceID]
	m.spacesMu.Unlock()
	var role *space.Role
	if sp != nil {
		role = sp.Roles[a.Role]
	}
	switch {
	case hasDown || !hasUp:
		if m.stop(k) {
			m.emit(a, "agent.stopped", map[string]string{"reason": "down", "by": by(down)})
		}
		if hasDown || st.State != "" {
			m.set(k, a, StateDown, "")
		}
	case sp != nil && sp.Err != nil:
		m.halt(k, a, StateInvalid, "space.yml: "+sp.Err.Error(), "invalid")
	case role != nil && role.Err() != nil:
		m.halt(k, a, StateInvalid, role.Err().Error(), "invalid")
	case m.Off != "":
		m.halt(k, a, StateOff, m.Off, "off")
	case sp != nil && sp.Dispatcher == space.DispatcherNone:
		m.halt(k, a, StateOff, "the space's anfsd.dispatcher: none", "off")
	case m.Paused != nil && m.Paused() != "":
		m.halt(k, a, StatePaused, "dispatch is paused ("+m.Paused()+"): agm resume", "paused")
	case a.BudgetUSD > 0 && spent >= a.BudgetUSD-0.005:
		m.overBudget(k, a, st, "agent", spent, fmt.Sprintf("budget_usd %.2f spent in 24 h (%.2f): it starts as older spend leaves the window", a.BudgetUSD, spent))
	case m.DayOver != nil && m.DayOver() != "":
		m.overBudget(k, a, st, "daily", spent, m.DayOver())
	case st.State == StateCrashed:
		m.set(k, a, StateCrashed, st.Reason)
	case m.procs[k] != nil && !m.procs[k].stopping:
		m.watch(a, st)
		m.set(k, a, StateRunning, "")
	case m.procs[k] != nil:
		// stopping (a limit that has passed since): it starts again once it ended
		m.set(k, a, st.State, st.Reason)
	default:
		if next, err := time.Parse(time.RFC3339, st.Next); err == nil && now.Before(next) {
			m.set(k, a, StateBackoff, st.Reason)
			return
		}
		// a start after an end it did not ask for (backoff) is a restart; after a wish or a limit, a start
		again, exit := st.State == StateBackoff, st.Exit
		if err := m.start(k, a, st); err != nil {
			st.Ends = append(st.Ends, stamp(now))
			m.backoff(k, a, st, now, "not started: "+err.Error())
			return
		}
		pid := strconv.Itoa(m.procs[k].pid)
		if again {
			d := map[string]string{"pid": pid, "session": a.Session, "restarts": strconv.Itoa(st.Restarts)}
			if exit != nil {
				d["exit"] = strconv.Itoa(*exit)
			}
			m.emit(a, "agent.restarted", d)
		} else {
			m.emit(a, "agent.started", map[string]string{"pid": pid, "session": a.Session, "by": by(up)})
		}
		m.set(k, a, StateRunning, "")
	}
}

// halt stops an agent for a wish or a limit, and records why: agent.stopped (reason: why) when
// it was running
func (m *Manager) halt(k string, a Agent, state, reason, why string) {
	if m.stop(k) {
		m.emit(a, "agent.stopped", map[string]string{"reason": why, "detail": reason})
	}
	m.set(k, a, state, reason)
}

// overBudget stops an agent over its budget or the machine's daily ceiling (limit: agent, daily):
// agent.budget-exceeded once, as it enters the state
func (m *Manager) overBudget(k string, a Agent, st *State, limit string, spent float64, reason string) {
	was := st.State
	m.stop(k)
	if was != StateBudget {
		d := map[string]string{"limit": limit, "spent_usd": strconv.FormatFloat(round4(spent), 'f', -1, 64), "detail": reason}
		if a.BudgetUSD > 0 {
			d["budget_usd"] = strconv.FormatFloat(a.BudgetUSD, 'f', -1, 64)
		}
		m.emit(a, "agent.budget-exceeded", d)
	}
	m.set(k, a, StateBudget, reason)
}

// watch reads session.json (agm __exec's: the session host's last status) for a running agent:
// agent.waiting as it turns blocked, or its reason changes
func (m *Manager) watch(a Agent, st *State) {
	var s struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	b, err := os.ReadFile(filepath.Join(m.dir(a), "session.json"))
	if err != nil || json.Unmarshal(b, &s) != nil {
		return
	}
	if s.Status == "blocked" && (st.Session != "blocked" || st.Waiting != s.Reason) {
		m.logf("agents: %s/%s waiting on the person (%s)", a.Space, a.Role, or(s.Reason, "blocked"))
		m.emit(a, "agent.waiting", map[string]string{"reason": s.Reason, "session": a.Session})
	}
	st.Session, st.Waiting = s.Status, ""
	if s.Status == "blocked" {
		st.Waiting = s.Reason
	}
}

// emit writes an agent.* event into the agent's space: subject the role, actor anfsd
func (m *Manager) emit(a Agent, typ string, data map[string]string) {
	if m.Events == "" || a.SpaceID == "" {
		return
	}
	d := map[string]string{}
	for k, v := range map[string]string{"definition": a.Definition, "harness": a.Harness} {
		if v != "" {
			d[k] = v
		}
	}
	for k, v := range data {
		if v != "" {
			d[k] = v
		}
	}
	if _, err := cloudevent.Append(m.Events, cloudevent.New{Scope: a.SpaceID, Type: typ, Subject: a.Role, Actor: "anfsd", SpacePath: a.Space, Data: d}); err != nil {
		m.logf("agents: %s/%s: %s not recorded: %v", a.Space, a.Role, typ, err)
	}
}

// by is who an up or down line names ("up <time> by <who>")
func by(line string) string {
	_, who, _ := strings.Cut(line, " by ")
	return strings.TrimSpace(who)
}

func or(s, dflt string) string {
	if s == "" {
		return dflt
	}
	return s
}

// ends records an end it did not ask for: a backoff, or crashed after CrashAfter in the window
func (m *Manager) ends(k string, a Agent, st *State, p *proc, now time.Time) {
	st.Ends = append(st.Ends, stamp(now))
	why := "ended"
	if !p.adopted {
		code := p.exit
		st.Exit = &code
		why = fmt.Sprintf("ended (exit %d)", code)
	}
	m.logf("agents: %s/%s %s", a.Space, a.Role, why)
	m.backoff(k, a, st, now, why)
}

func (m *Manager) backoff(k string, a Agent, st *State, now time.Time, why string) {
	var keep []string
	for _, e := range st.Ends {
		if t, err := time.Parse(time.RFC3339, e); err == nil && now.Sub(t) < m.CrashWindow {
			keep = append(keep, e)
		}
	}
	st.Ends = keep
	if len(keep) >= m.CrashAfter {
		st.Next = ""
		m.logf("agents: %s/%s crashed: %d ends in %s (agm up %s starts it again)", a.Space, a.Role, len(keep), m.CrashWindow, a.Space)
		d := map[string]string{"reason": "crashed", "ends": strconv.Itoa(len(keep)), "window": m.CrashWindow.String(), "detail": why}
		if st.Exit != nil {
			d["exit"] = strconv.Itoa(*st.Exit)
		}
		m.emit(a, "agent.failed", d)
		m.set(k, a, StateCrashed, fmt.Sprintf("%s; %d ends in %s: agm up starts it again", why, len(keep), m.CrashWindow))
		return
	}
	st.Next = stamp(now.Add(m.Backoff(len(keep))))
	m.set(k, a, StateBackoff, why+"; starts again at "+st.Next)
}

// set writes state.json when the state or its reason changed (and keeps updated fresh)
func (m *Manager) set(k string, a Agent, state, reason string) {
	st := m.states[k]
	if st == nil {
		st = m.state(k, a)
	}
	now := m.now()
	if st.State != state {
		st.Since = stamp(now)
	}
	st.State, st.Reason = state, reason
	st.Space, st.Role = a.Space, a.Role
	if p := m.procs[k]; p != nil {
		st.Pid, st.PidStart = p.pid, p.start
	} else {
		st.Pid, st.PidStart, st.Started, st.Session, st.Waiting = 0, "", "", "", ""
	}
	if state != StateBackoff {
		st.Next = ""
	}
	st.Updated = stamp(now)
	d := m.dir(a)
	if err := os.MkdirAll(d, 0o700); err != nil {
		m.logf("agents: %s: %v", d, err)
		return
	}
	b, _ := json.MarshalIndent(st, "", "  ")
	tmp := filepath.Join(d, "state.json.tmp")
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err == nil {
		if err := os.Rename(tmp, filepath.Join(d, "state.json")); err != nil {
			m.logf("agents: %s: %v", d, err)
		}
	}
}

// start runs agm __exec <space>/<role> in a session of its own, its output appended to out.log
func (m *Manager) start(k string, a Agent, st *State) error {
	d := m.dir(a)
	if err := os.MkdirAll(d, 0o700); err != nil {
		return err
	}
	out, err := os.OpenFile(filepath.Join(d, "out.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer out.Close()
	// a session status of the agent's last process is not this one's
	os.Remove(filepath.Join(d, "session.json"))
	argv := []string{m.Agm, "__exec", a.Space + "/" + a.Role}
	if m.SystemdRun != "" {
		// systemd-run --scope execs the command itself: the pid is the agent's
		argv = append([]string{m.SystemdRun, "--user", "--scope", "--quiet", "--collect",
			"--unit=" + ScopeName(a, m.now()), "--"}, argv...)
	}
	c := exec.Command(argv[0], argv[1:]...)
	c.Dir = d
	c.Stdout, c.Stderr = out, out
	c.Env = append(supervise.RunEnv(m.Env, a.Harness),
		"AGM_AGENT_DIR="+d, "ANFS_AS="+a.Space+"/"+a.Role, "ANFS_ACTOR=agent:"+a.Role, "ANFS_SPACE_ID="+a.SpaceID)
	c.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := c.Start(); err != nil {
		return err
	}
	p := &proc{pid: c.Process.Pid, done: make(chan struct{})}
	p.start = psStart(p.pid)
	go func() {
		err := c.Wait()
		p.exit = exitCode(c.ProcessState, err)
		close(p.done)
	}()
	m.procs[k] = p
	if st.Started != "" || len(st.Ends) > 0 {
		st.Restarts++
	}
	st.Started = stamp(m.now())
	m.logf("agents: %s/%s started (pid %d, %s)", a.Space, a.Role, p.pid, a.Session)
	return nil
}

// stop asks the agent's process to end (SIGTERM to its session, SIGKILL after Grace); true when
// it was running and is asked now
func (m *Manager) stop(k string) bool {
	p := m.procs[k]
	if p == nil || p.stopping {
		return false
	}
	if m.ended(p) {
		delete(m.procs, k)
		return false
	}
	p.stopping = true
	_ = syscall.Kill(-p.pid, syscall.SIGTERM)
	m.logf("agents: %s stopping (pid %d)", k, p.pid)
	grace := m.Grace
	go func() {
		t := time.NewTimer(grace)
		defer t.Stop()
		select {
		case <-p.done:
			// its session's other processes (a child that outlived TERM) end with it
			reap(p)
		case <-t.C:
			if p.adopted && !alive(p) {
				reap(p)
				return
			}
			_ = syscall.Kill(-p.pid, syscall.SIGKILL)
		}
	}()
	return true
}

// reap kills what is left of an ended agent's session (its process group, the agent's pid: setsid
// made it the leader): a child that outlived it would otherwise run on, reparented to init. While
// a process is in that group the kernel gives its id to no new process, so the group is the
// agent's own
func reap(p *proc) {
	if syscall.Kill(-p.pid, 0) == nil {
		_ = syscall.Kill(-p.pid, syscall.SIGKILL)
	}
}

// ended says whether p has ended (its Wait returned; adopted: its pid gone or another's)
func (m *Manager) ended(p *proc) bool {
	if p.adopted {
		return !alive(p)
	}
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func alive(p *proc) bool {
	if syscall.Kill(p.pid, 0) != nil {
		return false
	}
	return p.start == "" || psStart(p.pid) == p.start
}

// adopt takes on the agents still running from anfsd's last run (their state.json's pid, still
// the process that started then)
func (m *Manager) adopt() {
	files, _ := filepath.Glob(filepath.Join(m.Dir, "*", "*", "state.json"))
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		var st State
		if json.Unmarshal(b, &st) != nil || st.Pid <= 0 || st.PidStart == "" {
			continue
		}
		p := &proc{pid: st.Pid, start: st.PidStart, adopted: true}
		if !alive(p) {
			continue
		}
		role := filepath.Base(filepath.Dir(f))
		sid := filepath.Base(filepath.Dir(filepath.Dir(f)))
		k := sid + "/" + role
		m.procs[k] = p
		m.logf("agents: %s adopted (pid %d)", k, p.pid)
		m.emit(Agent{Space: st.Space, SpaceID: sid, Role: role}, "agent.adopted", map[string]string{"pid": strconv.Itoa(p.pid)})
	}
}

// ScopeName is an agent's transient scope (Linux): anfs-agent-<space id>-<role>-<epoch>.scope,
// the start's time keeping it new while a daemon the last one left (a session host's server)
// keeps that scope alive
func ScopeName(a Agent, at time.Time) string {
	return "anfs-agent-" + a.SpaceID + "-" + a.Role + "-" + strconv.FormatInt(at.Unix(), 10) + ".scope"
}

// SystemdRun is the systemd-run that gives each agent a scope of its own: on Linux, with
// systemd-run on PATH and this user's manager running ($XDG_RUNTIME_DIR/systemd/private); else
// "" (macOS: launchd stops anfsd's process group only, and an agent has a session of its own)
func SystemdRun() string {
	if runtime.GOOS != "linux" {
		return ""
	}
	rt := os.Getenv("XDG_RUNTIME_DIR")
	if rt == "" {
		return ""
	}
	if _, err := os.Stat(filepath.Join(rt, "systemd", "private")); err != nil {
		return ""
	}
	p, err := exec.LookPath("systemd-run")
	if err != nil {
		return ""
	}
	return p
}

// readSpend reads the agent's spend.jsonl: the last 24 h, kept for SpentSince; their sum
func (m *Manager) readSpend(k, file string, now time.Time) float64 {
	cut := now.Add(-SpendWindow)
	var ls []spendLine
	var sum float64
	if f, err := os.Open(file); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		for sc.Scan() {
			var e struct {
				Time string  `json:"time"`
				USD  float64 `json:"usd"`
			}
			if json.Unmarshal(sc.Bytes(), &e) != nil || e.USD <= 0 {
				continue
			}
			t, err := time.Parse(time.RFC3339, e.Time)
			if err != nil || t.Before(cut) {
				continue
			}
			ls = append(ls, spendLine{at: t, usd: e.USD})
			sum += e.USD
		}
		f.Close()
	}
	m.spendMu.Lock()
	m.spend[k] = ls
	m.spendMu.Unlock()
	return sum
}

// marker is a marker file's first line, and whether it is there
func marker(f string) (string, bool) {
	b, err := os.ReadFile(f)
	if err != nil {
		return "", false
	}
	line, _, _ := strings.Cut(string(b), "\n")
	return strings.TrimSpace(line), true
}

// agmStatus is `agm status --json`: the long-running agents of the installed spaces
func (m *Manager) agmStatus(ctx context.Context) ([]Agent, error) {
	c := exec.CommandContext(ctx, m.Agm, "status", "--json")
	c.Env = m.Env
	var stderr bytes.Buffer
	c.Stderr = &stderr
	out, err := c.Output()
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return nil, fmt.Errorf("%s status --json: %s", m.Agm, msg)
	}
	return ParseStatus(out)
}

// ParseStatus reads agm status --json's rows.
func ParseStatus(b []byte) ([]Agent, error) {
	var rows []map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(b), &rows); err != nil {
		return nil, fmt.Errorf("agm status --json: %v", err)
	}
	str := func(r map[string]any, k string) string {
		switch v := r[k].(type) {
		case string:
			return v
		case float64:
			return strconv.FormatFloat(v, 'f', -1, 64)
		}
		return ""
	}
	var out []Agent
	for _, r := range rows {
		a := Agent{Space: str(r, "space"), SpaceID: str(r, "space_id"), Role: str(r, "role"), Definition: str(r, "definition"),
			Harness: str(r, "harness"), Session: str(r, "session")}
		if v := str(r, "budget_usd"); v != "" && v != "-" {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return nil, fmt.Errorf("agm status --json: %s/%s: budget_usd %q", a.Space, a.Role, v)
			}
			a.BudgetUSD = f
		}
		if a.Space == "" || a.SpaceID == "" || a.Role == "" {
			return nil, errors.New("agm status --json: a row without space, space_id or role")
		}
		out = append(out, a)
	}
	return out, nil
}

func psStart(pid int) string {
	b, err := exec.Command("ps", "-o", "lstart=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return ""
	}
	return strings.Join(strings.Fields(string(b)), " ")
}

func exitCode(ps *os.ProcessState, err error) int {
	if ps == nil {
		if err != nil {
			return -1
		}
		return 0
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return ps.ExitCode()
}

func round4(f float64) float64 { return float64(int64(f*10000+0.5)) / 10000 }
