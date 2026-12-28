package supervise

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/anfs-io/runtime/go/internal/harness"
)

// Landing (agents/04). A run whose rule has land: and whose harness exits 0 with commits is not
// completed at once: anfsd runs the rule's verify: in the job (run.working, data step=verify),
// then hands the run to the Lander, which requests the first step's approval (run.auth-required:
// the run holds no slot) and performs each step given (run.working, data step). The Lander ends
// the run through LandEnd: completed (every step done or skipped, data landed), canceled (a step
// refused, or agm session remove), failed (reason merge, install, push, expired). A failed verify:
// is run.failed reason=verify, then its outcome (outcome.go). While the
// harness has ended and the run is not, its record says working with a step, or auth-required;
// such a record is never adopted as a process.

// Lander is what takes a run over after its verify: passed (internal/land).
type Lander interface {
	Hand(r *Record) error
}

// complete: a run whose harness exited 0. Without land: (or no lander) it is completed as in
// 02b; else its verdict, and with commits and fixed verify:, then the hand-over; anything else
// is resolved (outcome.go).
func (s *Supervisor) complete(r *Record, exit *int) {
	if len(r.Land) == 0 || s.Lander == nil {
		s.end(r, Completed, "", "", exit, "")
		return
	}
	s.drainFinal(r)
	out := s.output(r)
	r.Summary = harness.Summary(r.Harness, out)
	r.Commits = s.commits(r)
	r.Usage = map[string]string{}
	harness.UsageOf(r.Harness, out).Data(r.Usage, r.Model)
	r.Exit = exit
	any := false
	for _, n := range r.Commits {
		any = any || n > 0
	}
	verdictOf(r, any)
	if !any || r.Verdict != VerdictFixed {
		// nothing to land, or the agent says it is not landed work: the outcome (outcome.go)
		s.resolve(r, exit, any)
		return
	}
	r.Step = "verify"
	s.save(r)
	s.emit(r, "run.working", map[string]string{"rule": r.Route, "job": r.Job, "step": "verify"})
	if ok, detail := s.verify(r); !ok {
		s.verifyFailed(r, exit, detail, false)
		return
	}
	if err := s.Lander.Hand(r); err != nil {
		s.end(r, Failed, "merge", "no request: "+err.Error(), exit, "")
	}
}

// VerifyLog is a run's verify: output.
func (s Store) VerifyLog(id string) string { return filepath.Join(s.RunDir(id), "verify.log") }

// verify runs the rule's verify: in the job, with the run's environment (the allow-list and the
// job's variables, nothing of the harness's), stdin /dev/null, in its own session, under the
// rule's timeout; its output in verify.log. ok, or why not (the exit and the last line).
func (s *Supervisor) verify(r *Record) (bool, string) {
	env, cwd, _, _, err := s.prepare(r)
	if err != nil {
		return false, "the job: " + err.Error()
	}
	if len(r.Verify) == 0 {
		return false, "no verify:"
	}
	log := s.Store.VerifyLog(r.ID)
	f, err := os.OpenFile(log, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return false, err.Error()
	}
	fmt.Fprintf(f, "$ %s\n", strings.Join(r.Verify, " "))
	prog, err := LookIn(getEnv(env, "PATH"), r.Verify[0])
	if err != nil {
		fmt.Fprintf(f, "%v\n", err)
		f.Close()
		return false, err.Error()
	}
	c := exec.Command(prog, r.Verify[1:]...)
	c.Args[0] = r.Verify[0]
	c.Dir, c.Env, c.Stdout, c.Stderr = cwd, env, f, f
	c.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := c.Start(); err != nil {
		fmt.Fprintf(f, "%v\n", err)
		f.Close()
		return false, err.Error()
	}
	s.Logf("run %s (%s): verify: %s", r.ID, r.Route, strings.Join(r.Verify, " "))
	done := make(chan int, 1)
	go func() {
		c.Wait()
		done <- exitCode(c.ProcessState)
	}()
	deadline := time.NewTimer(r.TimeoutDur())
	defer deadline.Stop()
	var code int
	why := ""
wait:
	for {
		select {
		case code = <-done:
			break wait
		case <-deadline.C:
			why = "timeout after " + r.Timeout
			syscall.Kill(-c.Process.Pid, syscall.SIGTERM)
			time.AfterFunc(s.Grace, func() { syscall.Kill(-c.Process.Pid, syscall.SIGKILL) })
		case <-s.ctx.Done():
			// anfsd stops: the check goes with it (the run fails verify at the next start)
			syscall.Kill(-c.Process.Pid, syscall.SIGTERM)
			time.AfterFunc(s.Grace, func() { syscall.Kill(-c.Process.Pid, syscall.SIGKILL) })
			<-done
			f.Close()
			return false, "interrupted: anfsd stopped while it ran"
		}
	}
	fmt.Fprintf(f, "exit %d\n", code)
	f.Close()
	if code == 0 && why == "" {
		return true, ""
	}
	if why == "" {
		why = "exit " + strconv.Itoa(code)
	}
	if l := lastLine(log, 2); l != "" {
		why += ": " + l
	}
	return false, why
}

// lastLine is a file's last non-empty line before the skip last lines (verify.log ends with
// "exit N")
func lastLine(path string, skip int) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		if t := strings.TrimSpace(sc.Text()); t != "" {
			lines = append(lines, t)
		}
	}
	if len(lines) < skip {
		return ""
	}
	return harness.Cut(lines[len(lines)-skip], 300)
}

// LookIn finds a program on a PATH value (a command's environment's, not anfsd's own).
func LookIn(path, prog string) (string, error) {
	if strings.Contains(prog, "/") {
		return prog, nil
	}
	for _, d := range filepath.SplitList(path) {
		if d == "" {
			continue
		}
		p := filepath.Join(d, prog)
		if st, err := os.Stat(p); err == nil && !st.IsDir() && st.Mode()&0o111 != 0 {
			return p, nil
		}
	}
	return "", fmt.Errorf("%s is not on the PATH", prog)
}

// --- what the lander does to a run --------------------------------------------------------------

func (s *Supervisor) landRecord(id string) (*Record, error) {
	r, err := s.Store.Load(id)
	if err != nil {
		return nil, err
	}
	if Ended(r.State) {
		return nil, fmt.Errorf("run %s has ended (%s)", id, r.State)
	}
	return r, nil
}

// LandWorking: the run's step is being performed (run.working, data step).
func (s *Supervisor) LandWorking(id, step string) error {
	r, err := s.landRecord(id)
	if err != nil {
		return err
	}
	r.State, r.Step = Working, step
	s.save(r)
	s.emit(r, "run.working", map[string]string{"rule": r.Route, "job": r.Job, "step": step})
	return nil
}

// LandWaiting: the run waits for the person on an approval (run.auth-required).
func (s *Supervisor) LandWaiting(id, step, approval string) error {
	r, err := s.landRecord(id)
	if err != nil {
		return err
	}
	r.State, r.Step = AuthRequired, step
	if !contains(r.Approvals, approval) {
		r.Approvals = append(r.Approvals, approval)
	}
	s.save(r)
	s.emit(r, "run."+AuthRequired, map[string]string{"rule": r.Route, "job": r.Job, "step": step, "approval": approval})
	s.Logf("run %s (%s): %s waits on approval %s", r.ID, r.Route, step, approval)
	return nil
}

// LandNote changes a landing run's record (its approvals, the steps landed or skipped).
func (s *Supervisor) LandNote(id string, f func(r *Record)) error {
	r, err := s.landRecord(id)
	if err != nil {
		return err
	}
	f(r)
	s.save(r)
	return nil
}

// LandEnd ends a landing run: completed (data: the harness's commits, summary and usage, and the
// steps landed and skipped), failed (reason, detail) or canceled (by, reason).
func (s *Supervisor) LandEnd(id, state, reason, detail, by string) error {
	r, err := s.landRecord(id)
	if err != nil {
		return err
	}
	if state != Completed && state != Failed && state != Canceled {
		return errors.New("a landing run ends completed, failed or canceled")
	}
	r.State, r.Reason, r.Detail, r.By, r.Ended, r.Step = state, reason, detail, by, now(), ""
	data := map[string]string{"rule": r.Route}
	if r.Job != "" {
		data["job"] = r.Job
	}
	for k, v := range r.Usage {
		data[k] = v
	}
	switch state {
	case Completed:
		data["commits"] = commitsString(r.Repos, r.Commits)
		data["summary"] = r.Summary
		if len(r.Landed) > 0 {
			data["landed"] = strings.Join(r.Landed, ",")
		}
		if len(r.Skipped) > 0 {
			data["skipped"] = strings.Join(r.Skipped, ",")
		}
		if r.Verdict != "" {
			data["verdict"] = r.Verdict
			data["verdict_reason"] = harness.Cut(r.VerdictReason, 300)
		}
	case Failed:
		data["reason"] = reason
		if detail != "" {
			data["detail"] = harness.Cut(detail, 500)
		}
		data["attempt"] = strconv.Itoa(r.Attempt)
	case Canceled:
		data["by"] = by
		if reason != "" {
			data["reason"] = reason
		}
	}
	s.save(r)
	s.emit(r, "run."+state, data)
	s.Logf("run %s (%s) %s%s", r.ID, r.Route, state, map[bool]string{true: " (" + reason + ")", false: ""}[reason != ""])
	s.mu.Lock()
	delete(s.unended, r.routeKey()+"|"+r.Event)
	s.mu.Unlock()
	return nil
}

func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

// --- unhandled work (04, 3a) --------------------------------------------------------------------

// ReleaseHeld takes the rule's run of the event held for its rate out of that hold (agm
// redispatch on a delayed event, agm message answer <id> redispatch): it is marked redispatched by by, so it
// skips the rate and stale, and enters its space's queue when that has room. The run's id, or ""
// when the rule holds no such run.
func (s *Supervisor) ReleaseHeld(spaceID, rule, eventID, by string) string {
	s.mu.Lock()
	var found *Record
	for _, r := range s.held[RouteKey(spaceID, rule)] {
		// held for the rate and not redispatched already: a run held for its queue waits for
		// the queue either way
		if r.Event == eventID && r.Held == "rate" && r.RedispatchBy == "" {
			found = r
			break
		}
	}
	if found != nil {
		found.RedispatchBy = by
		s.save(found)
	}
	s.mu.Unlock()
	if found == nil {
		return ""
	}
	s.signal()
	return found.ID
}

// Wake has the scheduler look again (a cancel marker written for a held run, agm message answer <id> dismiss).
func (s *Supervisor) Wake() { s.signal() }

// Cancel is agm session remove's request (anfs-1e99h Q7: a key on the bus, anfsd acts on it): the
// cancel marker, then by the run's state: one not started is canceled before it starts (the
// scheduler looks again); one working gets SIGTERM (its unit's every process, or its group) and
// SIGKILL after the grace if it is still working, and ends canceled; one whose harness ended
// (landing: a step, or an approval it waits on) is the lander's, which expires its approval when
// it next looks (landing true: the caller wakes it). What it did, for the answer.
func (s *Supervisor) Cancel(id, by string) (said string, landing bool) {
	if strings.ContainsAny(id, "/\\") || id == "" {
		return "no headless session " + id, false
	}
	r, err := s.Store.Load(id)
	if err != nil {
		return "no headless session " + id, false
	}
	if Ended(r.State) {
		return "already " + r.State, false
	}
	if _, ok := s.Store.Canceled(id); !ok {
		if err := os.WriteFile(filepath.Join(s.Store.RunDir(id), "cancel"), []byte(by+"\n"), 0o600); err != nil {
			return "not canceled: " + err.Error(), false
		}
	}
	switch {
	case r.State == AuthRequired || r.Step != "":
		return "canceled: its approval expires (agm message ls); a step being performed finishes first", true
	case r.State != Working || (r.Pgid <= 0 && r.Unit == ""):
		s.signal()
		return "canceled before it starts", false
	}
	s.Logf("run %s (%s): canceled by %s, SIGTERM to its %s", r.ID, r.Route, by, map[bool]string{true: "unit", false: "group"}[r.Unit != ""])
	s.killRun(r, syscall.SIGTERM)
	time.AfterFunc(s.Grace, func() {
		if now, err := s.Store.Load(id); err == nil && now.State == Working && now.Pgid == r.Pgid && now.Unit == r.Unit {
			s.Logf("run %s: still working %s after SIGTERM: SIGKILL", r.ID, s.Grace)
			s.killRun(r, syscall.SIGKILL)
		}
	})
	return fmt.Sprintf("stopping: SIGTERM, SIGKILL after %s (its job stays)", s.Grace), false
}
