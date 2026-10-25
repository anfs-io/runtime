package supervise

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/anfs-io/runtime/go/internal/harness"
)

// Outcomes (agents/04 outcomes, dev-speed decision 5): the inbox gets only what needs the
// person; everything else resolves itself and leaves a notice, run.resolved (data outcome:
// redispatched, closed or inbox; verdict, reason, report, next), which the coordinator wakes on
// and the notify sink pops. For a run of a rule with land: whose harness exited 0:
//
//	fixed (commits)        verify:, then the approvals (as before)
//	verify: failed         the first time: redispatched once by anfsd itself, the failing output's
//	                       tail in the new run's prompt (the job and its commits reused); again
//	                       (the report had its automatic one): the inbox
//	already-fixed          anfs report close <id> --reason (with --commit when the reason names
//	not-a-bug              one in a source of the job); a close that fails: the inbox
//	needs-decision         the inbox, with the agent's reason
//
// With commits and a verdict other than fixed, or fixed with none, the run's word and its work
// disagree: the inbox. No verdict line: fixed with commits, needs-decision without.

// RedispatchFunc asks the dispatcher for a run of the event after all (the rule named, by, the
// note appended to the prompt; the event handled already): the new run's id, or why not.
type RedispatchFunc func(eventLine []byte, rule, by, note string) (string, error)

// AutoBy is who an automatic redispatch is by (its record's redispatch_by): one per rule and
// event, ever.
const AutoBy = "anfsd"

// verifyTail is how much of verify.log a redispatch's prompt carries
const verifyTail = 40

// verdictOf sets the record's verdict from its summary and its commits
func verdictOf(r *Record, any bool) {
	v, why := ParseVerdict(r.Summary)
	switch {
	case v != "":
		r.Verdict, r.VerdictReason = v, why
	case any:
		r.Verdict, r.VerdictReason = VerdictFixed, "no VERDICT line: it committed"
	default:
		r.Verdict, r.VerdictReason = VerdictNeedsDecision, "no VERDICT line and no commits"
	}
}

// resolve: a landing run's harness ended with no commits, or with a verdict that is not fixed;
// the run ends completed, its outcome closed or inbox
func (s *Supervisor) resolve(r *Record, exit *int, any bool) {
	switch {
	case any && r.Verdict != VerdictFixed:
		s.toInbox(r, exit, r.Verdict+" with commits on the job: "+r.VerdictReason)
	case !any && r.Verdict == VerdictFixed:
		s.toInbox(r, exit, "fixed with no commits: "+r.VerdictReason)
	case r.Verdict == VerdictAlreadyFixed || r.Verdict == VerdictNotABug:
		if !strings.HasPrefix(r.EventType, "report.") || r.Subject == "" {
			s.toInbox(r, exit, r.Verdict+", and no report to close: "+r.VerdictReason)
			return
		}
		closed, err := s.Lander.CloseReport(r, r.Verdict+": "+r.VerdictReason, CommitOf(r.VerdictReason))
		if err != nil {
			s.toInbox(r, exit, r.Verdict+", but closing "+r.Subject+" failed: "+err.Error())
			return
		}
		r.Outcome, r.OutcomeDetail = OutcomeClosed, closed
		s.end(r, Completed, "", "", exit, "")
		s.resolved(r)
	default:
		s.toInbox(r, exit, VerdictNeedsDecision+": "+r.VerdictReason)
	}
}

func (s *Supervisor) toInbox(r *Record, exit *int, why string) {
	r.Outcome, r.OutcomeDetail = OutcomeInbox, harness.Cut(why, 400)
	s.end(r, Completed, "", "", exit, "")
	s.resolved(r)
}

// verifyFailed: run.failed reason=verify, then the report's one automatic redispatch, else the
// inbox. interrupted (anfsd stopped while it ran) goes to the inbox at once.
func (s *Supervisor) verifyFailed(r *Record, exit *int, detail string, interrupted bool) {
	s.end(r, Failed, "verify", detail, exit, "")
	why := ""
	switch {
	case interrupted:
		why = "verify: " + detail
	case s.Redispatch == nil:
		why = "verify failed: " + detail
	case s.autoRedispatched(r):
		why = "verify failed again: " + detail
	default:
		line, err := os.ReadFile(s.Store.RunDir(r.ID) + "/event.json")
		next := ""
		if err == nil {
			next, err = s.Redispatch(line, r.Rule, AutoBy, s.redispatchNote(r, detail))
		}
		if err == nil {
			r.Outcome, r.OutcomeDetail, r.Next = OutcomeRedispatched, harness.Cut("verify failed: "+detail, 400), next
			s.save(r)
			s.resolved(r)
			return
		}
		why = "verify failed: " + detail + "; not redispatched: " + err.Error()
	}
	r.Outcome, r.OutcomeDetail = OutcomeInbox, harness.Cut(why, 400)
	s.save(r)
	s.resolved(r)
}

// autoRedispatched: the rule had its automatic redispatch for the event (a record of it is by
// anfsd)
func (s *Supervisor) autoRedispatched(r *Record) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.auto[r.ruleKey()+"|"+r.Event]
}

// redispatchNote: what the next run is told, the verify: output's tail
func (s *Supervisor) redispatchNote(r *Record, detail string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Run %s of this rule ended with commits in the job %s, and its check failed (%s). The job and its commits are still there: this run continues in it. The check's output, its last %d lines:\n\n", r.ID, r.Job, detail, verifyTail)
	b.WriteString("```\n")
	for _, l := range tailLines(s.Store.VerifyLog(r.ID), verifyTail) {
		b.WriteString(l + "\n")
	}
	b.WriteString("```\n\nFix what it says and commit; anfsd runs the check again. This is the one automatic redispatch: if the check fails again, the person decides.")
	return b.String()
}

// tailLines: a file's last n lines
func tailLines(path string, n int) []string {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		lines = append(lines, harness.Cut(sc.Text(), 500))
		if len(lines) > n {
			lines = lines[1:]
		}
	}
	return lines
}

// resolved emits the notice: run.resolved, data outcome, the verdict and reason, the report, the
// next run, the detail
func (s *Supervisor) resolved(r *Record) {
	data := map[string]string{"rule": r.Rule, "outcome": r.Outcome, "detail": harness.Cut(r.OutcomeDetail, 500)}
	if r.Job != "" {
		data["job"] = r.Job
	}
	if r.Verdict != "" {
		data["verdict"] = r.Verdict
	}
	if r.VerdictReason != "" {
		data["reason"] = harness.Cut(r.VerdictReason, 300)
	}
	if strings.HasPrefix(r.EventType, "report.") && r.Subject != "" {
		data["report"] = r.Subject
	}
	if r.Next != "" {
		data["next"] = r.Next
	}
	s.emit(r, "run.resolved", data)
	s.Logf("run %s (%s): %s: %s", r.ID, r.Rule, r.Outcome, r.OutcomeDetail)
}
