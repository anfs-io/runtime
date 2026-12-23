package land

import (
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/supervise"
)

// Outcomes (agents/04 outcomes): each row of the plan's table with the fake harness's answer and
// a fake anfs (report close); no real harness, no dispatcher (a stand-in submits the redispatch
// as the dispatcher's RedispatchNow would).

func (r *rig) record(land, verify, repos []string) *supervise.Record {
	return &supervise.Record{ID: supervise.NewID(), Rule: "fix-core-report", Space: "anfs", SpaceID: sid, SpaceDir: r.root,
		Event: "01a169de-e9bb-7000-8000-000000000001", EventType: "report.created", Subject: "r-1", Actor: "shell:t",
		Role: "maintainer", Address: "anfs/maintainer", Harness: "claude", Job: r.job, Repos: repos,
		Concurrency: 1, Timeout: "1m", Land: land, Verify: verify}
}

// the dispatcher's part, as RedispatchNow does it: a run of the event by by, the note after the
// prompt; the calls counted
func (r *rig) redispatcher(calls *atomic.Int32) {
	r.sup.Redispatch = func(line []byte, rule, by, note string) (string, error) {
		calls.Add(1)
		rc := r.record([]string{"merge"}, failing, []string{"kernel"})
		rc.RedispatchBy = by
		err := r.sup.Submit(rc, line, "Fix r-1.\n\n---\n\nRedispatched by "+by+", with a note:\n\n"+note+"\n", "")
		return rc.ID, err
	}
}

var failing = []string{"sh", "-c", "echo the tests broke; exit 3"}

// waitOutcome: the run ended with an outcome
func (r *rig) waitOutcome(id string) *supervise.Record {
	r.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		rc, err := r.sup.Store.Load(id)
		if err == nil && supervise.Ended(rc.State) && rc.Outcome != "" {
			return rc
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("run %s: no outcome: %+v\n%s", id, rc, r.logs)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// fixed with commits: the approvals as before, the verdict on the record and run.completed
func TestOutcomeFixedLands(t *testing.T) {
	r := newRig(t)
	r.origin("kernel")
	r.script(change("kernel", "README.md"))
	r.f.Result("Done.\n\nVERDICT: fixed: the flag is read again")
	r.start()
	rc := r.submit([]string{"merge"}, verifyOK, "kernel")
	got := r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	if got.Verdict != "fixed" || got.VerdictReason != "the flag is read again" || got.Outcome != "" {
		t.Errorf("%+v", got)
	}
	hasNo(t, r.evs(), "run.resolved")
	// the footer of a land: rule asks for the verdict line
	if st := r.f.Starts(); len(st) != 1 || !strings.Contains(st[0].Argv[len(st[0].Argv)-1], "Your answer's last line is the verdict: `VERDICT: fixed | already-fixed | not-a-bug | needs-decision: <one-line reason>`") {
		t.Errorf("no verdict in the footer: %+v", st)
	}
}

// verify: fails the first time: run.failed reason=verify, then one redispatch by anfsd, the
// check's tail in the prompt, the job (and its commits) reused; fails again: the inbox, never a
// second redispatch. The person dismisses it.
func TestOutcomeVerifyFailsTwice(t *testing.T) {
	r := newRig(t)
	r.origin("kernel")
	r.script(change("kernel", "README.md"))
	var calls atomic.Int32
	r.redispatcher(&calls)
	r.start()
	first := r.record([]string{"merge"}, failing, []string{"kernel"})
	if err := r.sup.Submit(first, []byte(trigger), "Fix r-1.", ""); err != nil {
		t.Fatal(err)
	}
	g1 := r.waitOutcome(first.ID)
	if g1.State != supervise.Failed || g1.Reason != "verify" || g1.Outcome != supervise.OutcomeRedispatched || g1.Next == "" ||
		g1.OutcomeDetail != "verify failed: exit 3: the tests broke" {
		t.Fatalf("%+v", g1)
	}
	if _, ok := g1.Unhandled(); ok {
		t.Errorf("a redispatched run is not the person's")
	}
	g2 := r.waitOutcome(g1.Next)
	if g2.State != supervise.Failed || g2.Reason != "verify" || g2.Outcome != supervise.OutcomeInbox ||
		g2.OutcomeDetail != "verify failed again: exit 3: the tests broke" || !g2.JobMade || g2.RedispatchBy != supervise.AutoBy {
		t.Fatalf("%+v", g2)
	}
	if what, ok := g2.Unhandled(); !ok || what != "(verify failed again: exit 3: the tests broke)" {
		t.Errorf("%q %v", what, ok)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("%d redispatches", n)
	}
	p, _ := os.ReadFile(filepath.Join(r.sup.Store.RunDir(g2.ID), "prompt.md"))
	for _, w := range []string{"Redispatched by anfsd, with a note:", "Run " + first.ID + " of this rule ended with commits in the job fix-r-1",
		"$ sh -c echo the tests broke; exit 3\nthe tests broke\nexit 3\n```", "if the check fails again, the person decides"} {
		if !strings.Contains(string(p), w) {
			t.Errorf("no %q in the prompt:\n%s", w, p)
		}
	}
	// the second run worked in the first's job: two runs' commits on its branch
	if n := gitIn(t, filepath.Join(r.f.Work, "fix-r-1", "kernel"), "rev-list", "--count", "main..HEAD"); n != "4" {
		t.Errorf("%s commits", n)
	}
	has(t, r.evs("reason"), "run.failed reason=verify")
	has(t, r.evs("outcome", "verdict", "report"), "run.resolved outcome=redispatched report=r-1 verdict=fixed",
		"run.resolved outcome=inbox report=r-1 verdict=fixed")
	WriteAnswer(DismissFile(r.sup.Store, g2.ID), &Answer{Verb: "dismiss", Actor: "shell:person", Via: "cli", Reason: "by hand", At: now()})
	r.l.Wake()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := os.Stat(filepath.Join(r.sup.Store.RunDir(g2.ID), "dismissed.json")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not dismissed\n%s", r.logs)
		}
	}
	has(t, r.evs("reason"), "inbox.dismissed reason=by hand")
}

// already-fixed and not-a-bug without commits: the report closed by anfsd (the commit when the
// reason names one on a source's main), completed, a notice; a commit that is not: the inbox
func TestOutcomeClosed(t *testing.T) {
	r := newRig(t)
	kernel := r.origin("kernel")
	head := gitIn(t, kernel, "rev-parse", "main")
	r.start()
	for i, c := range []struct {
		answer, outcome, detail, call string
	}{
		// the full sha: a short one can be all digits, which CommitOf takes for a number, not a commit
		{"VERDICT: already-fixed: kernel " + head + " fixed it", "closed", "closed r-1 (anfs/kernel " + head[:7] + ")",
			"bug close r-1 --reason already-fixed: kernel " + head + " fixed it --commit " + head + " --source anfs/kernel"},
		{"VERDICT: not-a-bug: as designed", "closed", "closed r-1", "bug close r-1 --reason not-a-bug: as designed"},
		{"VERDICT: already-fixed: by deadbee0", "inbox", "already-fixed, but closing r-1 failed: commit deadbee0 is not on the main of a source of the job (kernel)", ""},
	} {
		r.f.Result(c.answer)
		r.job = "fix-r-" + string(rune('a'+i))
		rc := r.submit([]string{"merge", "install"}, verifyOK, "kernel")
		got := r.waitOutcome(rc.ID)
		if got.State != supervise.Completed || got.Outcome != c.outcome || got.OutcomeDetail != c.detail {
			t.Errorf("%s: %+v", c.answer, got)
		}
		if c.call != "" {
			calls := r.f.AnfsCalls()
			if calls[len(calls)-1] != c.call {
				t.Errorf("%s: %q", c.answer, calls[len(calls)-1])
			}
			if env, _ := os.ReadFile(filepath.Join(r.f.Log, "anfs.env")); !strings.Contains(string(env), "ANFS_ACTOR=anfsd") {
				t.Errorf("the close is not anfsd's")
			}
		}
	}
	has(t, r.evs("outcome", "verdict"), "run.resolved outcome=closed verdict=already-fixed", "run.resolved outcome=closed verdict=not-a-bug",
		"run.completed outcome=closed verdict=not-a-bug", "run.resolved outcome=inbox verdict=already-fixed")
	// a close that fails: the inbox
	r.f.Touch("close-fail", "")
	r.f.Result("VERDICT: not-a-bug: as designed")
	r.job = "fix-r-z"
	rc := r.submit([]string{"merge"}, verifyOK, "kernel")
	if got := r.waitOutcome(rc.ID); got.Outcome != "inbox" || !strings.Contains(got.OutcomeDetail, "not-a-bug, but closing r-1 failed: ") ||
		!strings.Contains(got.OutcomeDetail, "close failed (as told)") {
		t.Errorf("%+v", got)
	}
}

// needs-decision, no verdict without commits, and a verdict its commits contradict: the inbox,
// nothing verified or requested
func TestOutcomeInbox(t *testing.T) {
	r := newRig(t)
	r.origin("kernel")
	r.start()
	for i, c := range []struct {
		answer, script, detail string
	}{
		{"Two ways.\n\nVERDICT: needs-decision\nKeep the flag or drop it?", "", "needs-decision: Keep the flag or drop it?"},
		{"I looked.", "", "needs-decision: no VERDICT line and no commits"},
		{"VERDICT: fixed: done", "", "fixed with no commits: done"},
		{"VERDICT: not-a-bug: but I added a test", change("kernel", "README.md"), "not-a-bug with commits on the job: but I added a test"},
	} {
		r.f.Result(c.answer)
		r.f.Mode("ok")
		if c.script != "" {
			r.script(c.script)
		}
		r.job = "fix-r-" + string(rune('a'+i))
		rc := r.submit([]string{"merge"}, verifyOK, "kernel")
		got := r.waitOutcome(rc.ID)
		if got.State != supervise.Completed || got.Outcome != supervise.OutcomeInbox || got.OutcomeDetail != c.detail || len(got.Approvals) != 0 {
			t.Errorf("%q: %+v", c.answer, got)
		}
		if _, ok := got.Unhandled(); !ok {
			t.Errorf("%q: not in the inbox", c.answer)
		}
	}
	if all, _ := r.l.Store.All(); len(all) != 0 {
		t.Errorf("%d approvals", len(all))
	}
	hasNo(t, r.evs("step"), "run.working step=verify")
	if strings.Count(strings.Join(r.evs("outcome"), "\n"), "run.resolved outcome=inbox") != 4 {
		t.Errorf("%v", r.evs("outcome"))
	}
}
