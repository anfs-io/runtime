package land

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// an inbox line as agm message writes it; extra is spliced in after the actor (actorrun,
// actorclaimed: what anfsd stamps on a run's line)
func inboxLine(t *testing.T, n cloudevent.New, extra string) []byte {
	t.Helper()
	b, _, err := cloudevent.Line(n, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if extra != "" {
		s := string(b)
		i := strings.Index(s, `"actor":"`+n.Actor+`",`) + len(`"actor":"`+n.Actor+`",`)
		b = []byte(s[:i] + extra + "," + s[i:])
	}
	return b
}

// message.answered on the bus (anfs-1e99h): acted on only when it is this host's, no run wrote it,
// its actor is not a claim and not anfsd; a note's answer is agm's, left alone; what it led to
// is in the record when it settles (outcome)
func TestInboxAnswers(t *testing.T) {
	r := newRig(t)
	r.l.Host = "this"
	r.origin("kernel", "pcm")
	r.start()
	r.f.Setenv(t)
	if out, err := exec.Command(r.f.Agm, "job", "new", "hand-1", "kernel").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	wt := filepath.Join(r.f.Jobs, "hand-1", "kernel")
	gitIn(t, wt, "commit", "-q", "--allow-empty", "-m", "by hand")
	a, err := r.l.RequestManual("", "merge", "hand-1", filepath.Join(r.f.Jobs, "hand-1"), nil, "shell:t", "", "")
	if err != nil {
		t.Fatal(err)
	}
	ans := func(host, actor, extra string, data map[string]string) []byte {
		d := map[string]string{"kind": "approval", "verb": "approve", "via": "cli"}
		for k, v := range data {
			d[k] = v
		}
		return inboxLine(t, cloudevent.New{Type: "message.answered", Subject: a.ID, Actor: actor, Host: host, Data: d}, extra)
	}
	run := supervise.NewID()
	for name, line := range map[string][]byte{
		"another host's":  ans("that", "shell:person", "", nil),
		"a run's":         ans("this", "claude:5a52abcd", `"actorrun":"`+run+`"`, nil),
		"a claimed actor": ans("this", "claude:5a52abcd", `"actorclaimed":"shell:person"`, nil),
		"anfsd's":         ans("this", "anfsd", "", nil),
		"a note's":        ans("this", "shell:person", "", map[string]string{"kind": "note", "verb": "done"}),
		"via auto":        ans("this", "shell:person", "", map[string]string{"via": "auto"}),
	} {
		if err := r.l.HandleLine(line); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if b, _ := r.l.Store.Load(a.ID); b.State != Requested {
			t.Fatalf("%s: acted on: %s\n%s", name, b.State, r.logs)
		}
	}
	for _, w := range []string{"a run cannot answer", "is a claim", `actor "anfsd"`, `via "auto"`} {
		if !strings.Contains(r.logs.String(), w) {
			t.Errorf("no %q in the log:\n%s", w, r.logs)
		}
	}
	if err := r.l.HandleLine([]byte("not an event\n")); err == nil {
		t.Error("not an event: no error")
	}
	// this host's, the person's: merged, settled, what it led to kept
	if err := r.l.HandleLine(ans("this", "shell:person", "", nil)); err != nil {
		t.Fatal(err)
	}
	b := r.settled(a.ID)
	if b.State != Done || b.Answer.Actor != "shell:person" || b.Answer.Event == "" || b.Outcome == nil || b.Outcome.Failed ||
		len(b.Outcome.Lines) == 0 || !strings.HasPrefix(b.Outcome.Lines[0], "merged kernel ") {
		t.Fatalf("%+v %+v\n%s", b, b.Outcome, r.logs)
	}
	// again (the line delivered twice, or a second answer): refused, logged
	r.l.HandleLine(ans("this", "shell:person", "", map[string]string{"verb": "refuse"}))
	if !strings.Contains(r.logs.String(), "is done, not waiting") {
		t.Errorf("a second answer:\n%s", r.logs)
	}
	has(t, r.evs("actor"), "approval.given actor=shell:person")

	// a dismissal of unhandled work, the same way
	rej := &supervise.Record{ID: supervise.NewID(), Route: "x", Space: "anfs", SpaceID: sid, Event: "e", State: supervise.Rejected, Reason: "stale"}
	r.sup.Store.Save(rej)
	line := inboxLine(t, cloudevent.New{Type: "message.answered", Subject: rej.ID, Actor: "shell:person", Host: "this",
		Data: map[string]string{"kind": "unhandled", "verb": "dismiss", "via": "ui", "reason": "old"}}, "")
	if err := r.l.HandleLine(line); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(DismissedFile(r.sup.Store, rej.ID)); err != nil {
		t.Fatalf("not dismissed\n%s", r.logs)
	}
	has(t, r.evs("actor", "via"), "inbox.dismissed actor=shell:person via=ui")
}

// message.sent of kind approval (agm message send --ask): the approval made with the event's
// subject as its id, in the event's space, asked by its actor; once (delivered again: nothing);
// one that cannot be asked is approval.failed (reason invalid)
func TestInboxAsk(t *testing.T) {
	r := newRig(t)
	r.l.Host = "this"
	r.origin("kernel", "pcm")
	r.start()
	r.f.Setenv(t)
	if out, err := exec.Command(r.f.Agm, "job", "new", "hand-1", "kernel").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	gitIn(t, filepath.Join(r.f.Jobs, "hand-1", "kernel"), "commit", "-q", "--allow-empty", "-m", "by hand")
	id := supervise.NewID()
	line := inboxLine(t, cloudevent.New{Scope: sid, SpacePath: "anfs", Type: "message.sent", Subject: id, Actor: "claude:5a52abcd", Host: "this",
		Data: map[string]string{"kind": "approval", "step": "merge", "job": "hand-1", "job_dir": filepath.Join(r.f.Jobs, "hand-1"), "repos": "kernel"}}, "")
	for i := 0; i < 2; i++ {
		if err := r.l.HandleLine(line); err != nil {
			t.Fatal(err)
		}
	}
	a, err := r.l.Store.Load(id)
	if err != nil || a.Step != "merge" || a.State != Requested || a.RequestedBy != "claude:5a52abcd" || a.SpaceID != sid || a.Space != "anfs" || len(a.Repos) != 1 {
		t.Fatalf("%+v %v\n%s", a, err, r.logs)
	}
	if n := strings.Count(strings.Join(r.evs("step"), "\n"), "approval.requested"); n != 1 {
		t.Errorf("%d approval.requested", n)
	}
	// a run's ask: refused
	run := supervise.NewID()
	other := supervise.NewID()
	r.l.HandleLine(inboxLine(t, cloudevent.New{Type: "message.sent", Subject: other, Actor: "claude:5a52abcd", Host: "this",
		Data: map[string]string{"kind": "approval", "step": "merge", "job": "hand-1"}}, `"actorrun":"`+run+`"`))
	if _, err := r.l.Store.Load(other); err == nil {
		t.Error("a run's ask taken")
	}
	// no such job: approval.failed, invalid
	bad := supervise.NewID()
	r.l.HandleLine(inboxLine(t, cloudevent.New{Type: "message.sent", Subject: bad, Actor: "shell:person", Host: "this",
		Data: map[string]string{"kind": "approval", "step": "merge", "job": "nope"}}, ""))
	has(t, r.evs("reason", "job"), "approval.failed job=nope reason=invalid")
	// no job_dir (an agm before anfs-1e99h Q9): refused, saying why
	nodir := supervise.NewID()
	r.l.HandleLine(inboxLine(t, cloudevent.New{Type: "message.sent", Subject: nodir, Actor: "shell:person", Host: "this",
		Data: map[string]string{"kind": "approval", "step": "merge", "job": "hand-1"}}, ""))
	if _, err := r.l.Store.Load(nodir); err == nil || !strings.Contains(r.logs.String(), "is not the job's") {
		t.Errorf("an ask without job_dir taken: %v\n%s", err, r.logs)
	}
	// a note: agm's, nothing here
	note := supervise.NewID()
	r.l.HandleLine(inboxLine(t, cloudevent.New{Type: "message.sent", Subject: note, Actor: "shell:person", Host: "this",
		Data: map[string]string{"kind": "note", "from": "shell:person", "summary": "hi"}}, ""))
	if _, err := r.l.Store.Load(note); err == nil {
		t.Error("a note made an approval")
	}
}
