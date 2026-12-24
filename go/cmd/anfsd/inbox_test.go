package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/land"
	"github.com/anfs-io/runtime/go/internal/supervise"
	"github.com/anfs-io/runtime/go/internal/testfake"
)

// the inbox's state under a temp HOME (XDG_* there too)
func inboxHome(t *testing.T) (*testfake.Fakes, string) {
	f := testfake.New(t)
	f.Setenv(t)
	for k, d := range map[string]string{"XDG_STATE_HOME": ".local/state", "XDG_CONFIG_HOME": ".config", "XDG_DATA_HOME": ".local/share", "XDG_CACHE_HOME": ".cache"} {
		t.Setenv(k, filepath.Join(f.Home, d))
	}
	for _, k := range []string{"ANFS_RUN", "ANFS_RPC", "ANFS_ACTOR", "ANFSD_STATE_HOME", "PPM_STATE_HOME", "ANFS_DATA_HOME"} {
		t.Setenv(k, "")
	}
	return f, filepath.Join(f.Home, ".local/state/anfsd")
}

func inbox(args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	c := run(append([]string{"inbox"}, args...), &out, &errb)
	return c, out.String(), errb.String()
}

// anfsd inbox answer: refused in a run (ANFS_RUN, the run's process group); an answer is
// answer.json, made once; a policy (and --through push) never with -y nor through the toolkit
// API (77); anfsd woken with SIGUSR1; dismiss only for unhandled work
func TestInboxAnswer(t *testing.T) {
	_, state := inboxHome(t)
	store := land.Store{Dir: filepath.Join(state, "approvals")}
	runs := supervise.Store{Dir: filepath.Join(state, "runs")}
	m := &land.Approval{ID: supervise.NewID(), Step: "merge", State: land.Requested, Space: "anfs-dev", SpaceID: "abcde23456", Run: supervise.NewID(), Policy: "person"}
	p := &land.Approval{ID: supervise.NewID(), Step: "policy", State: land.Requested, Space: "anfs-dev", SpaceID: "abcde23456", Policy: "person", Terminal: true,
		Was: "merge=person,install=person,push=person", Now: "merge=auto,install=person,push=person"}
	for _, a := range []*land.Approval{m, p} {
		if err := store.Save(a); err != nil {
			t.Fatal(err)
		}
	}
	// inside a run
	t.Setenv("ANFS_RUN", "0199")
	if c, _, e := inbox("answer", m.Last8(), "approve"); c != 1 || !strings.Contains(e, "a run cannot answer") {
		t.Errorf("ANFS_RUN: %d %s", c, e)
	}
	t.Setenv("ANFS_RUN", "")
	w := &supervise.Record{ID: supervise.NewID(), Rule: "x", State: supervise.Working, Pid: os.Getpid(), Pgid: syscall.Getpgrp()}
	runs.Save(w)
	if c, _, e := inbox("answer", m.Last8(), "approve"); c != 1 || !strings.Contains(e, "process group: a run cannot answer") {
		t.Errorf("group: %d %s", c, e)
	}
	w.State = supervise.Completed
	runs.Save(w)
	// usage
	for _, args := range [][]string{{"answer", m.Last8()}, {"answer", m.Last8(), "maybe"}, {"answer", m.Last8(), "approve", "--actor", "anfsd"},
		{"answer", m.Last8(), "approve", "--via", "mail"}, {"answer", m.Last8(), "refuse", "--through", "install"}, {"bogus"}} {
		if c, _, _ := inbox(args...); c != 64 {
			t.Errorf("%v: %d", args, c)
		}
	}
	if c, _, _ := inbox("answer", "ffffffff", "approve"); c != 2 {
		t.Errorf("unknown: %d", c)
	}
	// a policy: only at a terminal
	t.Setenv("ANFS_RPC", "1")
	if c, _, e := inbox("answer", p.Last8(), "approve"); c != 77 || !strings.Contains(e, "only at a terminal") {
		t.Errorf("rpc: %d %s", c, e)
	}
	t.Setenv("ANFS_RPC", "")
	if c, _, e := inbox("answer", p.Last8(), "approve", "-y"); c != 77 || !strings.Contains(e, "-y does not answer") {
		t.Errorf("-y: %d %s", c, e)
	}
	if c, _, _ := inbox("answer", m.Last8(), "approve", "--through", "push", "-y"); c != 77 {
		t.Errorf("--through push -y: %d", c)
	}
	// --as is gone with roles (anfs-5biq8): a usage error
	if c, _, _ := inbox("answer", m.Last8(), "approve", "--as", "abcde23456/coordinator", "-y"); c != exitUsage {
		t.Errorf("--as: %d, not %d", c, exitUsage)
	}
	// refusing a policy needs no terminal
	if c, _, e := inbox("answer", p.Last8(), "refuse", "--reason", "no"); c != 0 {
		t.Errorf("refuse policy: %d %s", c, e)
	}
	// anfsd woken: a process standing in for it, ended by SIGUSR1's default
	stand := exec.Command("sleep", "30")
	stand.Start()
	defer stand.Process.Kill()
	os.MkdirAll(state, 0o700)
	os.WriteFile(filepath.Join(state, "anfsd.pid"), []byte(strconv.Itoa(stand.Process.Pid)+"\n"), 0o600)
	c, out, e := inbox("answer", m.Last8(), "approve", "--actor", "claude:5a52abcd", "--through", "install", "--json")
	if c != 0 || !strings.Contains(out, `"status":"sent"`) {
		t.Fatalf("%d %s %s", c, out, e)
	}
	ans, err := land.ReadAnswer(store.AnswerFile(m.ID))
	if err != nil || ans.Verb != "approve" || ans.Actor != "claude:5a52abcd" ||
		ans.Via != "cli" || ans.Through != "install" || ans.Terminal {
		t.Errorf("%+v %v", ans, err)
	}
	done := make(chan error, 1)
	go func() { done <- stand.Wait() }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Error("anfsd not signaled")
	}
	if c, _, e := inbox("answer", m.Last8(), "refuse"); c != 1 || !strings.Contains(e, "answered already") {
		t.Errorf("twice: %d %s", c, e)
	}
	// an approval that does not wait
	m.State = land.Done
	store.Save(m)
	if c, _, e := inbox("answer", m.Last8(), "refuse"); c != 1 || !strings.Contains(e, "is done, not waiting") {
		t.Errorf("done: %d %s", c, e)
	}
	// dismiss: unhandled work only (outcomes in the inbox too), once
	stale := &supervise.Record{ID: supervise.NewID(), Rule: "x", State: supervise.Rejected, Reason: "stale"}
	held := &supervise.Record{ID: supervise.NewID(), Rule: "x", State: supervise.Submitted, Held: "rate"}
	ok := &supervise.Record{ID: supervise.NewID(), Rule: "x", State: supervise.Completed}
	// outcomes in the inbox: a verify: that failed again, needs-decision
	again := &supervise.Record{ID: supervise.NewID(), Rule: "x", State: supervise.Failed, Reason: "verify", Outcome: supervise.OutcomeInbox, OutcomeDetail: "verify failed again: exit 1"}
	decide := &supervise.Record{ID: supervise.NewID(), Rule: "x", State: supervise.Completed, Outcome: supervise.OutcomeInbox, OutcomeDetail: "needs-decision: which?"}
	for _, r := range []*supervise.Record{stale, held, ok, again, decide} {
		runs.Save(r)
	}
	for _, r := range []*supervise.Record{stale, held, again, decide} {
		c, out, e := inbox("answer", r.Last8(), "dismiss", "--reason", "nobody will", "--via", "ui", "--json")
		if c != 0 || !strings.Contains(out, `"answer":"dismiss"`) {
			t.Errorf("%s: %d %s %s", r.State, c, out, e)
		}
		a, err := land.ReadAnswer(land.DismissFile(runs, r.ID))
		if err != nil || a.Verb != "dismiss" || a.Via != "ui" || a.Reason != "nobody will" {
			t.Errorf("%+v %v", a, err)
		}
	}
	if c, _, e := inbox("answer", stale.Last8(), "dismiss"); c != 1 || !strings.Contains(e, "dismissed already") {
		t.Errorf("twice: %d %s", c, e)
	}
	if c, _, e := inbox("answer", ok.Last8(), "dismiss"); c != 1 || !strings.Contains(e, "not unhandled work") {
		t.Errorf("completed: %d %s", c, e)
	}
}

// anfsd inbox ask: a merge of a job worked in by hand, recorded and requested (anfsd's
// event), the person's; refused inside a run
func TestInboxRequest(t *testing.T) {
	f, state := inboxHome(t)
	src := filepath.Join(f.Home, ".local/share/anfs/sources/anfs/kernel")
	os.MkdirAll(src, 0o755)
	g := func(dir string, args ...string) {
		c := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@t"}, args...)...)
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
	}
	g(src, "init", "-q", "-b", "main")
	g(src, "commit", "-q", "--allow-empty", "-m", "first")
	f.Origin("kernel", src)
	if out, err := exec.Command(f.Agm, "work", "new", "hand-1", "kernel").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	g(filepath.Join(f.Work, "hand-1", "kernel"), "commit", "-q", "--allow-empty", "-m", "by hand")
	t.Setenv("ANFS_RUN", "x")
	if c, _, _ := inbox("ask", "merge", "--job", "hand-1"); c != 1 {
		t.Errorf("in a run: %d", c)
	}
	t.Setenv("ANFS_RUN", "")
	if c, _, _ := inbox("ask", "merge"); c != 64 {
		t.Errorf("no job: %d", c)
	}
	c, out, e := inbox("ask", "merge", "--job", "hand-1", "--actor", "claude:5a52abcd", "--json")
	if c != 0 {
		t.Fatalf("%d %s", c, e)
	}
	var res struct{ ID, Step, State string }
	json.Unmarshal([]byte(out), &res)
	a, err := land.Store{Dir: filepath.Join(state, "approvals")}.Load(res.ID)
	if err != nil || a.Step != "merge" || a.State != land.Requested || a.RequestedBy != "claude:5a52abcd" || a.Repos[0].Source != "anfs/kernel" || a.Repos[0].Commits != 1 {
		t.Fatalf("%+v %v", a, err)
	}
	b, _ := os.ReadFile(filepath.Join(f.Home, ".local/state/anfs/events/machine", time.Now().UTC().Format("2006-01")+".jsonl"))
	if !strings.Contains(string(b), `"type":"io.anfs.approval.requested","subject":"`+a.ID+`"`) || !strings.Contains(string(b), `"actor":"anfsd"`) {
		t.Errorf("%s", b)
	}
	if c, _, e := inbox("ask", "install", "--job", "hand-1"); c != 1 || !strings.Contains(e, "changes no installed package") {
		t.Errorf("install: %d %s", c, e)
	}
	// from a space: recorded in it, its events there
	if c, _, _ := inbox("ask", "merge", "--job", "hand-1", "--space", "Not/an-id"); c != 64 {
		t.Errorf("a bad space id: %d", c)
	}
	os.RemoveAll(filepath.Join(state, "approvals"))
	c, out, e = inbox("ask", "merge", "--job", "hand-1", "--space", "abcde23456", "--space-path", "anfs-dev")
	if c != 0 || !strings.Contains(out, "requested in anfs-dev") {
		t.Fatalf("%d %s %s", c, out, e)
	}
	b, _ = os.ReadFile(filepath.Join(f.Home, ".local/state/anfs/events/abcde23456", time.Now().UTC().Format("2006-01")+".jsonl"))
	if !strings.Contains(string(b), `"type":"io.anfs.approval.requested"`) || !strings.Contains(string(b), `"spacepath":"anfs-dev"`) {
		t.Errorf("%s", b)
	}
}

// anfsd inbox answer --wait: the answer sent, then what anfsd recorded once it settled: per step
// (merged, installed, by hand, closed), what follows (the next approval and its id), the run's
// end; exit 1 when a step failed (its log named); still running past the wait says so. A
// stand-in anfsd (SIGUSR1 ignored) and the records written here as anfsd would.
func TestInboxAnswerWait(t *testing.T) {
	_, state := inboxHome(t)
	store := land.Store{Dir: filepath.Join(state, "approvals")}
	runs := supervise.Store{Dir: filepath.Join(state, "runs")}
	stand := exec.Command("sh", "-c", `trap "" USR1; sleep 30`)
	if err := stand.Start(); err != nil {
		t.Fatal(err)
	}
	defer stand.Process.Kill()
	os.MkdirAll(state, 0o700)
	os.WriteFile(filepath.Join(state, "anfsd.pid"), []byte(strconv.Itoa(stand.Process.Pid)+"\n"), 0o600)
	waitTick = 20 * time.Millisecond

	run := &supervise.Record{ID: supervise.NewID(), Rule: "fix", State: supervise.AuthRequired}
	runs.Save(run)
	base, head := "f98e452aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "6d5753bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	m := &land.Approval{ID: supervise.NewID(), Step: "merge", State: land.Requested, Space: "anfs-dev", SpaceID: "abcde23456", Run: run.ID, Policy: "person",
		Repos: []land.Repo{{Name: "kernel", Base: base, Head: head, Commits: 2}}, ByHand: []string{"ppm install anfs/anfsd -y (it restarts anfsd under anfsd: by hand)"}}
	store.Save(m)
	// anfsd, when the answer comes: merged, the install requested, settled
	inst := &land.Approval{ID: supervise.NewID(), Step: "install", State: land.Requested, Space: "anfs-dev", SpaceID: "abcde23456", Run: run.ID,
		Packages: []string{"anfs/pcm"}}
	go func() {
		for i := 0; i < 200; i++ {
			if _, err := os.Stat(store.AnswerFile(m.ID)); err == nil {
				time.Sleep(100 * time.Millisecond)
				store.Save(inst)
				m.State, m.Result, m.NextID, m.Settled = land.Done, "kernel=f98e452..6d5753b", inst.ID, "now"
				m.Repos[0].Result = "f98e452..6d5753b"
				store.Save(m)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	c, out, e := inbox("answer", m.Last8(), "approve", "--wait", "5")
	want := "merged kernel f98e452..6d5753b (fast-forward)\nby hand: ppm install anfs/anfsd -y (it restarts anfsd under anfsd: by hand)\n" +
		"next: install anfs/pcm waits for you: agm message show " + inst.Last8() + "; agm message answer " + inst.Last8() + " approve" + "\n"
	if c != 0 || out != want || strings.Contains(e, "\r") {
		t.Errorf("%d\n%s\nwant\n%s\nstderr %q", c, out, want, e)
	}

	// the install fails: exit 1, the log named, the run's end
	go func() {
		for i := 0; i < 200; i++ {
			if _, err := os.Stat(store.AnswerFile(inst.ID)); err == nil {
				run.State, run.Detail = supervise.Failed, "ppm install anfs/pcm -y: boom"
				runs.Save(run)
				inst.State, inst.Detail, inst.Settled = land.Failed, "ppm install anfs/pcm -y: boom", "now"
				store.Save(inst)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	c, out, _ = inbox("answer", inst.Last8(), "approve", "--wait", "5", "--json")
	var j struct {
		Status string   `json:"status"`
		Failed bool     `json:"failed"`
		Lines  []string `json:"lines"`
	}
	json.Unmarshal([]byte(out), &j)
	if c != 1 || j.Status != "settled" || !j.Failed || len(j.Lines) != 3 || j.Lines[0] != "install failed: ppm install anfs/pcm -y: boom" ||
		j.Lines[1] != "log: "+filepath.Join(store.ApprovalDir(inst.ID), "step.log") || j.Lines[2] != "run "+run.Last8()+" failed" {
		t.Errorf("%d %s", c, out)
	}

	// nobody settles it: still running after the wait, how to check; exit 0
	p := &land.Approval{ID: supervise.NewID(), Step: "merge", State: land.Requested, Space: "machine", SpaceID: "machine", Repos: []land.Repo{{Name: "kernel"}}}
	store.Save(p)
	c, out, _ = inbox("answer", p.Last8(), "approve", "--wait", "1")
	if c != 0 || !strings.HasPrefix(out, "still running after 1s: the answer of merge "+p.Last8()+" (agm message show "+p.Last8()+"; anfs bus logs anfsd") {
		t.Errorf("%d %s", c, out)
	}

	// refused: said, the run canceled
	run2 := &supervise.Record{ID: supervise.NewID(), Rule: "fix", State: supervise.AuthRequired}
	runs.Save(run2)
	r := &land.Approval{ID: supervise.NewID(), Step: "merge", State: land.Requested, Space: "anfs-dev", SpaceID: "abcde23456", Run: run2.ID}
	store.Save(r)
	go func() {
		for i := 0; i < 200; i++ {
			if _, err := os.Stat(store.AnswerFile(r.ID)); err == nil {
				run2.State = supervise.Canceled
				runs.Save(run2)
				r.State, r.Reason, r.Settled = land.Refused, "not now", "now"
				store.Save(r)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	c, out, _ = inbox("answer", r.Last8(), "refuse", "--reason", "not now", "--wait", "5")
	if want := "refused merge " + r.Last8() + ": not now\nrun " + run2.Last8() + " canceled\n"; c != 0 || out != want {
		t.Errorf("%d %q want %q", c, out, want)
	}

	// anfsd not running: no wait, the answer recorded for its start
	stand.Process.Kill()
	stand.Wait()
	q := &land.Approval{ID: supervise.NewID(), Step: "merge", State: land.Requested, Space: "machine", SpaceID: "machine"}
	store.Save(q)
	if c, out, e := inbox("answer", q.Last8(), "approve", "--wait", "5"); c != 0 || out != "" || !strings.Contains(e, "anfsd is not running") {
		t.Errorf("%d %q %q", c, out, e)
	}
}
