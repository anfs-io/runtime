package land

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
	"github.com/anfs-io/runtime/go/internal/testfake"
)

// Landing end to end in one process: a supervisor running the fake harness in jobs whose repos
// are worktrees of real git repositories in a temp dir (the origins, as a source's live clone),
// the lander performing with a fake ppm. No real harness, ppm or
// remote; no test touches this machine's sources.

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
	events  string
	sources string
	sup     *supervise.Supervisor
	l       *Lander
	logs    *logbuf
	cancel  context.CancelFunc
	job     string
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

// an origin (a source's clone) with some packages; installed: the ppm trackers to make
func (r *rig) origin(name string, installed ...string) string {
	o := filepath.Join(r.sources, "anfs", name) // the source anfs/<name>
	os.MkdirAll(o, 0o755)
	gitIn(r.t, o, "init", "-q", "-b", "main")
	for _, p := range []string{"packages/pcm/bin", "packages/anfs/lib", "packages/other/x", "spaces/space.yml", "README.md"} {
		os.MkdirAll(filepath.Join(o, filepath.Dir(p)), 0o755)
		os.WriteFile(filepath.Join(o, p), []byte("id: abcde23456\nagm: {coordinator: {harness: none}}\nanfsd: {routes: []}\n"), 0o644)
	}
	gitIn(r.t, o, "add", "-A")
	gitIn(r.t, o, "commit", "-q", "-m", "first")
	for _, p := range installed {
		r.f.Installed("anfs/" + p) // the package anfs/<p>
	}
	r.f.Origin(name, o)
	return o
}

func newRig(t *testing.T) *rig {
	f := testfake.New(t)
	root := t.TempDir()
	r := &rig{t: t, f: f, root: root, events: filepath.Join(root, "events"), sources: filepath.Join(root, "sources"), logs: &logbuf{}, job: "fix-r-1"}
	env := append(f.Env(), "GIT_CONFIG_GLOBAL=/dev/null")
	r.sup = &supervise.Supervisor{Store: supervise.Store{Dir: filepath.Join(root, "runs")}, Events: r.events, MaxRuns: 2,
		Anfs: f.Anfs, Agm: f.Agm, Grace: 300 * time.Millisecond, Check: 100 * time.Millisecond, Env: env, Logf: r.logs.logf}
	r.l = &Lander{Store: Store{Dir: filepath.Join(root, "approvals")}, PolicyDir: filepath.Join(root, "policy"), Events: r.events,
		Runs: r.sup, RunStore: r.sup.Store, Env: env, Sources: r.sources, Logf: r.logs.logf}
	r.sup.Lander = r.l
	return r
}

func (r *rig) start() {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	if err := r.sup.Start(ctx); err != nil {
		r.t.Fatal(err)
	}
	r.l.Start(ctx)
	r.t.Cleanup(func() { cancel(); r.sup.Wait() })
}

// the policy in force for the space (as accepted earlier)
func (r *rig) policy(values string) {
	if err := r.l.writePolicy(&Policy{SpaceID: sid, Space: "anfs", Approvals: values, By: "shell:t", At: now()}); err != nil {
		r.t.Fatal(err)
	}
}

// the fake harness's script: run in the job directory before it commits nothing more
func (r *rig) script(s string) {
	r.f.Mode("script")
	r.f.Touch("script", s)
}

const trigger = `{"specversion":"1.0","id":"01a169de-e9bb-7000-8000-000000000001","source":"/anfs/spaces/abcde23456","type":"io.anfs.report.created","subject":"r-1","time":"2026-10-23T17:46:18.939Z","datacontenttype":"application/json","actor":"shell:t","anfsv":1,"data":{}}`

// a run of a rule with land:, submitted
func (r *rig) submit(land []string, verify []string, repos ...string) *supervise.Record {
	r.t.Helper()
	rc := &supervise.Record{ID: supervise.NewID(), Route: "fix-core-report", Space: "anfs", SpaceID: sid, SpaceDir: r.root,
		Event: "01a169de-e9bb-7000-8000-000000000001", EventType: "report.created", Subject: "r-1", Actor: "shell:t",
		Harness: "claude", Job: r.job, Repos: repos,
		Concurrency: 1, Timeout: "1m", Land: land, Verify: verify}
	if err := r.sup.Submit(rc, []byte(trigger), "Fix r-1.", ""); err != nil {
		r.t.Fatal(err)
	}
	return rc
}

func (r *rig) waitRun(id, state, step string) *supervise.Record {
	r.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		rc, err := r.sup.Store.Load(id)
		if err == nil && rc.State == state && rc.Step == step {
			return rc
		}
		if time.Now().After(deadline) {
			got := "none"
			if rc != nil {
				got = rc.State + "/" + rc.Step + " " + rc.Reason + " " + rc.Detail
			}
			r.t.Fatalf("run %s: %s, wanted %s/%s\nlog:\n%s", id, got, state, step, r.logs)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// the approval once anfsd has settled it: settle is written last, after the run's state
// (perform.go, finishDone), so a test that waited for the run reads it here, not at once
func (r *rig) settled(id string) *Approval {
	r.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		a, err := r.l.Store.Load(id)
		if err == nil && a.Settled != "" {
			return a
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("approval %s: never settled\nlog:\n%s", id, r.logs)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// the run's approval of a step (the newest)
func (r *rig) approval(run, step string) *Approval {
	r.t.Helper()
	all, _ := r.l.Store.All()
	for i := len(all) - 1; i >= 0; i-- {
		if all[i].Run == run && all[i].Step == step {
			return all[i]
		}
	}
	r.t.Fatalf("no %s approval for run %s\n%s", step, run, r.logs)
	return nil
}

// an answer as the inbox gives it (message.answered: HandleLine); its refusal, or nil
func (r *rig) answer(a *Approval, verb string, terminal bool) error {
	r.t.Helper()
	return r.l.Answer(a.ID, &Answer{Verb: verb, Actor: "shell:person", Via: "cli", Terminal: terminal, At: now(), Reason: "not this way"})
}

// every event in the log, in order: "<short type> <k=v>..." for the keys asked; each line valid
// and under 4096 bytes
func (r *rig) evs(keys ...string) []string {
	r.t.Helper()
	var out []string
	files, _ := filepath.Glob(filepath.Join(r.events, "*", "*.jsonl"))
	for _, f := range files {
		fh, _ := os.Open(f)
		sc := bufio.NewScanner(fh)
		for sc.Scan() {
			if len(sc.Bytes()) >= cloudevent.Max {
				r.t.Errorf("a line of %d bytes", len(sc.Bytes()))
			}
			e, err := cloudevent.Parse(sc.Bytes())
			if err != nil {
				r.t.Fatalf("not a valid line: %v: %s", err, sc.Text())
			}
			var kv []string
			for _, k := range keys {
				switch k {
				case "actor":
					kv = append(kv, "actor="+e.Actor)
				case "scope":
					kv = append(kv, "scope="+e.Scope)
				default:
					if v, ok := e.Data[k]; ok {
						kv = append(kv, k+"="+v)
					}
				}
			}
			sort.Strings(kv)
			out = append(out, strings.TrimSpace(e.Short()+" "+strings.Join(kv, " ")))
		}
		fh.Close()
	}
	return out
}

func has(t *testing.T, got []string, want ...string) {
	t.Helper()
	all := "\n" + strings.Join(got, "\n") + "\n"
	for _, w := range want {
		if !strings.Contains(all, "\n"+w+"\n") {
			t.Errorf("no %q in\n%s", w, strings.Join(got, "\n"))
		}
	}
}

func hasNo(t *testing.T, got []string, prefix string) {
	t.Helper()
	for _, g := range got {
		if strings.HasPrefix(g, prefix) {
			t.Errorf("%q", g)
		}
	}
}

// change: a script that changes the paths in the job's repo and commits them
func change(repo string, paths ...string) string {
	s := ""
	for _, p := range paths {
		s += fmt.Sprintf("mkdir -p %s/%s && echo changed >> %s/%s\n", repo, filepath.Dir(p), repo, p)
	}
	g := "git -C " + repo + " -c user.name=t -c user.email=t@t "
	return s + g + "add -A && " + g + "commit -q -m fix && " + g + "commit -q --allow-empty -m more\n"
}

var verifyOK = []string{"sh", "-c", "echo verified; exit 0"}

// A run with commits: verify, the merge requested (auth-required); given: the exact head
// fast-forwarded, source.pulled; the install of the changed installed packages only requested,
// given: ppm install; completed with landed merge,install. anfs is never called.
func TestMergeThenInstall(t *testing.T) {
	r := newRig(t)
	kernel := r.origin("kernel", "pcm", "anfs")
	r.script(change("kernel", "packages/pcm/bin", "packages/other/x"))
	r.start()
	rc := r.submit([]string{"merge", "install"}, verifyOK, "kernel")
	r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	m := r.approval(rc.ID, "merge")
	head := gitIn(t, kernel, "rev-parse", "refs/heads/fix-r-1")
	base := gitIn(t, kernel, "rev-parse", "main")
	if m.State != Requested || m.Policy != "person" || len(m.Repos) != 1 || m.Repos[0].Head != head || m.Repos[0].Base != base ||
		m.Repos[0].Commits != 2 || m.Repos[0].Files != 2 || m.Repos[0].Source != "anfs/kernel" || m.Trigger == "" {
		t.Fatalf("%+v", m)
	}
	if got := strings.Join(m.Commands[0], " "); got != "git -C "+kernel+" merge --ff-only "+head {
		t.Errorf("commands %q", got)
	}
	if strings.Join(m.Then, "|") != "install: ppm install anfs/pcm -y" {
		t.Errorf("then %q", m.Then)
	}
	for _, f := range []string{"commits.txt", "diffstat.txt", "verify.log"} {
		b, err := os.ReadFile(filepath.Join(r.l.Store.ApprovalDir(m.ID), f))
		if err != nil || len(b) == 0 {
			t.Errorf("%s: %v", f, err)
		}
	}
	if b, _ := os.ReadFile(filepath.Join(r.l.Store.ApprovalDir(m.ID), "verify.log")); !strings.Contains(string(b), "verified") {
		t.Errorf("verify.log %s", b)
	}
	if gitIn(t, kernel, "rev-parse", "main") != base {
		t.Fatal("merged before an answer")
	}
	r.answer(m, "approve", false)
	r.waitRun(rc.ID, supervise.AuthRequired, "install")
	if gitIn(t, kernel, "rev-parse", "main") != head {
		t.Fatal("not merged")
	}
	i := r.approval(rc.ID, "install")
	if strings.Join(i.Packages, ",") != "anfs/pcm" || len(i.Commands) != 1 {
		t.Errorf("install %+v", i)
	}
	if mm := r.settled(m.ID); mm.NextID != i.ID || mm.Settled == "" || mm.Repos[0].Result != base[:7]+".."+head[:7] {
		t.Errorf("the merge's outcome: next %q settled %q %+v", mm.NextID, mm.Settled, mm.Repos)
	}
	r.answer(i, "approve", false)
	done := r.waitRun(rc.ID, supervise.Completed, "")
	if ii := r.settled(i.ID); ii.Settled == "" || ii.NextID != "" {
		t.Errorf("the install's outcome: settled %q next %q", ii.Settled, ii.NextID)
	}
	if strings.Join(done.Landed, ",") != "merge,install" || len(done.Approvals) != 2 {
		t.Errorf("%+v", done)
	}
	if calls := installCalls(r.f.Calls("ppm")); strings.Join(calls, "|") != "install anfs/pcm -y actor=anfsd" {
		t.Errorf("ppm %v", calls)
	}
	if calls := r.f.Calls("anfs"); len(calls) != 0 {
		t.Errorf("anfs %v", calls)
	}
	ev := r.evs("step", "via", "actor", "policy", "landed", "scope", "result")
	has(t, ev,
		"run.working actor=anfsd scope="+sid+" step=verify",
		"approval.requested actor=anfsd policy=person scope="+sid+" step=merge",
		"run.auth-required actor=anfsd scope="+sid+" step=merge",
		"approval.given actor=shell:person scope="+sid+" step=merge via=cli",
		"run.working actor=anfsd scope="+sid+" step=merge",
		"source.pulled actor=anfsd scope=machine",
		"approval.done actor=anfsd result=kernel="+base[:7]+".."+head[:7]+" scope="+sid+" step=merge",
		"approval.requested actor=anfsd policy=person scope="+sid+" step=install",
		"approval.done actor=anfsd result=installed anfs/pcm scope="+sid+" step=install",
		"run.completed actor=anfsd landed=merge,install scope="+sid,
	)
	merge := r.evs("heads", "bases", "commits", "files", "trigger")
	has(t, merge, "approval.requested bases=kernel="+base+" commits=kernel=2 files=kernel=2 heads=kernel="+head+" trigger=01a169de-e9bb-7000-8000-000000000001")
}

// installCalls: the fake ppm's installs, not its git diff (what installs asks)
func installCalls(calls []string) []string {
	var out []string
	for _, c := range calls {
		if strings.HasPrefix(c, "install ") {
			out = append(out, c)
		}
	}
	return out
}

// installs asks the tools: ppm git diff for a source's packages (install; by hand: its
// package.yml's by_hand:; gone), pcm git diff for its running containers (down and up; down);
// a repo that is no source is not ppm's; a tool that fails is said by hand; go/ is nobody's
func TestInstallsAskTheTools(t *testing.T) {
	r := newRig(t)
	kernel := r.origin("kernel", "pcm", "anfsd", "other")
	os.MkdirAll(filepath.Join(kernel, "containers", "db"), 0o755)
	os.WriteFile(filepath.Join(kernel, "containers", "db", "compose.yml"), []byte("services: {}\n"), 0o644)
	gitIn(t, kernel, "add", "-A")
	gitIn(t, kernel, "commit", "-q", "-m", "db")
	base := gitIn(t, kernel, "rev-parse", "main")
	gitIn(t, kernel, "checkout", "-q", "-b", "work")
	for p, c := range map[string]string{"packages/pcm/lib/x": "2\n", "packages/anfsd/package.yml": "meta:\n  install:\n    by_hand: it restarts the bus\n",
		"containers/ui/compose.yml": "services: {}\n", "containers/idle/compose.yml": "services: {}\n", "go/cmd/anfsd/main.go": "package main\n"} {
		os.MkdirAll(filepath.Join(kernel, filepath.Dir(p)), 0o755)
		os.WriteFile(filepath.Join(kernel, p), []byte(c), 0o644)
	}
	gitIn(t, kernel, "rm", "-rq", "packages/other", "containers/db")
	gitIn(t, kernel, "add", "-A")
	gitIn(t, kernel, "commit", "-q", "-m", "work")
	head := gitIn(t, kernel, "rev-parse", "HEAD")
	r.f.Touch("pcm-running", "ui\ndb\n")
	repo := Repo{Name: "kernel", Origin: kernel, Base: base, Head: head, Source: "anfs/kernel"}
	pkgs, byHand := r.l.installs([]Repo{repo})
	if strings.Join(pkgs, ",") != "anfs/pcm" {
		t.Errorf("pkgs %v", pkgs)
	}
	if got, want := strings.Join(byHand, "\n"), strings.Join([]string{
		"ppm install anfs/anfsd -y (it restarts the bus: by hand)",
		"kernel: anfs/other is gone (" + head + " has no packages/other/package.yml): ppm remove anfs/other, by hand",
		"kernel: containers/db: the range removes it: pcm down db, by hand",
		"kernel: containers/ui: running: pcm down ui && pcm up ui, by hand",
	}, "\n"); got != want {
		t.Errorf("by hand:\n%s\nwant:\n%s", got, want)
	}
	rng := base + ".." + head
	if got := r.f.Calls("ppm"); strings.Join(got, "|") != "git diff --json --repo "+kernel+" "+rng+" actor=anfsd" {
		t.Errorf("ppm %v", got)
	}
	if got := r.f.Calls("pcm"); strings.Join(got, "|") != "git diff --json --repo "+kernel+" "+rng+" actor=anfsd" {
		t.Errorf("pcm %v", got)
	}
	// no source: pcm's only; a tool that fails: said, by hand
	r.f.Touch("pcm-diff-fail", "")
	repo.Source = ""
	pkgs, byHand = r.l.installs([]Repo{repo})
	if len(pkgs) != 0 || len(byHand) != 1 || !strings.HasPrefix(byHand[0], "kernel: the containers to restart are unknown (pcm git diff --json --repo "+kernel+" "+rng+": pcm: git diff failed (as told)): pcm git diff") {
		t.Errorf("pkgs %v by hand %q", pkgs, byHand)
	}
	if len(r.f.Calls("ppm")) != 1 {
		t.Errorf("ppm asked for a repo that is no source: %v", r.f.Calls("ppm"))
	}
	r.f.Touch("ppm-diff-fail", "")
	repo.Source = "anfs/kernel"
	if _, byHand = r.l.installs([]Repo{repo}); len(byHand) != 2 || !strings.HasPrefix(byHand[0], "kernel: what to install is unknown (") {
		t.Errorf("by hand %q", byHand)
	}
}

// auto: requested, given by anfsd (via auto), done, no wait; install skipped (no installed
// package changed)
func TestAutoAndSkippedInstall(t *testing.T) {
	r := newRig(t)
	r.origin("kernel", "pcm")
	r.policy("merge=auto,install=auto,push=person")
	r.script(change("kernel", "README.md"))
	r.start()
	rc := r.submit([]string{"merge", "install"}, verifyOK, "kernel")
	done := r.waitRun(rc.ID, supervise.Completed, "")
	if strings.Join(done.Landed, ",") != "merge" || strings.Join(done.Skipped, ",") != "install" {
		t.Errorf("%+v", done)
	}
	ev := r.evs("step", "via", "actor", "landed", "skipped")
	has(t, ev, "approval.given actor=anfsd step=merge via=auto", "run.completed actor=anfsd landed=merge skipped=install")
	if m := r.settled(r.approval(rc.ID, "merge").ID); strings.Join(m.Skipped, "|") != "install: skipped (the merge changes no installed package)" || m.Settled == "" {
		t.Errorf("skipped %q settled %q", m.Skipped, m.Settled)
	}
	hasNo(t, ev, "run.auth-required")
	if calls := installCalls(r.f.Calls("ppm")); len(calls) != 0 {
		t.Errorf("ppm installed: %v", calls)
	}
}

// a merge that changes a space.yml is the person's whatever the policy, the keys named
func TestSpaceYMLForcesPerson(t *testing.T) {
	r := newRig(t)
	r.origin("kernel")
	r.policy("merge=auto,install=auto,push=person")
	r.script("printf 'id: abcde23456\\nagm: {coordinator: {harness: none}}\\nanfsd: {routes: [x], approvals: {merge: auto}}\\n' > kernel/spaces/space.yml\n" + change("kernel"))
	r.start()
	rc := r.submit([]string{"merge"}, verifyOK, "kernel")
	r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	m := r.approval(rc.ID, "merge")
	if m.Policy != "person (forced: space.yml changed)" || strings.Join(m.SpaceYML, "|") != "kernel: spaces/space.yml (anfsd.approvals, anfsd.routes)" {
		t.Errorf("%q %q", m.Policy, m.SpaceYML)
	}
}

// verify: failing: run.failed reason verify, no request
func TestVerifyFails(t *testing.T) {
	r := newRig(t)
	r.origin("kernel")
	r.script(change("kernel", "README.md"))
	r.start()
	rc := r.submit([]string{"merge"}, []string{"sh", "-c", "echo the tests broke; exit 3"}, "kernel")
	got := r.waitRun(rc.ID, supervise.Failed, "")
	if got.Reason != "verify" || got.Detail != "exit 3: the tests broke" {
		t.Errorf("%s %q", got.Reason, got.Detail)
	}
	if all, _ := r.l.Store.All(); len(all) != 0 {
		t.Errorf("%d approvals", len(all))
	}
	has(t, r.evs("reason"), "run.failed reason=verify")
	// a run with no commits completes as without land:
	r.f.Mode("ok")
	r.job = "fix-r-2"
	rc2 := r.submit([]string{"merge"}, verifyOK, "kernel")
	if c := r.waitRun(rc2.ID, supervise.Completed, ""); len(c.Approvals) != 0 {
		t.Errorf("%+v", c)
	}
}

// refused: approval.refused by the answerer, the run canceled; the job stays
func TestRefused(t *testing.T) {
	r := newRig(t)
	kernel := r.origin("kernel")
	r.script(change("kernel", "README.md"))
	r.start()
	rc := r.submit([]string{"merge", "install"}, verifyOK, "kernel")
	r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	base := gitIn(t, kernel, "rev-parse", "main")
	r.answer(r.approval(rc.ID, "merge"), "refuse", false)
	got := r.waitRun(rc.ID, supervise.Canceled, "")
	if got.By != "shell:person" || got.Reason != "refused" {
		t.Errorf("%+v", got)
	}
	if gitIn(t, kernel, "rev-parse", "main") != base {
		t.Error("merged")
	}
	if _, err := os.Stat(filepath.Join(r.f.Jobs, "fix-r-1", "kernel")); err != nil {
		t.Error("the job went")
	}
	has(t, r.evs("actor", "reason", "by"), "approval.refused actor=shell:person reason=not this way", "run.canceled actor=anfsd by=shell:person reason=refused")
	if a := r.settled(r.approval(rc.ID, "merge").ID); a.Settled == "" {
		t.Error("refused, not settled")
	}
}

// expiry, never by time: the head moved, main diverged, the job gone, the run stopped
func TestExpiry(t *testing.T) {
	for name, c := range map[string]struct {
		do     func(r *rig, kernel string)
		reason string
		state  string
	}{
		"moved": {func(r *rig, kernel string) {
			gitIn(r.t, filepath.Join(r.f.Jobs, "fix-r-1", "kernel"), "commit", "-q", "--allow-empty", "-m", "later")
		}, "moved", supervise.Failed},
		"diverged": {func(r *rig, kernel string) { gitIn(r.t, kernel, "commit", "-q", "--allow-empty", "-m", "elsewhere") }, "diverged", supervise.Failed},
		"gone": {func(r *rig, kernel string) {
			gitIn(r.t, kernel, "worktree", "remove", "--force", filepath.Join(r.f.Jobs, "fix-r-1", "kernel"))
			gitIn(r.t, kernel, "branch", "-q", "-D", "fix-r-1")
			os.RemoveAll(filepath.Join(r.f.Jobs, "fix-r-1"))
		}, "gone", supervise.Failed},
		"canceled": {func(r *rig, kernel string) {
			os.WriteFile(filepath.Join(r.sup.Store.RunDir(r.approvalRun()), "cancel"), []byte("shell:stopper\n"), 0o600)
		}, "canceled", supervise.Canceled},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			kernel := r.origin("kernel")
			r.script(change("kernel", "README.md"))
			r.start()
			rc := r.submit([]string{"merge"}, verifyOK, "kernel")
			r.waitRun(rc.ID, supervise.AuthRequired, "merge")
			c.do(r, kernel)
			r.l.Wake()
			got := r.waitRun(rc.ID, c.state, "")
			a := r.approval(rc.ID, "merge")
			if a.State != Expired || a.Reason != c.reason {
				t.Errorf("%s %s %s", a.State, a.Reason, a.Detail)
			}
			if c.state == supervise.Failed && (got.Reason != "expired" || !strings.HasPrefix(got.Detail, c.reason+": ")) {
				t.Errorf("%s %s", got.Reason, got.Detail)
			}
			if c.state == supervise.Canceled && got.By != "shell:stopper" {
				t.Errorf("by %s", got.By)
			}
			has(t, r.evs("reason"), "approval.expired reason="+c.reason)
		})
	}
}

func (r *rig) approvalRun() string {
	all, _ := r.l.Store.All()
	return all[len(all)-1].Run
}

// an answer given when it no longer holds: expired when anfsd would perform (the main moved
// between the check and the answer is the same check)
func TestExpiredAtPerform(t *testing.T) {
	r := newRig(t)
	kernel := r.origin("kernel")
	r.script(change("kernel", "README.md"))
	r.start()
	rc := r.submit([]string{"merge"}, verifyOK, "kernel")
	r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	m := r.approval(rc.ID, "merge")
	gitIn(t, kernel, "commit", "-q", "--allow-empty", "-m", "elsewhere")
	r.answer(m, "approve", false)
	r.waitRun(rc.ID, supervise.Failed, "")
	if a := r.approval(rc.ID, "merge"); a.State != Expired || a.Reason != "diverged" {
		t.Errorf("%s %s", a.State, a.Reason)
	}
}

// two repos, the second's merge fails: approval.failed naming what merged; nothing rolled back
func TestPartialMerge(t *testing.T) {
	r := newRig(t)
	kernel := r.origin("kernel")
	extensions := r.origin("extensions")
	r.script(change("kernel", "README.md") + change("extensions", "README.md"))
	r.start()
	rc := r.submit([]string{"merge"}, verifyOK, "kernel", "extensions")
	r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	m := r.approval(rc.ID, "merge")
	if len(m.Repos) != 2 {
		t.Fatalf("%+v", m.Repos)
	}
	// extensions's merge cannot write its index
	os.WriteFile(filepath.Join(extensions, ".git", "index.lock"), nil, 0o644)
	r.answer(m, "approve", false)
	got := r.waitRun(rc.ID, supervise.Failed, "")
	if got.Reason != "merge" || !strings.Contains(got.Detail, "merged: kernel=") || !strings.Contains(got.Detail, "nothing rolled back") {
		t.Errorf("%s %q", got.Reason, got.Detail)
	}
	if gitIn(t, kernel, "rev-parse", "main") != m.Repos[0].Head {
		t.Error("kernel not merged")
	}
	if a := r.approval(rc.ID, "merge"); a.State != Failed || a.Reason != "merge" {
		t.Errorf("%s %s", a.State, a.Reason)
	}
}

// the origin off its main, or dirty: failed, nothing merged
func TestOriginNotReady(t *testing.T) {
	r := newRig(t)
	kernel := r.origin("kernel")
	r.script(change("kernel", "README.md"))
	r.start()
	rc := r.submit([]string{"merge"}, verifyOK, "kernel")
	r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	os.WriteFile(filepath.Join(kernel, "README.md"), []byte("local edit\n"), 0o644)
	r.answer(r.approval(rc.ID, "merge"), "approve", false)
	got := r.waitRun(rc.ID, supervise.Failed, "")
	if !strings.Contains(got.Detail, "uncommitted changes: nothing merged") {
		t.Errorf("%q", got.Detail)
	}
}

// push: under push: person only at a terminal; to the origin's remote, main:main
func TestPush(t *testing.T) {
	r := newRig(t)
	kernel := r.origin("kernel")
	bare := filepath.Join(r.root, "remote.git")
	gitIn(t, r.root, "init", "-q", "--bare", "-b", "main", bare)
	gitIn(t, kernel, "remote", "add", "origin", bare)
	gitIn(t, kernel, "push", "-q", "origin", "main")
	r.policy("merge=auto,install=person,push=person")
	r.script(change("kernel", "README.md"))
	r.start()
	rc := r.submit([]string{"merge", "push"}, verifyOK, "kernel")
	r.waitRun(rc.ID, supervise.AuthRequired, "push")
	p := r.approval(rc.ID, "push")
	head := gitIn(t, kernel, "rev-parse", "main")
	if !p.Terminal || p.Repos[0].Head != head || p.Repos[0].Remote != "origin main" || strings.Join(p.Commands[0], " ") != "git -C "+kernel+" push origin main:main" {
		t.Fatalf("%+v", p)
	}
	// not at a terminal: refused, still waiting
	if err := r.answer(p, "approve", false); err == nil || !strings.Contains(err.Error(), "answered only at a terminal") {
		t.Errorf("not at a terminal: %v", err)
	}
	if a, _ := r.l.Store.Load(p.ID); a.State != Requested {
		t.Fatalf("%s", a.State)
	}
	r.answer(p, "approve", true)
	r.waitRun(rc.ID, supervise.Completed, "")
	if gitIn(t, bare, "rev-parse", "main") != head {
		t.Error("not pushed")
	}
	has(t, r.evs("step", "remote", "result"), "approval.requested remote=kernel=origin main step=push", "approval.done result=pushed kernel="+head[:7]+" step=push")
}

// --through: the later steps of the run given with its merge, each its own approval.given
func TestThrough(t *testing.T) {
	r := newRig(t)
	r.origin("kernel", "pcm")
	r.script(change("kernel", "packages/pcm/bin"))
	r.start()
	rc := r.submit([]string{"merge", "install"}, verifyOK, "kernel")
	r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	m := r.approval(rc.ID, "merge")
	r.l.Answer(m.ID, &Answer{Verb: "approve", Actor: "claude:5a52abcd", Via: "cli", Through: "install", At: now()})
	r.waitRun(rc.ID, supervise.Completed, "")
	has(t, r.evs("step", "actor", "through"), "approval.given actor=claude:5a52abcd step=merge through=install", "approval.given actor=claude:5a52abcd step=install through=install")
	hasNo(t, r.evs("step"), "run.auth-required step=install")
}

// anfsd stopped mid-step: a merge whose main equals its head is done (and the next step comes);
// anything else failed (interrupted)
func TestRestartMidStep(t *testing.T) {
	for _, merged := range []bool{true, false} {
		t.Run(fmt.Sprint("merged=", merged), func(t *testing.T) {
			r := newRig(t)
			kernel := r.origin("kernel", "pcm")
			r.script(change("kernel", "packages/pcm/bin"))
			r.start()
			rc := r.submit([]string{"merge", "install"}, verifyOK, "kernel")
			r.waitRun(rc.ID, supervise.AuthRequired, "merge")
			r.cancel()
			r.sup.Wait()
			// as a stop between given and done leaves it
			m := r.approval(rc.ID, "merge")
			m.State, m.Answer = Given, &Answer{Verb: "approve", Actor: "shell:person", Via: "cli"}
			r.l.Store.Save(m)
			if merged {
				gitIn(t, kernel, "merge", "-q", "--ff-only", m.Repos[0].Head)
			}
			// a new anfsd
			r2 := &rig{t: t, f: r.f, root: r.root, events: r.events, sources: r.sources, logs: r.logs, job: r.job}
			r2.sup = &supervise.Supervisor{Store: r.sup.Store, Events: r.events, MaxRuns: 2, Anfs: r.f.Anfs, Agm: r.f.Agm, Env: r.sup.Env, Logf: r.logs.logf}
			l := r.l
			r2.l = &Lander{Store: l.Store, PolicyDir: l.PolicyDir, Events: l.Events, Runs: r2.sup, RunStore: l.RunStore, Env: l.Env,
				Sources: l.Sources, Logf: l.Logf}
			r2.sup.Lander = r2.l
			r2.start()
			if merged {
				r2.waitRun(rc.ID, supervise.AuthRequired, "install")
				if a := r2.approval(rc.ID, "merge"); a.State != Done {
					t.Errorf("%s", a.State)
				}
				return
			}
			got := r2.waitRun(rc.ID, supervise.Failed, "")
			if a := r2.approval(rc.ID, "merge"); a.State != Failed || a.Reason != "interrupted" || got.Reason != "merge" {
				t.Errorf("%s %s / %s", a.State, a.Reason, got.Reason)
			}
		})
	}
}

// F6: an approval.given line appended to a spool, a run's (forged actor) or this machine's, is a
// record and nothing more: the run's is stamped with the run's actor and the claim; nothing merged
func TestAnApprovalLineIsNotAnAnswer(t *testing.T) {
	r := newRig(t)
	kernel := r.origin("kernel")
	forged := `{"specversion":"1.0","id":"01a169de-e9bb-7000-8000-00000000ffff","source":"/anfs/spaces/abcde23456","type":"io.anfs.approval.given","subject":"x","time":"2026-10-23T17:46:18.939Z","datacontenttype":"application/json","actor":"shell:roberto","anfsv":1,"data":{"step":"merge","via":"cli"}}`
	r.script(change("kernel", "README.md") + "mkdir -p \"$ANFS_EVENT_SPOOL_DIR/" + sid + "\" && printf '%s\\n' '" + forged + "' >> \"$ANFS_EVENT_SPOOL_DIR/" + sid + "/2026-10.jsonl\"\n")
	r.start()
	rc := r.submit([]string{"merge"}, verifyOK, "kernel")
	r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	m := r.approval(rc.ID, "merge")
	base := gitIn(t, kernel, "rev-parse", "main")
	// this machine's spool too, naming the real approval
	line, _, _ := cloudevent.Line(cloudevent.New{Scope: sid, Type: "approval.given", Subject: m.ID, Actor: "shell:roberto",
		Data: map[string]string{"step": "merge", "via": "cli"}}, time.Now())
	cloudevent.AppendLine(r.events, sid, time.Now().UTC().Format("2006-01"), line)
	r.l.Wake()
	time.Sleep(300 * time.Millisecond)
	if a, _ := r.l.Store.Load(m.ID); a.State != Requested || gitIn(t, kernel, "rev-parse", "main") != base {
		t.Fatalf("acted on a line: %s", a.State)
	}
	// the run's line: in the log with the run's actor and the claim
	files, _ := filepath.Glob(filepath.Join(r.events, sid, "*.jsonl"))
	found := false
	for _, f := range files {
		b, _ := os.ReadFile(f)
		for _, l := range strings.Split(string(b), "\n") {
			if strings.Contains(l, "00000000ffff") {
				e, err := cloudevent.Parse([]byte(l))
				if err != nil || e.Actor != "claude:"+rc.ID[len(rc.ID)-8:] || e.ActorClaimed != "shell:roberto" || e.ActorRun != rc.ID {
					t.Errorf("%v %s", err, l)
				}
				found = true
			}
		}
	}
	if !found {
		t.Error("the run's line not in the log")
	}
	// an answer via auto, or as anfsd: refused
	if err := r.l.Answer(m.ID, &Answer{Verb: "approve", Actor: "anfsd", Via: "auto", At: now()}); err == nil {
		t.Error("an auto answer taken")
	}
	if a, _ := r.l.Store.Load(m.ID); a.State != Requested {
		t.Fatalf("acted on an auto answer: %s", a.State)
	}
}

// the policy in force: first sight all person (no request); a changed file keeps it and asks
// once; only a terminal's answer puts it in force; a newer change supersedes; back to the one in
// force supersedes; a refused content is not asked again
func TestPolicy(t *testing.T) {
	r := newRig(t)
	r.start()
	sp := func(approvals string) *space.Space {
		file := filepath.Join(r.root, "space.yml")
		os.WriteFile(file, []byte("id: "+sid+"\nanfsd: {"+approvals+"}\n"), 0o644)
		return space.Load(file, "anfs", r.root, space.Env{Home: r.root})
	}
	pending := func() []*Approval {
		all, _ := r.l.Store.All()
		var out []*Approval
		for _, a := range all {
			if a.Step == space.StepPolicy && a.State == Requested {
				out = append(out, a)
			}
		}
		return out
	}
	r.l.Spaces([]*space.Space{sp("")})
	if p, ok := r.l.ReadPolicy(sid); !ok || p.Approvals != "merge=person,install=person,push=person" || len(pending()) != 0 {
		t.Fatalf("%+v %d", p, len(pending()))
	}
	auto := sp("approvals: {merge: auto}")
	r.l.Spaces([]*space.Space{auto})
	r.l.Spaces([]*space.Space{auto})
	ps := pending()
	if len(ps) != 1 || ps[0].Was != "merge=person,install=person,push=person" || ps[0].Now != "merge=auto,install=person,push=person" || !ps[0].Terminal {
		t.Fatalf("%+v", ps)
	}
	if r.l.Accepted(sid)["merge"] != "person" {
		t.Error("in force before the answer")
	}
	r.answer(ps[0], "approve", false) // not at a terminal
	time.Sleep(200 * time.Millisecond)
	if r.l.Accepted(sid)["merge"] != "person" {
		t.Error("in force without a terminal")
	}
	r.answer(ps[0], "approve", true)
	for deadline := time.Now().Add(5 * time.Second); r.l.Accepted(sid)["merge"] != "auto"; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not in force\n%s", r.logs)
		}
	}
	if p, _ := r.l.ReadPolicy(sid); p.By != "shell:person" || p.Approval != ps[0].ID {
		t.Errorf("%+v", p)
	}
	r.l.Spaces([]*space.Space{auto})
	if len(pending()) != 0 {
		t.Error("asked again")
	}
	// a change, then a newer one: the first superseded
	r.l.Spaces([]*space.Space{sp("approvals: {install: auto}")})
	first := pending()[0]
	r.l.Spaces([]*space.Space{sp("approvals: {push: auto}")})
	if a, _ := r.l.Store.Load(first.ID); a.State != Expired || a.Reason != "superseded" || len(pending()) != 1 {
		t.Errorf("%s %s %d", a.State, a.Reason, len(pending()))
	}
	// refused: not asked again for the same content
	ref := pending()[0]
	r.answer(ref, "refuse", false)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if a, _ := r.l.Store.Load(ref.ID); a != nil && a.State == Refused {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not refused\n%s", r.logs)
		}
	}
	r.l.Spaces([]*space.Space{sp("approvals: {push: auto}")})
	if len(pending()) != 0 {
		t.Error("asked again after a refusal")
	}
	// back to the policy in force with one pending: superseded
	r.l.Spaces([]*space.Space{sp("approvals: {install: auto}")})
	p := pending()[0]
	r.l.Spaces([]*space.Space{auto})
	if a, _ := r.l.Store.Load(p.ID); a.State != Expired || a.Reason != "superseded" {
		t.Errorf("%s", a.State)
	}
	// an invalid approvals: is all person, a tightening: in force without asking (anfs-30w1u)
	bad := sp("approvals: {merge: maybe}")
	r.l.Spaces([]*space.Space{bad})
	if ps := pending(); len(ps) != 0 || r.l.Accepted(sid).String() != "merge=person,install=person,push=person" {
		t.Errorf("%+v %s", ps, r.l.Accepted(sid))
	}
	has(t, r.evs("step", "was", "now"), "approval.requested now=merge=auto,install=person,push=person step=policy was=merge=person,install=person,push=person")
}

// a tightening is accepted without asking, the space's own or inherited from a space above it
// (wsm policy ls's rows: a parent's auto to person); only a loosening asks, at a terminal; a
// change that tightens one step and loosens another is a loosening (anfs-30w1u)
func TestPolicyTightening(t *testing.T) {
	r := newRig(t)
	r.start()
	sp := func(approvals string) *space.Space {
		file := filepath.Join(r.root, "space.yml")
		os.WriteFile(file, []byte("id: "+sid+"\nanfsd: {"+approvals+"}\n"), 0o644)
		return space.Load(file, "anfs", r.root, space.Env{Home: r.root})
	}
	pending := func() []*Approval {
		all, _ := r.l.Store.All()
		var out []*Approval
		for _, a := range all {
			if a.Step == space.StepPolicy && a.State == Requested {
				out = append(out, a)
			}
		}
		return out
	}
	r.policy("merge=auto,install=auto,push=person")
	// its own: install auto to person
	r.l.Spaces([]*space.Space{sp("approvals: {merge: auto}")})
	if ps := pending(); len(ps) != 0 || r.l.Accepted(sid).String() != "merge=auto,install=person,push=person" {
		t.Fatalf("%+v %s", ps, r.l.Accepted(sid))
	}
	if p, _ := r.l.ReadPolicy(sid); !strings.HasPrefix(p.By, "anfsd (a tightening") || p.Approval != "" || p.Sha == "" {
		t.Errorf("%+v", p)
	}
	if !strings.Contains(r.logs.String(), "tightened, in force without asking: merge=auto,install=person,push=person (was merge=auto,install=auto,push=person)") {
		t.Errorf("%s", r.logs)
	}
	// inherited: the space says merge: auto, its parent now merge: person (the stricter stands)
	in := sp("approvals: {merge: auto}")
	space.ApplyPolicies([]*space.Space{in}, []space.PolicyRow{
		{Space: "anfs", ID: sid, Field: "anfsd.approvals.merge", Value: "person", From: "root", Declared: "auto"},
		{Space: "anfs", ID: sid, Field: "anfsd.approvals.install", Value: "person", From: "root"},
	}, nil)
	r.l.Spaces([]*space.Space{in})
	if ps := pending(); len(ps) != 0 || r.l.Accepted(sid).String() != "merge=person,install=person,push=person" {
		t.Fatalf("%+v %s", ps, r.l.Accepted(sid))
	}
	// a loosening asks; a tightening after it supersedes the request and is in force
	r.l.Spaces([]*space.Space{sp("approvals: {push: auto}")})
	ps := pending()
	if len(ps) != 1 || ps[0].Now != "merge=person,install=person,push=auto" || !ps[0].Terminal || r.l.Accepted(sid)["push"] != "person" {
		t.Fatalf("%+v %s", ps, r.l.Accepted(sid))
	}
	r.l.Spaces([]*space.Space{sp("")})
	if a, _ := r.l.Store.Load(ps[0].ID); a.State != Expired || a.Reason != "superseded" || len(pending()) != 0 {
		t.Errorf("%s %s %d", a.State, a.Reason, len(pending()))
	}
	// one step tightened, another loosened: asked
	r.policy("merge=auto,install=person,push=person")
	r.l.Spaces([]*space.Space{sp("approvals: {install: auto}")})
	if ps := pending(); len(ps) != 1 || ps[0].Now != "merge=person,install=auto,push=person" || r.l.Accepted(sid).String() != "merge=auto,install=person,push=person" {
		t.Errorf("%+v %s", ps, r.l.Accepted(sid))
	}
}

// agm message send --ask: a merge for a job worked in by hand, the person's, no run; approved, merged
func TestRequestManual(t *testing.T) {
	r := newRig(t)
	kernel := r.origin("kernel", "pcm")
	r.start()
	if _, err := r.l.RequestManual("", "merge", "nope", filepath.Join(r.f.Jobs, "nope"), nil, "shell:t", "", ""); err == nil {
		t.Error("no job")
	}
	// the job's directory as the ask says it (anfs-1e99h Q9: anfsd asks agm nothing): absolute,
	// clean, its last element the job's
	for _, dir := range []string{"", "jobs/hand-1", filepath.Join(r.f.Jobs, "other"), r.f.Jobs + "/x/../hand-1"} {
		if _, err := r.l.RequestManual("", "merge", "hand-1", dir, nil, "shell:t", "", ""); err == nil || !strings.Contains(err.Error(), "is not the job's") {
			t.Errorf("%q: %v", dir, err)
		}
	}
	// a job with a commit, made by the fake anfs
	r.f.Setenv(t)
	if out, err := exec.Command(r.f.Agm, "job", "new", "hand-1", "kernel").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	wt := filepath.Join(r.f.Jobs, "hand-1", "kernel")
	os.WriteFile(filepath.Join(wt, "packages", "pcm", "bin"), []byte("new\n"), 0o644)
	gitIn(t, wt, "commit", "-q", "-am", "by hand")
	if _, err := r.l.RequestManual("", "install", "hand-1", filepath.Join(r.f.Jobs, "hand-1"), nil, "shell:t", "", ""); err != nil {
		t.Errorf("install: %v", err)
	}
	a, err := r.l.RequestManual("", "merge", "hand-1", filepath.Join(r.f.Jobs, "hand-1"), nil, "claude:5a52abcd", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if a.Space != "machine" || a.Policy != "person (a request: agm message send --ask)" || a.RequestedBy != "claude:5a52abcd" || a.Run != "" || a.Verify != nil {
		t.Errorf("%+v", a)
	}
	r.answer(a, "approve", false)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if b, _ := r.l.Store.Load(a.ID); b.State == Done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not done\n%s", r.logs)
		}
	}
	if gitIn(t, kernel, "rev-parse", "main") != gitIn(t, kernel, "rev-parse", "hand-1") {
		t.Error("not merged")
	}
	if _, err := r.l.RequestManual("", "push", "hand-1", filepath.Join(r.f.Jobs, "hand-1"), nil, "shell:t", "", ""); err == nil || !strings.Contains(err.Error(), "has a remote origin") {
		t.Errorf("push without a remote: %v", err)
	}
	has(t, r.evs("step", "scope", "actor"), "approval.requested actor=anfsd scope=machine step=merge", "approval.done actor=anfsd scope=machine step=merge")
	if b := r.settled(a.ID); b.Settled == "" {
		t.Error("not settled")
	}
	// made from a space (the requester's): its events in that space, the space's path on them
	gitIn(t, wt, "commit", "-q", "--allow-empty", "-m", "more by hand")
	s, err := r.l.RequestManual("", "merge", "hand-1", filepath.Join(r.f.Jobs, "hand-1"), nil, "claude:5a52abcd", sid, "anfs")
	if err != nil {
		t.Fatal(err)
	}
	if s.Space != "anfs" || s.SpaceID != sid {
		t.Errorf("%s %s", s.Space, s.SpaceID)
	}
	r.answer(s, "refuse", false)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if b, _ := r.l.Store.Load(s.ID); b.Settled != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not settled\n%s", r.logs)
		}
	}
	has(t, r.evs("step", "scope"), "approval.requested scope="+sid+" step=merge", "approval.refused scope="+sid+" step=merge")
	files, _ := filepath.Glob(filepath.Join(r.events, sid, "*.jsonl"))
	if len(files) == 0 {
		t.Fatal("no events in the space")
	}
	if b, _ := os.ReadFile(files[0]); !strings.Contains(string(b), `"spacepath":"anfs"`) {
		t.Errorf("no spacepath: %s", b)
	}
}

// unhandled work: a dismissal from the inbox is inbox.dismissed with the answerer; a held run is
// canceled by it; one that is not from the inbox is refused
func TestDismiss(t *testing.T) {
	r := newRig(t)
	r.start()
	rej := &supervise.Record{ID: supervise.NewID(), Route: "fix-core-report", Space: "anfs", SpaceID: sid, Event: "01a169de-e9bb-7000-8000-000000000001",
		EventType: "report.created", Subject: "r-1", State: supervise.Rejected, Reason: "stale"}
	r.sup.Store.Save(rej)
	if err := r.l.Dismiss(rej.ID, &Answer{Verb: "dismiss", Actor: "shell:person", Via: "cli", Reason: "old news", At: now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(DismissedFile(r.sup.Store, rej.ID)); err != nil {
		t.Fatalf("not dismissed\n%s", r.logs)
	}
	if err := r.l.Dismiss(rej.ID, &Answer{Verb: "dismiss", Actor: "shell:person", Via: "cli", At: now()}); err == nil || !strings.Contains(err.Error(), "dismissed already") {
		t.Errorf("twice: %v", err)
	}
	forged := &supervise.Record{ID: supervise.NewID(), Route: "fix-core-report", Space: "anfs", SpaceID: sid, Event: "e", State: supervise.Rejected, Reason: "loop"}
	r.sup.Store.Save(forged)
	if err := r.l.Dismiss(forged.ID, &Answer{Verb: "dismiss", Actor: "anfsd", Via: "auto", At: now()}); err == nil {
		t.Error("anfsd's dismissal taken")
	}
	done := &supervise.Record{ID: supervise.NewID(), Route: "fix-core-report", Space: "anfs", SpaceID: sid, Event: "e", State: supervise.Completed}
	r.sup.Store.Save(done)
	if err := r.l.Dismiss(done.ID, &Answer{Verb: "dismiss", Actor: "shell:person", Via: "cli", At: now()}); err == nil || !strings.Contains(err.Error(), "not unhandled work") {
		t.Errorf("completed: %v", err)
	}
	ev := r.evs("actor", "reason", "rule", "trigger", "via")
	has(t, ev, "inbox.dismissed actor=shell:person reason=old news rule=fix-core-report trigger=01a169de-e9bb-7000-8000-000000000001 via=cli")
	if strings.Count(strings.Join(ev, "\n"), "inbox.dismissed") != 1 {
		t.Errorf("%v", ev)
	}
}

// changedKeys (anfs-98gdy): a change inside a block is named by the block's key (anfsd.approvals),
// a block added or removed by itself, any other key by itself; every document of the file
func TestChangedKeys(t *testing.T) {
	before := "id: abcde23456\n---\nrepositories: [a]\nagm:\n  coordinator: {harness: claude}\n  mcp: []\nanfsd:\n  approvals: {merge: person}\n  routes: []\n"
	for after, want := range map[string]string{
		before: "",
		"id: abcde23456\n---\nrepositories: [a]\nagm:\n  coordinator: {harness: claude}\n  mcp: []\nanfsd:\n  approvals: {merge: auto}\n  routes: []\n":                       "anfsd.approvals",
		"id: abcde23456\n---\nrepositories: [a, b]\nagm:\n  coordinator: {model: other}\n  mcp: []\nanfsd:\n  routes: []\n  dispatcher: none\n":                               "agm.coordinator, anfsd.approvals, anfsd.dispatcher, repositories",
		"id: abcde23456\n---\nrepositories: [a]\nagm:\n  coordinator: {harness: claude}\n  mcp: []\n":                                                                         "anfsd",
		"id: abcde23456\n---\nrepositories: [a]\nagm:\n  coordinator: {harness: claude}\n  mcp: []\nanfsd: none\n":                                                            "anfsd",
		"id: abcde23456\n---\nrepositories: [a]\nagm:\n  coordinator: {harness: claude}\n  mcp: []\nanfsd:\n  approvals: {merge: person}\n  routes: []\npsm: {skills: [x]}\n": "psm",
	} {
		if got := strings.Join(changedKeys(before, after), ", "); got != want {
			t.Errorf("%q: %q, want %q", after, got, want)
		}
	}
}
