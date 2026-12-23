// Package land is anfsd's landing (agents/04): what follows a dispatched run that ends with
// commits, as approvals. One noun for every step: an approval is requested (approval.requested,
// the run auth-required), answered (approval.given, approval.refused) and performed by anfsd
// (approval.done, approval.failed), or expires (approval.expired) when what was asked no longer
// holds. Steps: merge, install and push (a rule's land:, in that order, each requested when the
// one before is done) and policy (a change to a space's approvals:).
//
// Records: ~/.local/state/anfsd/approvals/<id>/ (approval.json, commits.txt, diffstat.txt,
// verify.log, step.log, answer.json). The policy in force: ~/.local/state/anfsd/policy/<space
// id>.json, the one the person last accepted (a space first seen gets all person).
//
// An answer arrives only through the inbox path: answer.json, made exclusively by anfsd inbox
// answer (anfs inbox approve|refuse, the ui through its grant) outside any run, read here when
// anfsd is woken (SIGUSR1) and at start. anfsd never acts on an approval.* event it reads: such a
// line is a record. Every approval.* event is written here, the answer's actor set from the
// answer, never copied from a line someone else wrote. Under policy auto anfsd answers itself
// (actor anfsd, via auto): the same path with another answerer. Nothing is polled: answers on a
// signal, expiry when anfsd would perform, at each rule load and on each wake.
package land

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"context"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/harness"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
	"github.com/google/uuid"
)

// Who anfsd is in the events it writes.
const actorAnfsd = "anfsd"

// Lander requests, answers (auto), performs and expires approvals. Fill the fields, then Start
// (the daemon), or use RequestManual alone (anfsd inbox ask).
type Lander struct {
	Store     Store
	PolicyDir string
	Events    string                // the spool
	Runs      *supervise.Supervisor // nil: no runs to drive (anfsd inbox ask)
	RunStore  supervise.Store
	Env       []string // what the steps' commands run with (anfsd's own; nil: the process's)
	// Sources is ANFS_SOURCES_HOME: an origin at <Sources>/<org>/<label> is the source <org>/<label>
	// (source.updated, ppm install, anfs report close --source)
	Sources string
	// PpmInstalled is ppm's trackers' directory: <dir>/<source>/<name>.yml per installed package
	PpmInstalled string
	Logf         func(string, ...any)
	// StepTimeout is one command's limit (ppm install, git push); 30 min
	StepTimeout time.Duration
	// Summary is the inbox's summary.json (agents/06b), poked after each Process (a dismissal
	// renames a file and saves no record); nil: none
	Summary *Summary
	// Agm is the agm program (agm work path: a job a session worked in by hand); "" is agm on PATH
	Agm string

	mu   sync.Mutex
	wake chan struct{}
}

func (l *Lander) logf(f string, a ...any) {
	if l.Logf != nil {
		l.Logf(f, a...)
	}
}

func (l *Lander) stepTimeout() time.Duration {
	if l.StepTimeout > 0 {
		return l.StepTimeout
	}
	return 30 * time.Minute
}

// Start recovers what a stop interrupted, then acts on answers on each Wake until ctx is done.
func (l *Lander) Start(ctx context.Context) {
	l.mu.Lock()
	if l.wake == nil {
		l.wake = make(chan struct{}, 1)
	}
	wake := l.wake
	l.mu.Unlock()
	l.Recover()
	l.Process()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-wake:
				l.Process()
			}
		}
	}()
}

// Wake has the lander read answers and check what waits (SIGUSR1, a rule load).
func (l *Lander) Wake() {
	l.mu.Lock()
	w := l.wake
	l.mu.Unlock()
	if w == nil {
		return
	}
	select {
	case w <- struct{}{}:
	default:
	}
}

func newID() string { return uuid.Must(uuid.NewV7()).String() }

// --- events ---------------------------------------------------------------------------------------

// emit an approval.* (or inbox.*) event: into the approval's space, subject its id, actor anfsd
// or the answerer; a value too long is cut until the line fits
func (l *Lander) emit(a *Approval, typ string, by *Answer, data map[string]string) string {
	d := map[string]string{"step": a.Step}
	if a.Run != "" {
		d["run"], d["rule"], d["job"] = a.Run, a.Rule, a.Job
	} else if a.Job != "" {
		d["job"] = a.Job
	}
	for k, v := range data {
		if v != "" {
			d[k] = v
		}
	}
	return l.emitEvent(a.SpaceID, a.Space, typ, a.ID, by, d)
}

func (l *Lander) emitEvent(scope, spacePath, typ, subject string, by *Answer, d map[string]string) string {
	n := cloudevent.New{Scope: scope, Type: typ, Subject: subject, Actor: actorAnfsd, Data: d}
	if scope != "machine" && scope != "" {
		n.SpacePath = spacePath
	}
	if by != nil {
		n.Actor = by.Actor
		if by.ActorRole != "" {
			n.ActorSpace, n.ActorRole = by.ActorSpace, by.ActorRole
		}
	}
	for {
		ev, err := cloudevent.Append(l.Events, n)
		if err == nil {
			return ev.ID
		}
		if !strings.Contains(err.Error(), "over") {
			l.logf("%s %s not recorded: %v", typ, subject, err)
			return ""
		}
		k, longest := "", 0
		for key, v := range d {
			if len(v) > longest {
				k, longest = key, len(v)
			}
		}
		if longest <= 64 {
			l.logf("%s %s not recorded: %v", typ, subject, err)
			return ""
		}
		d[k] = harness.Cut(d[k], longest/2)
	}
}

func joinRepos(rs []Repo, f func(Repo) string) string {
	var out []string
	for _, r := range rs {
		if v := f(r); v != "" {
			out = append(out, r.Name+"="+v)
		}
	}
	return strings.Join(out, ",")
}

func requestData(a *Approval) map[string]string {
	d := map[string]string{"to": a.To, "policy": a.Policy, "trigger": a.Trigger, "report": a.Report}
	names := make([]string, 0, len(a.Repos))
	for _, r := range a.Repos {
		names = append(names, r.Name)
	}
	switch a.Step {
	case space.StepMerge:
		d["repos"] = strings.Join(names, ",")
		d["bases"] = joinRepos(a.Repos, func(r Repo) string { return r.Base })
		d["heads"] = joinRepos(a.Repos, func(r Repo) string { return r.Head })
		d["commits"] = joinRepos(a.Repos, func(r Repo) string { return fmt.Sprint(r.Commits) })
		d["files"] = joinRepos(a.Repos, func(r Repo) string { return fmt.Sprint(r.Files) })
	case space.StepInstall:
		d["packages"] = strings.Join(a.Packages, ",")
	case space.StepPush:
		d["repos"] = strings.Join(names, ",")
		d["remote"] = joinRepos(a.Repos, func(r Repo) string { return r.Remote })
	case space.StepPolicy:
		d["was"], d["now"] = a.Was, a.Now
	}
	return d
}

// --- requests -------------------------------------------------------------------------------------

// request records a and emits approval.requested; then the answer when it is not the person's to
// give (auto, or a --through given before), else the run waits (auth-required). l.mu held.
func (l *Lander) request(a *Approval) error {
	if a.ID == "" {
		a.ID = newID()
	}
	a.State, a.Requested, a.To = Requested, now(), "person"
	if a.Commands == nil {
		a.Commands = [][]string{}
	}
	if err := l.Store.Save(a); err != nil {
		return err
	}
	a.Event = l.emit(a, "approval.requested", nil, requestData(a))
	if err := l.Store.Save(a); err != nil {
		return err
	}
	l.logf("approval %s: %s requested (%s)%s", a.ID, a.Step, a.Policy, map[bool]string{true: " for run " + a.Run, false: ""}[a.Run != ""])
	// what no longer holds already (a main that moved past the job) expires at once
	if reason, detail := l.check(a); reason != "" {
		l.expire(a, reason, detail)
		return nil
	}
	if ans := l.preGiven(a); ans != nil {
		l.give(a, ans)
		return nil
	}
	if a.Run != "" && l.Runs != nil {
		if err := l.Runs.LandWaiting(a.Run, a.Step, a.ID); err != nil {
			l.logf("approval %s: run %s: %v", a.ID, a.Run, err)
		}
	}
	return nil
}

// preGiven: anfsd's own answer under auto, or the --through of an earlier step of the run
func (l *Lander) preGiven(a *Approval) *Answer {
	if a.Policy == space.PolicyAuto && !a.Terminal {
		return &Answer{Verb: "approve", Actor: actorAnfsd, Via: "auto", At: now()}
	}
	if a.Run == "" || a.Step == space.StepMerge || a.Step == space.StepPolicy {
		return nil
	}
	all, _ := l.Store.All()
	for i := len(all) - 1; i >= 0; i-- {
		p := all[i]
		if p.Run != a.Run || p.ID == a.ID || p.Answer == nil || p.Answer.Through == "" {
			continue
		}
		if stepIdx(a.Step) > stepIdx(p.Answer.Through) || (a.Terminal && !p.Answer.Terminal) {
			return nil
		}
		ans := *p.Answer
		ans.From, ans.At = p.ID, now()
		return &ans
	}
	return nil
}

func stepIdx(s string) int {
	for i, x := range space.Steps {
		if x == s {
			return i
		}
	}
	return -1
}

// Hand takes a run whose harness exited 0 with commits and whose verify: passed: its merge is
// requested (supervise.Lander).
func (l *Lander) Hand(r *supervise.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	a, err := l.newMerge(r)
	if err != nil {
		return err
	}
	return l.request(a)
}

func fromRun(r *supervise.Record, step string) *Approval {
	a := &Approval{ID: newID(), Step: step, Space: r.Space, SpaceID: r.SpaceID, Run: r.ID, Rule: r.Rule, Job: r.Job,
		JobDir: r.Cwd, Trigger: r.Event, TriggerType: r.EventType}
	if strings.HasPrefix(r.EventType, "report.") {
		a.Report = r.Subject
	}
	return a
}

// newMerge: a run's merge, for each of its repos with commits: the shas, the counts, the commits
// and the diffstat, the space.yml files it changes (forced person), the exact commands, what the
// next steps would run
func (l *Lander) newMerge(r *supervise.Record) (*Approval, error) {
	a := fromRun(r, space.StepMerge)
	repos, err := readJob(r.Cwd)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, n := range r.Repos {
		if r.Commits[n] > 0 {
			names = append(names, n)
		}
	}
	if err := l.mergeRepos(a, repos, names); err != nil {
		return nil, err
	}
	accepted := l.Accepted(r.SpaceID)
	a.Policy = accepted[space.StepMerge]
	if len(a.SpaceYML) > 0 {
		a.Policy = space.PolicyPerson + " (forced: space.yml changed)"
	}
	a.Next = append([]string(nil), r.Land[1:]...)
	pkgs, byHand := l.installs(a.Repos)
	a.ByHand = byHand
	installs := containsStep(a.Next, space.StepInstall) && len(pkgs) > 0
	if a.Report != "" && !installs {
		a.Close, a.ByHand = l.closeCmd(a, a.ByHand)
	}
	for _, s := range a.Next {
		switch s {
		case space.StepInstall:
			if len(pkgs) == 0 {
				a.Then = append(a.Then, "install: skipped (the merge changes no installed package)")
				continue
			}
			for _, p := range pkgs {
				a.Then = append(a.Then, "install: ppm install "+p+" -y")
			}
			if a.Report != "" {
				if c, _ := l.closeCmd(a, nil); c != nil {
					a.Then = append(a.Then, "install: then "+strings.Join(c, " "))
				}
			}
		case space.StepPush:
			for _, rp := range a.Repos {
				if rem := l.remoteOf(rp); rem != "" {
					a.Then = append(a.Then, fmt.Sprintf("push: git -C %s push origin %s:%s (%s)", rp.Origin, rp.Main, rp.Main, accepted[space.StepPush]))
				}
			}
		}
	}
	a.Verify = &Verify{Argv: r.Verify, Log: "verify.log"}
	if b, err := os.ReadFile(l.RunStore.VerifyLog(r.ID)); err == nil {
		os.MkdirAll(l.Store.ApprovalDir(a.ID), 0o700)
		os.WriteFile(filepath.Join(l.Store.ApprovalDir(a.ID), "verify.log"), b, 0o600)
	}
	return a, nil
}

// mergeRepos fills a merge's repos, commands, space.yml changes, commits.txt and diffstat.txt
func (l *Lander) mergeRepos(a *Approval, repos map[string]jobRepo, names []string) error {
	var commits, stat strings.Builder
	for _, n := range names {
		jr, ok := repos[n]
		if !ok {
			return fmt.Errorf("the job's .job.yml has no repo %s", n)
		}
		rp, log, st, err := l.repoOf(a.Job, jr)
		if err != nil {
			return err
		}
		if rp.Commits == 0 {
			continue
		}
		a.Repos = append(a.Repos, rp)
		a.Commands = append(a.Commands, []string{"git", "-C", rp.Origin, "merge", "--ff-only", rp.Head})
		a.SpaceYML = append(a.SpaceYML, l.spaceYMLChanges(rp, l.changed(rp))...)
		fmt.Fprintf(&commits, "%s %s..%s\n%s\n\n", rp.Name, short(rp.Base), short(rp.Head), log)
		fmt.Fprintf(&stat, "%s\n%s\n\n", rp.Name, st)
	}
	if len(a.Repos) == 0 {
		return errors.New("nothing to merge: no repo of the job has commits that main has not")
	}
	d := l.Store.ApprovalDir(a.ID)
	if err := os.MkdirAll(d, 0o700); err != nil {
		return err
	}
	os.WriteFile(filepath.Join(d, "commits.txt"), []byte(commits.String()), 0o600)
	os.WriteFile(filepath.Join(d, "diffstat.txt"), []byte(stat.String()), 0o600)
	return nil
}

func short(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

func containsStep(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

// closeCmd: anfs report close for the run's report, with the first merged source's head
func (l *Lander) closeCmd(a *Approval, byHand []string) ([]string, []string) {
	for _, r := range a.Repos {
		if r.Source != "" {
			return []string{"anfs", "report", "close", a.Report, "--commit", r.Head, "--source", r.Source}, byHand
		}
	}
	return nil, append(byHand, "anfs report close "+a.Report+" --commit <sha> --source <source>: no merged repo is a source")
}

// CloseReport closes a run's report for its verdict (supervise's outcomes: already-fixed,
// not-a-bug): anfs report close <id> --reason R as anfsd, with --commit and --source when the
// reason names a commit on the main of a source among the job's repos (a commit named that is
// not: an error, the person's). What it did, or why not.
func (l *Lander) CloseReport(r *supervise.Record, reason, commit string) (string, error) {
	argv := []string{"anfs", "report", "close", r.Subject, "--reason", reason}
	said := "closed " + r.Subject
	if commit != "" {
		src, full, err := l.commitSource(r, commit)
		if err != nil {
			return "", err
		}
		argv = append(argv, "--commit", full, "--source", src)
		said += " (" + src + " " + short(full) + ")"
	}
	if _, err := l.out(l.stepTimeout(), "", argv...); err != nil {
		return "", err
	}
	l.logf("run %s (%s): %s", r.ID, r.Rule, said)
	return said, nil
}

// commitSource: the source among the job's repos whose main has the commit, and its full sha
func (l *Lander) commitSource(r *supervise.Record, commit string) (string, string, error) {
	repos, err := readJob(r.Cwd)
	if err != nil {
		return "", "", fmt.Errorf("commit %s: %v", commit, err)
	}
	for _, name := range r.Repos {
		jr, ok := repos[name]
		src := space.SourceID(l.Sources, jr.Origin)
		if !ok || src == "" {
			continue
		}
		full := l.rev(jr.Origin, commit)
		if full != "" && l.isAncestor(jr.Origin, full, "refs/heads/"+jr.Main) {
			return src, full, nil
		}
	}
	return "", "", fmt.Errorf("commit %s is not on the main of a source of the job (%s)", commit, strings.Join(r.Repos, ", "))
}

// next requests the run's next step after a (or completes the run); l.mu held
func (l *Lander) next(a *Approval) {
	if a.Run == "" || l.Runs == nil {
		return
	}
	steps := append([]string(nil), a.Next...)
	for len(steps) > 0 {
		step := steps[0]
		steps = steps[1:]
		b := &Approval{ID: newID(), Step: step, Space: a.Space, SpaceID: a.SpaceID, Run: a.Run, Rule: a.Rule, Job: a.Job,
			JobDir: a.JobDir, Trigger: a.Trigger, TriggerType: a.TriggerType, Report: a.Report, Next: steps}
		accepted := l.Accepted(a.SpaceID)
		b.Policy = accepted[step]
		switch step {
		case space.StepInstall:
			b.Repos = a.Repos
			b.Packages, b.ByHand = l.installs(a.Repos)
			if len(b.Packages) == 0 {
				l.Runs.LandNote(a.Run, func(r *supervise.Record) { r.Skipped = append(r.Skipped, step) })
				a.Skipped = append(a.Skipped, step+": skipped (the merge changes no installed package)")
				l.logf("run %s: install skipped: the merge changes no installed package", a.Run)
				continue
			}
			for _, p := range b.Packages {
				b.Commands = append(b.Commands, []string{"ppm", "install", p, "-y"})
			}
			if b.Report != "" {
				b.Close, b.ByHand = l.closeCmd(b, b.ByHand)
			}
		case space.StepPush:
			for _, r := range a.Repos {
				r.Result = ""
				if r.Remote = l.remoteOf(r); r.Remote == "" {
					b.ByHand = append(b.ByHand, r.Name+": no remote origin to push to")
					continue
				}
				b.Repos = append(b.Repos, r)
				b.Commands = append(b.Commands, []string{"git", "-C", r.Origin, "push", "origin", r.Main + ":" + r.Main})
			}
			if len(b.Repos) == 0 {
				l.Runs.LandNote(a.Run, func(r *supervise.Record) { r.Skipped = append(r.Skipped, step) })
				a.Skipped = append(a.Skipped, step+": skipped (no repo has a remote origin)")
				continue
			}
			b.Terminal = b.Policy == space.PolicyPerson
		default:
			l.logf("run %s: land step %q unknown, skipped", a.Run, step)
			continue
		}
		a.NextID = b.ID
		if err := l.request(b); err != nil {
			a.NextID = ""
			l.logf("run %s: %s not requested: %v", a.Run, step, err)
			l.Runs.LandEnd(a.Run, supervise.Failed, step, "not requested: "+err.Error(), "")
		}
		return
	}
	l.Runs.LandEnd(a.Run, supervise.Completed, "", "", "")
}

// RequestManual is anfs inbox ask: a step for a job a session worked in by hand, with no run,
// no rule and no verify:, always the person's. merge: the job's repos (or those named) with
// commits; install: the installed packages the job's branches change since they were cut; push:
// the origins' main as it is now. Its events are in the space the request was made from (sid and
// spath, the requester's space: its coordinator hears the outcome), else this machine's ("").
func (l *Lander) RequestManual(step, job string, names []string, by, sid, spath string) (*Approval, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	agm := l.Agm
	if agm == "" {
		agm = "agm"
	}
	o, err := l.out(time.Minute, "", agm, "work", "path", job)
	if err != nil {
		return nil, fmt.Errorf("no job %s: %v", job, err)
	}
	dir := strings.TrimSpace(o)
	repos, err := readJob(dir)
	if err != nil {
		return nil, err
	}
	if len(names) == 0 {
		for n := range repos {
			names = append(names, n)
		}
		sort.Strings(names)
	}
	a := &Approval{ID: newID(), Step: step, Space: "machine", SpaceID: "machine", Job: job, JobDir: dir, RequestedBy: by,
		Policy: space.PolicyPerson + " (a request: anfs inbox ask)"}
	if sid != "" && sid != "machine" {
		a.SpaceID, a.Space = sid, spath
		if a.Space == "" {
			a.Space = sid
		}
	}
	switch step {
	case space.StepMerge:
		if err := l.mergeRepos(a, repos, names); err != nil {
			return nil, err
		}
		pkgs, byHand := l.installs(a.Repos)
		a.ByHand = byHand
		for _, p := range pkgs {
			a.Then = append(a.Then, "install (anfs inbox ask install): ppm install "+p+" -y")
		}
	case space.StepInstall:
		for _, n := range names {
			jr, ok := repos[n]
			if !ok {
				return nil, fmt.Errorf("job %s has no repo %s", job, n)
			}
			head := l.rev(jr.Origin, "refs/heads/"+job)
			if head == "" || jr.Base == "" {
				continue
			}
			r := Repo{Name: n, Origin: jr.Origin, Main: jr.Main, Base: jr.Base, Head: head}
			r.Source = space.SourceID(l.Sources, r.Origin)
			a.Repos = append(a.Repos, r)
		}
		a.Packages, a.ByHand = l.installs(a.Repos)
		if len(a.Packages) == 0 {
			return nil, fmt.Errorf("job %s changes no installed package", job)
		}
		for _, p := range a.Packages {
			a.Commands = append(a.Commands, []string{"ppm", "install", p, "-y"})
		}
	case space.StepPush:
		for _, n := range names {
			jr, ok := repos[n]
			if !ok {
				return nil, fmt.Errorf("job %s has no repo %s", job, n)
			}
			r := Repo{Name: n, Origin: jr.Origin, Main: jr.Main, Head: l.rev(jr.Origin, "refs/heads/"+jr.Main)}
			if r.Remote = l.remoteOf(r); r.Remote == "" || r.Head == "" {
				a.ByHand = append(a.ByHand, n+": no remote origin to push to")
				continue
			}
			a.Repos = append(a.Repos, r)
			a.Commands = append(a.Commands, []string{"git", "-C", r.Origin, "push", "origin", r.Main + ":" + r.Main})
		}
		if len(a.Repos) == 0 {
			return nil, fmt.Errorf("no repo of job %s has a remote origin", job)
		}
		a.Terminal = true
	default:
		return nil, fmt.Errorf("%q: merge, install or push", step)
	}
	if err := l.request(a); err != nil {
		return nil, err
	}
	return a, nil
}

// --- answers --------------------------------------------------------------------------------------

// give: approval.given with the answerer's actor, then the step. l.mu held.
func (l *Lander) give(a *Approval, ans *Answer) {
	a.State, a.Answer, a.Answered = Given, ans, now()
	l.Store.Save(a)
	d := map[string]string{"via": ans.Via, "through": ans.Through}
	if ans.From != "" {
		d["through"], d["from"] = ans.Through, ans.From
	}
	l.emit(a, "approval.given", ans, d)
	l.logf("approval %s: %s given by %s (%s)", a.ID, a.Step, ans.Actor, ans.Via)
	l.perform(a)
}

// refuse: approval.refused; the run is canceled, its job stays
func (l *Lander) refuse(a *Approval, ans *Answer) {
	a.State, a.Answer, a.Answered, a.Ended = Refused, ans, now(), now()
	a.Reason = harness.Cut(ans.Reason, 500)
	l.Store.Save(a)
	l.emit(a, "approval.refused", ans, map[string]string{"via": ans.Via, "reason": a.Reason})
	l.logf("approval %s: %s refused by %s", a.ID, a.Step, ans.Actor)
	if a.Run != "" && l.Runs != nil {
		l.Runs.LandEnd(a.Run, supervise.Canceled, "refused", a.Reason, ans.Actor)
	}
	l.settle(a)
}

// expire: what was asked no longer holds (moved, diverged, gone, canceled, superseded)
func (l *Lander) expire(a *Approval, reason, detail string) {
	a.State, a.Reason, a.Detail, a.Ended = Expired, reason, harness.Cut(detail, 500), now()
	l.Store.Save(a)
	l.emit(a, "approval.expired", nil, map[string]string{"reason": reason, "detail": a.Detail})
	l.logf("approval %s: %s expired (%s)", a.ID, a.Step, reason)
	defer l.settle(a)
	if a.Run == "" || l.Runs == nil {
		return
	}
	if reason == "canceled" {
		by, _ := l.RunStore.Canceled(a.Run)
		l.Runs.LandEnd(a.Run, supervise.Canceled, "", "", by)
		return
	}
	l.Runs.LandEnd(a.Run, supervise.Failed, "expired", reason+": "+detail, "")
}

// fail: performing failed (reason the step, or interrupted); nothing is rolled back
func (l *Lander) fail(a *Approval, reason, detail string) {
	a.State, a.Reason, a.Detail, a.Ended = Failed, reason, harness.Cut(detail, 500), now()
	l.Store.Save(a)
	l.emit(a, "approval.failed", nil, map[string]string{"reason": reason, "detail": a.Detail})
	l.logf("approval %s: %s failed (%s): %s", a.ID, a.Step, reason, detail)
	if a.Run != "" && l.Runs != nil {
		l.Runs.LandEnd(a.Run, supervise.Failed, a.Step, detail, "")
	}
	l.settle(a)
}

// check: why a requested approval no longer holds, or ""
func (l *Lander) check(a *Approval) (string, string) {
	if a.Run != "" {
		if by, ok := l.RunStore.Canceled(a.Run); ok {
			return "canceled", "agm run stop by " + by
		}
	}
	switch a.Step {
	case space.StepMerge:
		if a.JobDir != "" {
			if _, err := os.Stat(a.JobDir); err != nil {
				return "gone", "the job " + a.Job + " was removed"
			}
		}
		for _, r := range a.Repos {
			tip := l.rev(r.Origin, "refs/heads/"+a.Job)
			switch {
			case tip == "":
				return "gone", fmt.Sprintf("%s: no branch %s", r.Name, a.Job)
			case tip != r.Head:
				return "moved", fmt.Sprintf("%s: %s is at %s, not the approved %s", r.Name, a.Job, short(tip), short(r.Head))
			}
			if main := l.rev(r.Origin, "refs/heads/"+r.Main); main == "" || !l.isAncestor(r.Origin, main, r.Head) {
				return "diverged", fmt.Sprintf("%s: %s moved to %s, and %s is no fast-forward of it", r.Name, r.Main, short(main), short(r.Head))
			}
		}
	case space.StepPush:
		for _, r := range a.Repos {
			if main := l.rev(r.Origin, "refs/heads/"+r.Main); main != r.Head {
				return "moved", fmt.Sprintf("%s: %s is at %s, not the approved %s", r.Name, r.Main, short(main), short(r.Head))
			}
		}
	}
	return "", ""
}

// Process reads the answers waiting and checks what waits; then the dismissals. On every Wake.
func (l *Lander) Process() {
	l.mu.Lock()
	defer l.mu.Unlock()
	all, err := l.Store.All()
	if err != nil {
		l.logf("approvals: %v", err)
	}
	for _, a := range all {
		if a.State != Requested {
			continue
		}
		if reason, detail := l.check(a); reason != "" {
			l.expire(a, reason, detail)
			continue
		}
		f := l.Store.AnswerFile(a.ID)
		ans, err := ReadAnswer(f)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err == nil {
			err = l.validAnswer(a, ans)
		}
		if err != nil {
			// kept beside the record, never acted on
			os.Rename(f, filepath.Join(l.Store.ApprovalDir(a.ID), fmt.Sprintf("answer.refused.%d.json", time.Now().UnixNano())))
			l.logf("approval %s: an answer refused: %v", a.ID, err)
			continue
		}
		if ans.Verb == "refuse" {
			l.refuse(a, ans)
		} else {
			l.give(a, ans)
		}
	}
	l.dismissals()
	l.Summary.Poke()
}

// validAnswer: what the inbox path wrote, checked again here
func (l *Lander) validAnswer(a *Approval, ans *Answer) error {
	switch {
	case ans.Verb != "approve" && ans.Verb != "refuse":
		return fmt.Errorf("verb %q", ans.Verb)
	case ans.Via != "cli" && ans.Via != "ui":
		return fmt.Errorf("via %q: an answer comes through the inbox (cli or ui)", ans.Via)
	case !cloudevent.ValidActor(ans.Actor):
		return fmt.Errorf("actor %q", ans.Actor)
	case ans.Actor == actorAnfsd:
		return errors.New("only anfsd answers as anfsd (policy auto)")
	case ans.Verb == "approve" && a.Terminal && !ans.Terminal:
		return fmt.Errorf("%s is answered only at a terminal", a.Step)
	case ans.Through != "" && (a.Step != space.StepMerge || a.Run == "" || stepIdx(ans.Through) < 1):
		return fmt.Errorf("through %q: on a run's merge, install or push", ans.Through)
	case ans.Through == space.StepPush && !ans.Terminal:
		return errors.New("through push is given only at a terminal")
	}
	return nil
}

// Recover: approvals given when anfsd stopped. A merge whose mains all equal its heads is done;
// anything else failed (interrupted). At Start.
func (l *Lander) Recover() {
	l.mu.Lock()
	defer l.mu.Unlock()
	all, _ := l.Store.All()
	for _, a := range all {
		if a.State != Given {
			continue
		}
		if a.Step == space.StepMerge {
			merged := true
			var res []string
			for i, r := range a.Repos {
				main := l.rev(r.Origin, "refs/heads/"+r.Main)
				if main != r.Head {
					merged = false
					break
				}
				a.Repos[i].Result = short(r.Base) + ".." + short(r.Head)
				res = append(res, r.Name+"="+a.Repos[i].Result)
			}
			if merged {
				l.finishDone(a, strings.Join(res, ","))
				continue
			}
		}
		l.fail(a, "interrupted", "anfsd stopped while it performed "+a.Step)
	}
}

// --- unhandled work: dismissals (3a) --------------------------------------------------------------

// DismissFile is an unhandled run's dismissal, as the inbox path writes it (and dismissed.json
// once anfsd recorded it).
func DismissFile(runs supervise.Store, id string) string {
	return filepath.Join(runs.RunDir(id), "dismiss.json")
}

// dismissals: each dismiss.json not yet recorded: inbox.dismissed (actor the answerer), a run
// still held or queued canceled by the answerer (an ended one, an outcome in the inbox, stays as
// it is); then it is dismissed.json
func (l *Lander) dismissals() {
	files, _ := filepath.Glob(filepath.Join(l.RunStore.Dir, "*", "dismiss.json"))
	for _, f := range files {
		id := filepath.Base(filepath.Dir(f))
		r, err := l.RunStore.Load(id)
		if err != nil {
			continue
		}
		ans, err := ReadAnswer(f)
		if err == nil && (ans.Verb != "dismiss" || (ans.Via != "cli" && ans.Via != "ui") || !cloudevent.ValidActor(ans.Actor) || ans.Actor == actorAnfsd) {
			err = errors.New("not a dismissal from the inbox")
		}
		if _, ok := r.Unhandled(); err == nil && !ok {
			err = fmt.Errorf("run %s is %s: not unhandled work", id, r.State)
		}
		if err != nil {
			os.Rename(f, filepath.Join(filepath.Dir(f), fmt.Sprintf("dismiss.refused.%d.json", time.Now().UnixNano())))
			l.logf("run %s: a dismissal refused: %v", id, err)
			continue
		}
		reason := harness.Cut(ans.Reason, 500)
		l.emitEvent(r.SpaceID, r.Space, "inbox.dismissed", r.ID, ans, map[string]string{
			"run": r.ID, "rule": r.Rule, "trigger": r.Event, "reason": reason, "via": ans.Via})
		if r.State == supervise.Submitted {
			os.WriteFile(filepath.Join(l.RunStore.RunDir(id), "cancel"), []byte(ans.Actor+"\n"), 0o600)
			if l.Runs != nil {
				l.Runs.Wake()
			}
		}
		os.Rename(f, filepath.Join(filepath.Dir(f), "dismissed.json"))
		l.logf("run %s (%s): dismissed by %s", r.ID, r.Rule, ans.Actor)
	}
}
