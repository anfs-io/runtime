package land

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// perform runs a given approval's step: only the commands written into it before it was
// answered, after the checks; then done (and the run's next step), failed or expired. One at a
// time per host (l.mu held).
func (l *Lander) perform(a *Approval) {
	if a.Run != "" && l.Runs != nil {
		if err := l.Runs.LandWorking(a.Run, a.Step); err != nil {
			l.logf("approval %s: run %s: %v", a.ID, a.Run, err)
		}
	}
	log, err := os.OpenFile(filepath.Join(l.Store.ApprovalDir(a.ID), "step.log"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		l.fail(a, a.Step, "step.log: "+err.Error())
		return
	}
	defer log.Close()
	fmt.Fprintf(log, "%s %s given by %s (%s)\n", now(), a.Step, a.Answer.Actor, a.Answer.Via)
	var result, expired, detail string
	switch a.Step {
	case space.StepMerge:
		result, expired, detail, err = l.merge(a, log)
	case space.StepInstall:
		result, err = l.install(a, log)
	case space.StepPush:
		result, expired, detail, err = l.push(a, log)
	case space.StepPolicy:
		result, err = l.acceptPolicy(a)
	default:
		err = fmt.Errorf("no step %q", a.Step)
	}
	switch {
	case expired != "":
		fmt.Fprintf(log, "expired: %s: %s\n", expired, detail)
		l.expire(a, expired, detail)
		return
	case err != nil:
		fmt.Fprintf(log, "failed: %v\n", err)
		l.fail(a, a.Step, err.Error())
		return
	}
	if len(a.Close) > 0 {
		o, cerr := l.run(log, a.Close)
		if cerr != nil {
			a.Closed = strings.Join(a.Close[:3], " ") + " failed: " + strings.TrimSpace(lastOf(o, cerr))
		} else {
			a.Closed = "closed " + a.Report
		}
		result += "; " + a.Closed
	}
	fmt.Fprintf(log, "done: %s\n", result)
	l.finishDone(a, result)
}

// finishDone: approval.done, the run's step landed, its next step; then settled
func (l *Lander) finishDone(a *Approval, result string) {
	a.State, a.Result, a.Ended = Done, result, now()
	l.Store.Save(a)
	l.emit(a, "approval.done", nil, map[string]string{"result": result})
	l.logf("approval %s: %s done: %s", a.ID, a.Step, result)
	if a.Run != "" && l.Runs != nil {
		l.Runs.LandNote(a.Run, func(r *supervise.Record) { r.Landed = append(r.Landed, a.Step) })
		l.next(a)
	}
	l.settle(a)
}

// settle: anfsd is done with what the answer to a led to (written last: anfs inbox waits for it)
func (l *Lander) settle(a *Approval) {
	a.Settled = now()
	l.Store.Save(a)
}

// run one command into the step's log; its output, and an error naming it
func (l *Lander) run(log *os.File, argv []string) (string, error) {
	fmt.Fprintf(log, "$ %s\n", strings.Join(argv, " "))
	var o, e bytes.Buffer
	err := l.exec(l.stepTimeout(), "", &o, &e, argv...)
	log.Write(o.Bytes())
	log.Write(e.Bytes())
	if err != nil {
		return o.String() + e.String(), fmt.Errorf("%s: %s", strings.Join(argv, " "), lastOf(e.String(), err))
	}
	return o.String(), nil
}

func lastOf(s string, err error) string {
	s = strings.TrimSpace(s)
	if i := strings.LastIndex(s, "\n"); i >= 0 {
		s = s[i+1:]
	}
	if s == "" && err != nil {
		return err.Error()
	}
	return s
}

// merge: every repo checked first (the origin on its main with a clean tracked tree, the job
// branch at the approved head, main an ancestor of it), then git merge --ff-only of the head in
// each; a repo merged stays merged when a later one fails (named in the failure). Then
// source.updated for each source that moved.
func (l *Lander) merge(a *Approval, log *os.File) (result, expired, detail string, err error) {
	for _, r := range a.Repos {
		if a.JobDir != "" {
			if _, serr := os.Stat(a.JobDir); serr != nil {
				return "", "gone", "the job " + a.Job + " was removed", nil
			}
		}
		head, herr := l.git(r.Origin, "symbolic-ref", "-q", "HEAD")
		if herr != nil || head != "refs/heads/"+r.Main {
			return "", "", "", fmt.Errorf("%s: %s is not on %s (on %s): nothing merged", r.Name, r.Origin, r.Main, strings.TrimPrefix(head, "refs/heads/"))
		}
		if st, _ := l.git(r.Origin, "status", "--porcelain", "--untracked-files=no"); st != "" {
			return "", "", "", fmt.Errorf("%s: %s has uncommitted changes: nothing merged", r.Name, r.Origin)
		}
		tip := l.rev(r.Origin, "refs/heads/"+a.Job)
		switch {
		case tip == "":
			return "", "gone", fmt.Sprintf("%s: no branch %s", r.Name, a.Job), nil
		case tip != r.Head:
			return "", "moved", fmt.Sprintf("%s: %s is at %s, not the approved %s", r.Name, a.Job, short(tip), short(r.Head)), nil
		}
		if main := l.rev(r.Origin, "refs/heads/"+r.Main); !l.isAncestor(r.Origin, main, r.Head) {
			return "", "diverged", fmt.Sprintf("%s: %s moved to %s, and %s is no fast-forward of it", r.Name, r.Main, short(main), short(r.Head)), nil
		}
	}
	var done []string
	for i, r := range a.Repos {
		before := l.rev(r.Origin, "refs/heads/"+r.Main)
		if _, rerr := l.run(log, a.Commands[i]); rerr != nil {
			merged := "nothing merged"
			if len(done) > 0 {
				merged = "merged: " + strings.Join(done, ",")
			}
			return "", "", "", fmt.Errorf("%s (%s; nothing rolled back)", rerr, merged)
		}
		a.Repos[i].Result = short(before) + ".." + short(r.Head)
		done = append(done, r.Name+"="+a.Repos[i].Result)
		if r.Source != "" && before != r.Head {
			l.emitEvent("machine", "", "source.updated", r.Source, nil, map[string]string{"from": before, "to": r.Head})
		}
	}
	l.Store.Save(a)
	return strings.Join(done, ","), "", "", nil
}

// install: ppm install of each package, in order; the first failure stops it, naming what was
// installed before
func (l *Lander) install(a *Approval, log *os.File) (string, error) {
	var done []string
	for _, c := range a.Commands {
		if _, err := l.run(log, c); err != nil {
			if len(done) > 0 {
				return "", fmt.Errorf("%v (installed: %s)", err, strings.Join(done, ","))
			}
			return "", err
		}
		done = append(done, c[2])
	}
	return "installed " + strings.Join(done, ","), nil
}

// push: main is still the approved head in each origin, then git push origin main:main; never
// --force, no tags
func (l *Lander) push(a *Approval, log *os.File) (result, expired, detail string, err error) {
	for _, r := range a.Repos {
		if main := l.rev(r.Origin, "refs/heads/"+r.Main); main != r.Head {
			return "", "moved", fmt.Sprintf("%s: %s is at %s, not the approved %s", r.Name, r.Main, short(main), short(r.Head)), nil
		}
	}
	var done []string
	for i, r := range a.Repos {
		if _, err := l.run(log, a.Commands[i]); err != nil {
			if len(done) > 0 {
				return "", "", "", fmt.Errorf("%v (pushed: %s)", err, strings.Join(done, ","))
			}
			return "", "", "", err
		}
		done = append(done, r.Name+"="+short(r.Head))
	}
	return "pushed " + strings.Join(done, ","), "", "", nil
}
