package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/anfs-io/runtime/go/internal/config"
	"github.com/anfs-io/runtime/go/internal/land"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// anfsd inbox answer --wait SECONDS: after the answer, wait for anfsd to settle it (the record's
// settled, written last: the step performed, the next step requested or the run ended) and say
// what happened per step, what is left by hand and what follows (agents/04 feedback). Read from
// the records only, never from logs.

// waitTick is how often the record is read while waiting.
var waitTick = 200 * time.Millisecond

// isTerminal: w is a terminal (a progress line is drawn there, and nowhere else)
func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	st, err := f.Stat()
	return err == nil && st.Mode()&os.ModeCharDevice != 0
}

// waitSettled reads the approval until anfsd settled it or wait passed; the record as last read,
// and whether it settled. On a terminal, one progress line on stderr, cleared at the end.
func waitSettled(store land.Store, id string, wait time.Duration, stderr io.Writer) (*land.Approval, bool) {
	tty := isTerminal(stderr)
	start := time.Now()
	var a *land.Approval
	drawn := false
	for {
		if x, err := store.Load(id); err == nil {
			a = x
			if a.Settled != "" {
				break
			}
		}
		if time.Since(start) >= wait {
			break
		}
		if tty && a != nil {
			fmt.Fprintf(stderr, "\r\033[Kanfs inbox: anfsd is on %s (%ds)", current(store, a), int(time.Since(start).Seconds()))
			drawn = true
		}
		time.Sleep(waitTick)
	}
	if drawn {
		fmt.Fprint(stderr, "\r\033[K")
	}
	return a, a != nil && a.Settled != ""
}

// current: the step anfsd is on now, following the run's next steps from a
func current(store land.Store, a *land.Approval) string {
	for i := 0; i < 8 && a.NextID != ""; i++ {
		b, err := store.Load(a.NextID)
		if err != nil {
			break
		}
		a = b
	}
	if a.State == land.Requested {
		return "the answer of " + a.Step + " " + a.Last8()
	}
	return a.Step + " " + a.Last8()
}

// outcome is what an answer led to: one line per fact, and whether a step failed or expired
func outcome(store land.Store, runs supervise.Store, a *land.Approval) (lines []string, failed bool) {
	for i := 0; a != nil && i < 8; i++ {
		switch a.State {
		case land.Done:
			lines = append(lines, doneLines(a)...)
			if a.Closed != "" {
				lines = append(lines, a.Closed)
			}
			for _, h := range a.ByHand {
				lines = append(lines, "by hand: "+h)
			}
			lines = append(lines, a.Skipped...)
		case land.Failed:
			failed = true
			lines = append(lines, fmt.Sprintf("%s failed: %s", a.Step, dash(a.Detail)),
				"log: "+filepath.Join(store.ApprovalDir(a.ID), "step.log"))
		case land.Expired:
			failed = true
			lines = append(lines, fmt.Sprintf("%s expired (%s): %s", a.Step, a.Reason, dash(a.Detail)))
		case land.Refused:
			lines = append(lines, fmt.Sprintf("refused %s %s%s", a.Step, a.Last8(), map[bool]string{true: ": " + a.Reason, false: ""}[a.Reason != ""]))
		case land.Requested:
			at := ""
			if a.Terminal {
				at = " (at a terminal, the id typed back)"
			}
			lines = append(lines, fmt.Sprintf("next: %s %s waits for you%s: anfs inbox show %s; anfs inbox approve %s", a.Step, whatOf(a), at, a.Last8(), a.Last8()))
			return lines, failed
		default:
			lines = append(lines, fmt.Sprintf("%s %s: %s (anfs inbox show %s)", a.Step, a.Last8(), a.State, a.Last8()))
			return lines, failed
		}
		if a.NextID == "" {
			break
		}
		b, err := store.Load(a.NextID)
		if err != nil {
			break
		}
		a = b
	}
	if a != nil && a.Run != "" && a.State != land.Requested {
		if r, err := runs.Load(a.Run); err == nil && supervise.Ended(r.State) {
			l := fmt.Sprintf("run %s %s", r.Last8(), r.State)
			switch {
			case len(r.Landed) > 0 && r.State == supervise.Completed:
				l += " (landed " + strings.Join(r.Landed, ",") + ")"
			case r.Detail != "" && a.State == land.Done:
				l += ": " + r.Detail
			}
			lines = append(lines, l)
			if r.State == supervise.Failed {
				failed = true
			}
		}
	}
	return lines, failed
}

// a done step, per repo or package
func doneLines(a *land.Approval) []string {
	var out []string
	switch a.Step {
	case space.StepMerge:
		for _, r := range a.Repos {
			res := r.Result
			if res == "" {
				res = shortSha(r.Base) + ".." + shortSha(r.Head)
			}
			out = append(out, fmt.Sprintf("merged %s %s (fast-forward)", r.Name, res))
		}
	case space.StepInstall:
		for _, p := range a.Packages {
			out = append(out, "installed "+p)
		}
	case space.StepPush:
		for _, r := range a.Repos {
			out = append(out, fmt.Sprintf("pushed %s %s (%s)", r.Name, r.Main, shortSha(r.Head)))
		}
	case space.StepPolicy:
		out = append(out, fmt.Sprintf("policy of %s in force: %s", a.Space, a.Now))
	default:
		out = append(out, a.Step+" done: "+a.Result)
	}
	return out
}

// what an approval is, as anfs inbox ls's WHAT
func whatOf(a *land.Approval) string {
	switch a.Step {
	case space.StepMerge:
		var rs []string
		for _, r := range a.Repos {
			rs = append(rs, fmt.Sprintf("%s +%d", r.Name, r.Commits))
		}
		return strings.Join(rs, ", ")
	case space.StepInstall:
		return strings.Join(a.Packages, ", ")
	case space.StepPush:
		var rs []string
		for _, r := range a.Repos {
			rs = append(rs, r.Name)
		}
		return strings.Join(rs, ", ")
	case space.StepPolicy:
		return "approvals: " + a.Now
	}
	return ""
}

func shortSha(s string) string {
	if len(s) > 7 {
		return s[:7]
	}
	return s
}

// report: the answer sent and, with a wait, what it led to. Exit 1 when a step failed or expired.
func report(cfg *config.Config, store land.Store, runs supervise.Store, id, verb string, wait time.Duration, asJSON bool, stdout, stderr io.Writer) int {
	// not waiting, or no anfsd to wait for: the answer is said as before (it acts at its start)
	if wait <= 0 || !anfsdRuns(cfg) || !wakeAnfsd(cfg) {
		return said(cfg, id, verb, asJSON, stdout, stderr)
	}
	last8 := id[len(id)-8:]
	a, ok := waitSettled(store, id, wait, stderr)
	var lines []string
	failed := false
	status := "running"
	if ok {
		lines, failed = outcome(store, runs, a)
		status = "settled"
	} else {
		step := verb
		if a != nil {
			step = current(store, a)
		}
		lines = []string{fmt.Sprintf("still running after %ds: %s (anfs inbox show %s; anfs bus logs anfsd; its log: %s)",
			int(wait.Seconds()), step, last8, filepath.Join(store.ApprovalDir(id), "step.log"))}
	}
	if asJSON {
		b, _ := json.Marshal(map[string]any{"id": id, "answer": verb, "status": status, "failed": failed, "lines": lines})
		fmt.Fprintln(stdout, string(b))
	} else {
		for _, l := range lines {
			fmt.Fprintln(stdout, l)
		}
	}
	if failed {
		return 1
	}
	return 0
}
