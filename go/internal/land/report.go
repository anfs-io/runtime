package land

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// What an answer led to, kept in the approval's record when anfsd settles it (outcome: one line
// per step, what is left by hand, what follows, the run's end; agents/04 feedback): agm message
// answer --wait says it. From the records only, never from logs.

// outcome is what an answer led to: one line per fact, and whether a step failed or expired
func outcome(store Store, runs supervise.Store, a *Approval) (lines []string, failed bool) {
	for i := 0; a != nil && i < 8; i++ {
		switch a.State {
		case Done:
			lines = append(lines, doneLines(a)...)
			for _, h := range a.ByHand {
				lines = append(lines, "by hand: "+h)
			}
			lines = append(lines, a.Skipped...)
		case Failed:
			failed = true
			lines = append(lines, fmt.Sprintf("%s failed: %s", a.Step, dash(a.Detail)),
				"log: "+filepath.Join(store.ApprovalDir(a.ID), "step.log"))
		case Expired:
			failed = true
			lines = append(lines, fmt.Sprintf("%s expired (%s): %s", a.Step, a.Reason, dash(a.Detail)))
		case Refused:
			lines = append(lines, fmt.Sprintf("refused %s %s%s", a.Step, a.Last8(), map[bool]string{true: ": " + a.Reason, false: ""}[a.Reason != ""]))
		case Requested:
			at := ""
			if a.Terminal {
				at = " (at a terminal, the id typed back)"
			}
			lines = append(lines, fmt.Sprintf("next: %s %s waits for you%s: agm message show %s; agm message answer %s approve", a.Step, whatOf(a), at, a.Last8(), a.Last8()))
			return lines, failed
		default:
			lines = append(lines, fmt.Sprintf("%s %s: %s (agm message show %s)", a.Step, a.Last8(), a.State, a.Last8()))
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
	if a != nil && a.Run != "" && a.State != Requested {
		if r, err := runs.Load(a.Run); err == nil && supervise.Ended(r.State) {
			l := fmt.Sprintf("run %s %s", r.Last8(), r.State)
			switch {
			case len(r.Landed) > 0 && r.State == supervise.Completed:
				l += " (landed " + strings.Join(r.Landed, ",") + ")"
			case r.Detail != "" && a.State == Done:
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
func doneLines(a *Approval) []string {
	var out []string
	switch a.Step {
	case space.StepMerge:
		for _, r := range a.Repos {
			res := r.Result
			if res == "" {
				res = short(r.Base) + ".." + short(r.Head)
			}
			out = append(out, fmt.Sprintf("merged %s %s (fast-forward)", r.Name, res))
		}
	case space.StepInstall:
		for _, p := range a.Packages {
			out = append(out, "installed "+p)
		}
	case space.StepPush:
		for _, r := range a.Repos {
			out = append(out, fmt.Sprintf("pushed %s %s (%s)", r.Name, r.Main, short(r.Head)))
		}
	case space.StepPolicy:
		out = append(out, fmt.Sprintf("policy of %s in force: %s", a.Space, a.Now))
	default:
		out = append(out, a.Step+" done: "+a.Result)
	}
	return out
}

// what an approval is, as agm message ls's WHAT
func whatOf(a *Approval) string {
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
		return "anfsd.approvals: " + a.Now
	}
	return ""
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
