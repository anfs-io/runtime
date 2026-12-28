package land

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/anfs-io/runtime/go/internal/supervise"
)

// anfsd's state on the bus (anfs-1e99h Q7 a): what the tools read of anfsd's records is in anfsd's
// own KV bucket, so agm (and the ui through it) reads the last-known state with anfsd down and
// never anfsd's files. Published by the Summary, a moment after any record is saved:
//
//	summary.<host>          the summary (SummaryFile: one compact line, its layout fixed)
//	unhandled.<host>        {"runs":[{"id","dismissed"}]}: the unhandled work, a rule's newest
//	                        record of an event, oldest first, the dismissed among them marked
//	run.<host>.<run id>     run.json, and: "dir" (its directory, to name to a person), "has_log"
//	                        (its output stream is there: anfsd run log reads it), "pending" (the
//	                        bytes of its spool not moved into the log), "trigger" (event.json, the
//	                        trigger event), "dismissed" (dismissed.json), "verify_tail" (verify.log's
//	                        last lines)
//	approval.<host>.<id>    approval.json, and: "dir", "commits" (commits.txt), "diffstat"
//	                        (diffstat.txt), "verify_tail"
//
// A run is published while it has not ended, for StateWindow after, and while it is unhandled
// work; an approval while it is requested and for StateWindow after it was asked for (agm message
// ls --all's 30 days). An older one's key is removed. Each value is one line of compact JSON, at
// most StateMaxValue bytes: argv's words are cut to 200 characters, then the trigger's data, the
// verify tail, the commits and the diffstat are left out until it fits ("cut": true).

// The keys' prefixes.
const (
	SummaryKeyPrefix   = "summary."
	UnhandledKeyPrefix = "unhandled."
	RunKeyPrefix       = "run."
	ApprovalKeyPrefix  = "approval."
	// StatusKeyPrefix is anfsd.<host>: {"pid","started","version"} while anfsd runs (removed at its
	// stop; main's)
	StatusKeyPrefix = "anfsd."
)

// StateKey says whether key is one of the state anfsd publishes (and never reads back).
func StateKey(key string) bool {
	for _, p := range []string{SummaryKeyPrefix, UnhandledKeyPrefix, RunKeyPrefix, ApprovalKeyPrefix, StatusKeyPrefix} {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

// StateWindow is how long an ended run, and an answered approval, stay on the bus.
const StateWindow = 30 * 24 * time.Hour

// StateMaxValue is a value's size at most (the bucket's 64 KiB, less a margin).
const StateMaxValue = 60 << 10

// verifyTailLines is how much of a verify.log a key carries (agm message show's 20).
const verifyTailLines = 20

// Publisher is anfsd's own bucket (the kv view's Put and Delete; a map in tests).
type Publisher interface {
	Put(ctx context.Context, key string, value []byte) error
	Delete(ctx context.Context, key string) error
	// Keys is the bucket's keys that match filter (run.<host>.>), read now
	Keys(ctx context.Context, filter string) ([]string, error)
}

// UnhandledRun is one entry of unhandled.<host>.
type UnhandledRun struct {
	ID        string `json:"id"`
	Dismissed bool   `json:"dismissed"`
}

// UnhandledRuns is agm message's unhandled work: per space, rule and event its newest record, when
// it is rejected for stale, loop, queue or rate, still held, ended with outcome inbox, or a held
// run that was dismissed (canceled); the dismissed marked.
func UnhandledRuns(runs []*supervise.Record, rs supervise.Store) []UnhandledRun {
	newest := map[string]*supervise.Record{}
	var keys []string
	for _, r := range runs {
		if r.ID == "" || r.Event == "" {
			continue
		}
		k := r.SpaceID + "/" + r.Route + "|" + r.Event
		if _, ok := newest[k]; !ok {
			keys = append(keys, k)
		}
		newest[k] = r
	}
	var out []UnhandledRun
	for _, k := range keys {
		r := newest[k]
		dis := exists(DismissedFile(rs, r.ID))
		switch {
		case r.State == supervise.Rejected:
			if r.Reason != "stale" && r.Reason != "loop" && r.Reason != "queue" && r.Reason != "rate" {
				continue
			}
		case r.State == supervise.Submitted:
			if r.Held == "" {
				continue
			}
		case r.State == supervise.Canceled:
			// a held run, dismissed
			if !dis {
				continue
			}
		case r.State == supervise.Completed || r.State == supervise.Failed:
			if r.Outcome != supervise.OutcomeInbox {
				continue
			}
		default:
			continue
		}
		out = append(out, UnhandledRun{ID: r.ID, Dismissed: dis})
	}
	return out
}

// stateValues is every key's value this host publishes now.
func stateValues(host string, sum []byte, approvals []*Approval, as Store, runs []*supervise.Record, rs supervise.Store, now time.Time) map[string][]byte {
	out := map[string][]byte{SummaryKeyPrefix + host: bytes.TrimRight(sum, "\n")}
	un := UnhandledRuns(runs, rs)
	if un == nil {
		un = []UnhandledRun{}
	}
	b, _ := json.Marshal(map[string]any{"runs": un})
	out[UnhandledKeyPrefix+host] = b
	keep := map[string]bool{}
	for _, u := range un {
		keep[u.ID] = true
	}
	for _, r := range runs {
		if !keep[r.ID] && supervise.Ended(r.State) && old(firstOf(r.Ended, r.Submitted), now) {
			continue
		}
		if v := runValue(r.ID, rs); v != nil {
			out[RunKeyPrefix+host+"."+r.ID] = v
		}
	}
	for _, a := range approvals {
		if !Pending(a.State) && old(a.Requested, now) {
			continue
		}
		if v := approvalValue(a.ID, as); v != nil {
			out[ApprovalKeyPrefix+host+"."+a.ID] = v
		}
	}
	return out
}

func firstOf(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// old: t is longer ago than StateWindow (an unreadable time is not)
func old(t string, now time.Time) bool {
	at, err := time.Parse(time.RFC3339Nano, t)
	return err == nil && now.Sub(at) > StateWindow
}

func readJSON(p string) map[string]any {
	b, err := os.ReadFile(p)
	if err != nil {
		return nil
	}
	var m map[string]any
	if json.Unmarshal(b, &m) != nil {
		return nil
	}
	return m
}

// tail is the last n lines of a file; nil when it is not there
func tail(p string, n int) []string {
	f, err := os.Open(p)
	if err != nil {
		return nil
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		lines = append(lines, sc.Text())
		if len(lines) > n {
			lines = lines[1:]
		}
	}
	if lines == nil {
		lines = []string{}
	}
	return lines
}

func runValue(id string, rs supervise.Store) []byte {
	d := rs.RunDir(id)
	m := readJSON(filepath.Join(d, "run.json"))
	if m == nil {
		return nil
	}
	m["dir"] = d
	m["has_log"] = exists(filepath.Join(d, "out.log"))
	m["pending"] = pendingBytes(d)
	if ev := readJSON(filepath.Join(d, "event.json")); ev != nil {
		m["trigger"] = ev
	}
	if dis := readJSON(filepath.Join(d, "dismissed.json")); dis != nil {
		m["dismissed"] = dis
	}
	if vt := tail(filepath.Join(d, "verify.log"), verifyTailLines); vt != nil {
		m["verify_tail"] = vt
	}
	if argv, ok := m["argv"].([]any); ok {
		for i, w := range argv {
			if s, ok := w.(string); ok && len(s) > 200 {
				argv[i] = s[:197] + "..."
			}
		}
	}
	return fit(m, func(m map[string]any) bool {
		if t, ok := m["trigger"].(map[string]any); ok && t["data"] != nil {
			delete(t, "data")
			return true
		}
		for _, k := range []string{"verify_tail", "trigger", "summary", "argv"} {
			if _, ok := m[k]; ok {
				delete(m, k)
				return true
			}
		}
		return false
	})
}

func approvalValue(id string, as Store) []byte {
	d := as.ApprovalDir(id)
	m := readJSON(filepath.Join(d, "approval.json"))
	if m == nil {
		return nil
	}
	m["dir"] = d
	for k, f := range map[string]string{"commits": "commits.txt", "diffstat": "diffstat.txt"} {
		if b, err := os.ReadFile(filepath.Join(d, f)); err == nil {
			m[k] = string(b)
		}
	}
	if vt := tail(filepath.Join(d, "verify.log"), verifyTailLines); vt != nil {
		m["verify_tail"] = vt
	}
	return fit(m, func(m map[string]any) bool {
		for _, k := range []string{"verify_tail", "diffstat", "commits"} {
			if _, ok := m[k]; ok {
				delete(m, k)
				return true
			}
		}
		return false
	})
}

// fit marshals m, cutting it (cut: what it drops next; false when nothing is left to drop) until
// it is at most StateMaxValue
func fit(m map[string]any, cut func(map[string]any) bool) []byte {
	for {
		b, err := json.Marshal(m)
		if err != nil {
			return nil
		}
		if len(b) <= StateMaxValue {
			return b
		}
		m["cut"] = true
		if !cut(m) {
			return nil
		}
	}
}

// pendingBytes: the bytes of a run's spool past its cursors (what anfsd has not moved into the
// log, yet or ever)
func pendingBytes(d string) int64 {
	files, _ := filepath.Glob(filepath.Join(d, "events", "*", "*.jsonl"))
	var cur map[string]int64
	if b, err := os.ReadFile(filepath.Join(d, "cursors.json")); err == nil {
		json.Unmarshal(b, &cur)
	}
	var n int64
	for _, f := range files {
		fi, err := os.Lstat(f)
		if err != nil || !fi.Mode().IsRegular() {
			continue
		}
		rel, _ := filepath.Rel(filepath.Join(d, "events"), f)
		if c := cur[filepath.ToSlash(rel)]; fi.Size() > c {
			n += fi.Size() - c
		}
	}
	return n
}
