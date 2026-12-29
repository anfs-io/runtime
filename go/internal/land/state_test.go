package land

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/supervise"
)

// anfsd's state on the bus (anfs-1e99h Q7 a): the summary, the unhandled work, each run and
// approval in the window with what agm shows of its files; only what changed is put again; what
// left the window, or a run gone, is removed, and so is what an earlier anfsd left
func TestStateOnTheBus(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	rs := supervise.Store{Dir: t.TempDir()}
	as := Store{Dir: t.TempDir()}
	at := func(d time.Duration) string { return now.Add(-d).Format("2006-01-02T15:04:05.000Z") }
	runs := []*supervise.Record{
		{ID: "r1", Route: "fix", Space: "anfs", SpaceID: sid, Event: "e1", EventType: "report.created", State: supervise.Working,
			Submitted: at(time.Hour), Argv: []string{"harness", "-p", strings.Repeat("x", 500)}},
		{ID: "r2", Route: "fix", Space: "anfs", SpaceID: sid, Event: "e2", EventType: "report.created", State: supervise.Completed,
			Submitted: at(40 * 24 * time.Hour), Ended: at(40 * 24 * time.Hour)},
		{ID: "r3", Route: "fix", Space: "anfs", SpaceID: sid, Event: "e3", EventType: "report.created", State: supervise.Rejected,
			Reason: "stale", Submitted: at(40 * 24 * time.Hour), Ended: at(40 * 24 * time.Hour)},
		{ID: "r4", Route: "fix", Space: "anfs", SpaceID: sid, Event: "e4", EventType: "report.created", State: supervise.Failed,
			Reason: "verify", Outcome: supervise.OutcomeInbox, OutcomeDetail: "verify failed again", Submitted: at(time.Hour), Ended: at(time.Hour)},
		{ID: "r5", Route: "fix", Space: "anfs", SpaceID: sid, Event: "e5", EventType: "report.created", State: supervise.Canceled,
			Submitted: at(time.Hour), Ended: at(time.Hour)},
	}
	for _, r := range runs {
		if err := rs.Save(r); err != nil {
			t.Fatal(err)
		}
	}
	d1 := rs.RunDir("r1")
	os.WriteFile(filepath.Join(d1, "event.json"), []byte(`{"id":"e1","type":"report.created","data":{"title":"t"}}`), 0o600)
	os.WriteFile(filepath.Join(d1, "out.log"), []byte("{}\n"), 0o600)
	os.MkdirAll(filepath.Join(d1, "events", "anfs"), 0o700)
	os.WriteFile(filepath.Join(d1, "events", "anfs", "2026-12.jsonl"), []byte("0123456789"), 0o600)
	os.WriteFile(filepath.Join(d1, "cursors.json"), []byte(`{"anfs/2026-12.jsonl":4}`), 0o600)
	os.WriteFile(filepath.Join(rs.RunDir("r4"), "verify.log"), []byte(strings.Repeat("line\n", 30)+"last\n"), 0o600)
	os.WriteFile(DismissedFile(rs, "r5"), []byte(`{"actor":"shell:person"}`), 0o600)
	approvals := []*Approval{
		{ID: "a1", Step: "merge", State: Requested, Space: "anfs", SpaceID: sid, Requested: at(time.Hour), Repos: []Repo{{Name: "kernel", Commits: 2}}},
		{ID: "a2", Step: "merge", State: Done, Space: "anfs", SpaceID: sid, Requested: at(40 * 24 * time.Hour)},
	}
	for _, a := range approvals {
		if err := as.Save(a); err != nil {
			t.Fatal(err)
		}
	}
	os.WriteFile(filepath.Join(as.ApprovalDir("a1"), "commits.txt"), []byte("abc one\n"), 0o600)

	bus := newMapKV()
	// what an earlier anfsd left: a run gone since, and one another host's
	bus.m["run.h.gone"] = []byte(`{}`)
	bus.m["run.other.x"] = []byte(`{}`)
	sum := &Summary{KV: bus, Host: "h", Approvals: as, Runs: rs, Now: func() time.Time { return now }}
	if err := sum.Write(); err != nil {
		t.Fatal(err)
	}
	want := "approval.h.a1 run.h.r1 run.h.r3 run.h.r4 run.h.r5 run.other.x summary.h unhandled.h"
	if got := strings.Join(bus.keys(), " "); got != want {
		t.Errorf("keys\n%s\nwant\n%s", got, want)
	}
	var r1 map[string]any
	json.Unmarshal(bus.m["run.h.r1"], &r1)
	if r1["has_log"] != true || r1["pending"] != float64(6) || r1["dir"] != d1 || r1["trigger"].(map[string]any)["data"].(map[string]any)["title"] != "t" {
		t.Errorf("r1 %v", r1)
	}
	if a := r1["argv"].([]any); len(a[2].(string)) != 200 {
		t.Errorf("argv not cut: %d", len(a[2].(string)))
	}
	var r4 map[string]any
	json.Unmarshal(bus.m["run.h.r4"], &r4)
	if vt := r4["verify_tail"].([]any); len(vt) != 20 || vt[19] != "last" {
		t.Errorf("verify tail %v", vt)
	}
	var a1 map[string]any
	json.Unmarshal(bus.m["approval.h.a1"], &a1)
	if a1["commits"] != "abc one\n" || a1["state"] != Requested {
		t.Errorf("a1 %v", a1)
	}
	// r3 (stale, old) and r4 are unhandled; r5 (canceled, dismissed) too, marked
	if got := string(bus.m["unhandled.h"]); got != `{"runs":[{"id":"r3","dismissed":false},{"id":"r4","dismissed":false},{"id":"r5","dismissed":true}]}` {
		t.Errorf("unhandled %s", got)
	}
	if !strings.HasPrefix(string(bus.m["summary.h"]), `{"v":1,"total":3,`) {
		t.Errorf("summary %s", bus.m["summary.h"])
	}

	// nothing changed: nothing put; one run changed: it alone; a run gone: its key removed
	n := bus.puts
	sum.Write()
	if bus.puts != n {
		t.Errorf("%d puts without a change", bus.puts-n)
	}
	runs[0].State = supervise.Completed
	runs[0].Ended = at(0)
	rs.Save(runs[0])
	os.RemoveAll(rs.RunDir("r5"))
	sum.Write()
	if bus.puts-n != 2 { // r1, unhandled (r5 gone); the summary is the same (r5 was dismissed)
		t.Errorf("%d puts for one change", bus.puts-n)
	}
	if _, ok := bus.get("run.h.r5"); ok {
		t.Errorf("r5's key left")
	}

	// the bus refuses: an error, said once; then it is all put
	bus.err = errors.New("no NATS")
	runs[3].OutcomeDetail = "changed"
	rs.Save(runs[3])
	if err := sum.Write(); err == nil {
		t.Errorf("no error")
	}
	bus.err = nil
	if err := sum.Write(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(bus.m["run.h.r4"]), `"outcome_detail":"changed"`) {
		t.Errorf("r4 %s", bus.m["run.h.r4"])
	}
}

// a value over the bucket's limit is cut, the trigger's data first
func TestStateValueFits(t *testing.T) {
	rs := supervise.Store{Dir: t.TempDir()}
	r := &supervise.Record{ID: "r1", Route: "fix", State: supervise.Working, Submitted: "2026-12-28T00:00:00.000Z"}
	rs.Save(r)
	os.WriteFile(filepath.Join(rs.RunDir("r1"), "event.json"), []byte(`{"id":"e","data":{"body":"`+strings.Repeat("y", 70<<10)+`"}}`), 0o600)
	b := runValue("r1", rs)
	if len(b) == 0 || len(b) > StateMaxValue {
		t.Fatalf("%d bytes", len(b))
	}
	var m map[string]any
	json.Unmarshal(b, &m)
	if m["cut"] != true || m["trigger"].(map[string]any)["id"] != "e" || m["trigger"].(map[string]any)["data"] != nil {
		t.Errorf("%v", m)
	}
}
