package land

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/supervise"
)

// The summary of records: pending approvals and unhandled work per space, oldest first, two
// items, the layout kernel's claude hook reads (compact, the keys in order)
func TestComputeSummary(t *testing.T) {
	rs := supervise.Store{Dir: t.TempDir()}
	approvals := []*Approval{
		{ID: "a1", Step: "merge", State: Requested, Space: "anfs", SpaceID: sid, Requested: "2026-10-24T10:00:00.000Z",
			Repos: []Repo{{Name: "kernel", Commits: 3}}},
		{ID: "a2", Step: "install", State: Requested, Space: "anfs", SpaceID: sid, Requested: "2026-10-24T10:05:00.000Z", Packages: []string{"anfs/pcm"}},
		{ID: "a3", Step: "merge", State: Done, Space: "anfs", SpaceID: sid, Requested: "2026-10-24T09:00:00.000Z"},
		{ID: "a4", Step: "push", State: Requested, Space: "machine", SpaceID: "machine", Requested: "2026-10-24T11:00:00.000Z",
			Repos: []Repo{{Name: "kernel", Remote: "origin main"}}},
		{ID: "a5", Step: "policy", State: Expired, Space: "cnfs", SpaceID: "cnfs234567", Requested: "2026-10-24T08:00:00.000Z"},
	}
	runs := []*supervise.Record{
		// rejected for stale: work; the oldest of anfs-dev
		{ID: "r1", Route: "fix-core-report", Space: "anfs", SpaceID: sid, Event: "e1", EventType: "report.created", Subject: "r-1",
			State: supervise.Rejected, Reason: "stale", Submitted: "2026-10-24T09:30:00.000Z", Ended: "2026-10-24T09:31:00.000Z"},
		// held for the rate, then a newer record of the same event completed: not work
		{ID: "r2", Route: "fix-core-report", Space: "anfs", SpaceID: sid, Event: "e2", EventType: "report.created",
			State: supervise.Submitted, Held: "rate", Submitted: "2026-10-24T09:00:00.000Z"},
		{ID: "r3", Route: "fix-core-report", Space: "anfs", SpaceID: sid, Event: "e2", EventType: "report.created",
			State: supervise.Completed, Submitted: "2026-10-24T09:10:00.000Z"},
		// held: work, in cnfs
		{ID: "r4", Route: "triage", Space: "cnfs", SpaceID: "cnfs234567", Event: "e3", EventType: "report.created", Subject: "r-9",
			State: supervise.Submitted, Held: "queue", Submitted: "2026-10-24T12:00:00.000Z"},
		// rejected and dismissed: not work
		{ID: "r5", Route: "triage", Space: "cnfs", SpaceID: "cnfs234567", Event: "e4", EventType: "report.created",
			State: supervise.Rejected, Reason: "loop", Submitted: "2026-10-24T07:00:00.000Z"},
		// a verify: that failed again (outcomes): work; one redispatched: not
		{ID: "r7", Route: "triage", Space: "cnfs", SpaceID: "cnfs234567", Event: "e6", EventType: "report.created", Subject: "r-8",
			State: supervise.Failed, Reason: "verify", Outcome: supervise.OutcomeInbox, OutcomeDetail: "verify failed again: exit 3",
			Submitted: "2026-10-24T12:30:00.000Z", Ended: "2026-10-24T12:40:00.000Z"},
		{ID: "r8", Route: "triage", Space: "cnfs", SpaceID: "cnfs234567", Event: "e7", EventType: "report.created",
			State: supervise.Failed, Reason: "verify", Outcome: supervise.OutcomeRedispatched, Submitted: "2026-10-24T12:30:00.000Z"},
		// rejected as invalid: not work
		{ID: "r6", Route: "triage", Space: "cnfs", SpaceID: "cnfs234567", Event: "e5", EventType: "report.created",
			State: supervise.Rejected, Reason: "invalid", Submitted: "2026-10-24T07:00:00.000Z"},
	}
	os.MkdirAll(rs.RunDir("r5"), 0o700)
	os.WriteFile(filepath.Join(rs.RunDir("r5"), "dismissed.json"), []byte("{}\n"), 0o600)
	got := ComputeSummary(approvals, runs, rs)
	if got.Total != 6 {
		t.Errorf("total %d", got.Total)
	}
	b, _ := jsonCompact(got)
	want := `{"v":1,"total":6,"spaces":{"abcde23456":{"space":"anfs","approvals":2,"unhandled":1,"oldest":"2026-10-24T09:31:00.000Z","items":["dispatch report.created r-1 for fix-core-report (stale)","merge kernel +3"]},` +
		`"cnfs234567":{"space":"cnfs","approvals":0,"unhandled":2,"oldest":"2026-10-24T12:00:00.000Z","items":["dispatch report.created r-9 for triage (held: queue)","dispatch report.created r-8 for triage (verify failed again: exit 3)"]},` +
		`"machine":{"space":"machine","approvals":1,"unhandled":0,"oldest":"2026-10-24T11:00:00.000Z","items":["push kernel: origin main"]}}}`
	if string(b) != want {
		t.Errorf("got\n%s\nwant\n%s", b, want)
	}
	if b, _ := jsonCompact(ComputeSummary(nil, nil, rs)); string(b) != `{"v":1,"total":0,"spaces":{}}` {
		t.Errorf("empty: %s", b)
	}
}

// The summary follows the records in anfsd: written at start (empty), a merge requested, given
// (then the install requested), given (nothing waits), each a moment after the save; a dismissal
// (a renamed file, no save) after Process; rewritten only when it changes, and atomically: a
// reader never sees it missing or partial
func TestSummaryFollowsTheRecords(t *testing.T) {
	r := newRig(t)
	bus := newMapKV()
	sum := &Summary{KV: bus, Host: "h", Approvals: r.l.Store, Runs: r.sup.Store, Delay: 20 * time.Millisecond, Logf: r.logs.logf}
	r.sup.Store.OnSave = sum.Poke
	r.l.RunStore.OnSave = sum.Poke
	r.l.Store.OnSave = sum.Poke
	sum.Runs, sum.Approvals = r.sup.Store, r.l.Store
	r.l.Summary = sum
	r.origin("kernel", "pcm")
	r.script(change("kernel", "packages/pcm/bin"))

	stop := make(chan struct{})
	bad := make(chan string, 1)
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			b, ok := bus.get("summary.h")
			if ok && (len(b) == 0 || strings.Contains(string(b), "\n") || !strings.HasPrefix(string(b), `{"v":1,`)) {
				select {
				case bad <- string(b):
				default:
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()
	defer close(stop)

	r.start()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sum.Start(ctx)
	waitSummary(t, bus, `{"v":1,"total":0,"spaces":{}}`)

	rc := r.submit([]string{"merge", "install"}, verifyOK, "kernel")
	r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	waitSummary(t, bus, `"approvals":1,"unhandled":0`, `"items":["merge kernel +2"]`)
	r.answer(r.approval(rc.ID, "merge"), "approve", false)
	r.waitRun(rc.ID, supervise.AuthRequired, "install")
	waitSummary(t, bus, `"items":["install anfs/pcm"]`)
	r.answer(r.approval(rc.ID, "install"), "approve", false)
	r.waitRun(rc.ID, supervise.Completed, "")
	waitSummary(t, bus, `{"v":1,"total":0,"spaces":{}}`)

	// unchanged content: not put again
	n := bus.puts
	sum.Write()
	if bus.puts != n {
		t.Errorf("put again without a change: %d puts, %d before", bus.puts, n)
	}

	// unhandled work, then dismissed through the inbox path
	rej := &supervise.Record{ID: supervise.NewID(), Route: "fix-core-report", Space: "anfs", SpaceID: sid, Event: "e9",
		EventType: "report.created", Subject: "r-2", State: supervise.Rejected, Reason: "rate", Submitted: now(), Ended: now()}
	r.sup.Store.Save(rej)
	waitSummary(t, bus, `"unhandled":1`, `dispatch report.created r-2 for fix-core-report (rate)`)
	r.l.Dismiss(rej.ID, &Answer{Verb: "dismiss", Actor: "shell:person", Via: "cli", At: now()})
	waitSummary(t, bus, `{"v":1,"total":0,"spaces":{}}`)

	// a held run that starts (a redispatch released it) leaves by itself
	held := &supervise.Record{ID: supervise.NewID(), Route: "fix-core-report", Space: "anfs", SpaceID: sid, Event: "e10",
		EventType: "report.created", State: supervise.Submitted, Held: "rate", Submitted: now()}
	r.sup.Store.Save(held)
	waitSummary(t, bus, `(held: rate)`)
	held.State, held.Held = supervise.Working, ""
	r.sup.Store.Save(held)
	waitSummary(t, bus, `{"v":1,"total":0,"spaces":{}}`)

	select {
	case b := <-bad:
		t.Errorf("a reader saw %q", b)
	default:
	}
}

// expiry (the job's head moved) takes the merge out of the summary
func TestSummaryExpiry(t *testing.T) {
	r := newRig(t)
	bus := newMapKV()
	sum := &Summary{KV: bus, Host: "h", Delay: 20 * time.Millisecond}
	r.sup.Store.OnSave = sum.Poke
	r.l.RunStore.OnSave = sum.Poke
	r.l.Store.OnSave = sum.Poke
	sum.Runs, sum.Approvals = r.sup.Store, r.l.Store
	r.l.Summary = sum
	r.origin("kernel")
	r.script(change("kernel", "README.md"))
	r.start()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sum.Start(ctx)
	rc := r.submit([]string{"merge"}, verifyOK, "kernel")
	r.waitRun(rc.ID, supervise.AuthRequired, "merge")
	waitSummary(t, bus, `"items":["merge kernel +2"]`)
	gitIn(t, filepath.Join(r.f.Jobs, "fix-r-1", "kernel"), "commit", "-q", "--allow-empty", "-m", "later")
	r.l.Wake()
	r.waitRun(rc.ID, supervise.Failed, "")
	waitSummary(t, bus, `{"v":1,"total":0,"spaces":{}}`)
}

func waitSummary(t *testing.T, bus *mapKV, want ...string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		b, _ := bus.get("summary.h")
		ok := len(b) > 0
		for _, w := range want {
			ok = ok && strings.Contains(string(b), w)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("summary %s: wanted %q", b, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func jsonCompact(f *SummaryFile) ([]byte, error) { return json.Marshal(f) }

// mapKV is anfsd's own bucket in a map (land's Publisher)
type mapKV struct {
	mu   sync.Mutex
	m    map[string][]byte
	puts int
	err  error
}

func newMapKV() *mapKV { return &mapKV{m: map[string][]byte{}} }

func (k *mapKV) Put(ctx context.Context, key string, value []byte) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.err != nil {
		return k.err
	}
	k.m[key] = append([]byte(nil), value...)
	k.puts++
	return nil
}

func (k *mapKV) Delete(ctx context.Context, key string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.err != nil {
		return k.err
	}
	delete(k.m, key)
	return nil
}

func (k *mapKV) Keys(ctx context.Context, filter string) ([]string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.err != nil {
		return nil, k.err
	}
	prefix := strings.TrimSuffix(filter, ">")
	var out []string
	for key := range k.m {
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	return out, nil
}

func (k *mapKV) get(key string) ([]byte, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	b, ok := k.m[key]
	return b, ok
}

func (k *mapKV) keys() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	var out []string
	for key := range k.m {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}
