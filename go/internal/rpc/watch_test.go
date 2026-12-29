package rpc

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// watch_test (anfs-a58qo): anfsd learns of a moved version from the version source's watch, as it
// moves: the recent reads of the moved store run again with no read asking, and the read after
// finds the new answer kept; a source with no watch method changes nothing (the next read
// notices the move, as before).

func waitFor(t *testing.T, d time.Duration, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("not within %s", d)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestWatchRunsRecentReadsAgainAsAVersionMoves(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.version("a", "v1")
	f.eng.version("b", "w1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.srv.watchSources(ctx)
	f.serve(t, "read", req(1, "s.count", `{"store":"a"}`))
	f.serve(t, "read", req(2, "s.count", `{"store":"b"}`))
	waitFor(t, 2*time.Second, func() bool { return len(f.eng.calls("watch")) >= 2 }) // the count, then a wait
	os.WriteFile(filepath.Join(f.dir, "count.json"), []byte(`{"count":5}`+"\n"), 0o644)
	f.eng.version("a", "v2")
	// no read asks: the watch answers, a's read runs again (b's did not move)
	waitFor(t, 3*time.Second, func() bool { return f.toolRuns("count") == 3 })
	time.Sleep(100 * time.Millisecond)
	if n := f.toolRuns("count"); n != 3 {
		t.Fatalf("%d runs: b's read ran again too", n)
	}
	if got := resultOf(t, f.serve(t, "read", req(3, "s.count", `{"store":"a"}`))[0]); got != `{"count":5}` {
		t.Fatalf("the read after the move: %s", got)
	}
	if n := f.toolRuns("count"); n != 3 {
		t.Fatalf("%d runs: the read after the move was not the kept one", n)
	}
	if st := f.srv.Stats(); st.Watched < 1 || st.Reruns != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestWatchWithNoMethodChangesNothing(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.set("nowatch", "")
	f.eng.version("a", "v1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.srv.watchSources(ctx)
	f.serve(t, "read", req(1, "s.count", `{"store":"a"}`))
	waitFor(t, 2*time.Second, func() bool { return len(f.eng.calls("watch")) >= 1 })
	os.WriteFile(filepath.Join(f.dir, "count.json"), []byte(`{"count":6}`+"\n"), 0o644)
	f.eng.version("a", "v2")
	time.Sleep(300 * time.Millisecond)
	if n := f.toolRuns("count"); n != 1 {
		t.Fatalf("%d runs with no watch", n)
	}
	// backed off: one ask in the second after the first failed
	if n := len(f.eng.calls("watch")); n > 2 {
		t.Fatalf("%d watch calls in 300 ms: no backoff", n)
	}
	if got := resultOf(t, f.serve(t, "read", req(2, "s.count", `{"store":"a"}`))[0]); got != `{"count":6}` {
		t.Fatalf("the next read: %s (stale)", got)
	}
}
