package rpc

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// cache_test: a read declared x-anfs-cache: store is kept by the versions of the stores it
// names (from the version source, the fake engine): a hit at the same versions, a miss after
// one moves, one run per key, the tool's version in the key, the background run after a move;
// no store named, or no versions, no cache.

func (f *storeFixture) toolRuns(cmd string) int {
	n := 0
	for _, a := range f.argv() {
		if strings.HasPrefix(a, cmd) {
			n++
		}
	}
	return n
}

func TestCacheHitAtTheSameVersions(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.version("a", "v1")
	for i, p := range []string{`{"store":"a","up":false}`, `{"up":false,"store":"a"}`, `{"store":"a","up":false}`} {
		if got := resultOf(t, f.serve(t, "read", req(i, "s.count", p))[0]); got != `{"count":1}` {
			t.Fatalf("%s: %s", p, got)
		}
	}
	if n := f.toolRuns("count"); n != 1 {
		t.Fatalf("the tool ran %d times: its params' order is not its key", n)
	}
	if st := f.srv.Stats(); st.CacheHits != 2 || st.CacheMisses != 1 {
		t.Fatalf("stats %+v", st)
	}
	// other params: another key
	resultOf(t, f.serve(t, "read", req(9, "s.count", `{"store":"a","up":true}`))[0])
	if n := f.toolRuns("count"); n != 2 {
		t.Fatalf("another read answered from the first's: %d runs", n)
	}
}

func TestCacheMissAfterAMove(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.version("a", "v1")
	f.eng.version("b", "w1")
	read := func() string { return resultOf(t, f.serve(t, "read", req(1, "s.count", `{"store":["a","b"]}`))[0]) }
	read()
	read()
	os.WriteFile(filepath.Join(f.dir, "count.json"), []byte(`{"count":2}`+"\n"), 0o644)
	f.eng.version("b", "w2")
	if got := read(); got != `{"count":2}` {
		t.Fatalf("after b moved: %s (stale)", got)
	}
	if n := f.toolRuns("count"); n != 2 {
		t.Fatalf("the tool ran %d times", n)
	}
}

func TestCacheNeedsStoresAndVersions(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.version("a", "v1")
	// no store named
	f.serve(t, "read", req(1, "s.count", `{}`), req(2, "s.count", `{}`))
	// a store the version source is not sure of (absent from its versions)
	f.serve(t, "read", req(3, "s.count", `{"store":"nope"}`), req(4, "s.count", `{"store":"nope"}`))
	if n := f.toolRuns("count"); n != 4 {
		t.Fatalf("the tool ran %d times, want 4 (nothing kept)", n)
	}
	// no version source: the tool, every time
	f.eng.stop()
	f.serve(t, "read", req(5, "s.count", `{"store":"a"}`), req(6, "s.count", `{"store":"a"}`))
	if n := f.toolRuns("count"); n != 6 {
		t.Fatalf("the tool ran %d times, want 6", n)
	}
	if st := f.srv.Stats(); st.CacheHits != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestCacheOneRunPerKey(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.version("a", "v1")
	os.WriteFile(filepath.Join(f.dir, "count.sleep"), []byte("0.5\n"), 0o644)
	var wg sync.WaitGroup
	got := make([]string, 6)
	for i := range got {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			got[i] = resultOf(t, f.serve(t, "read", req(i, "s.count", `{"store":"a"}`))[0])
		}(i)
	}
	wg.Wait()
	for _, g := range got {
		if g != `{"count":1}` {
			t.Fatalf("an answer %s", g)
		}
	}
	if n := f.toolRuns("count"); n != 1 {
		t.Fatalf("the tool ran %d times for one key at once", n)
	}
}

func TestCacheKeyHasTheToolsVersion(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.version("a", "v1")
	f.serve(t, "read", req(1, "s.count", `{"store":"a"}`))
	os.WriteFile(filepath.Join(f.dir, "table.json"), []byte(storeTable(f.dir, f.eng.path, "1.1.0")), 0o644)
	if err := f.srv.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.serve(t, "read", req(2, "s.count", `{"store":"a"}`))
	if n := f.toolRuns("count"); n != 2 {
		t.Fatalf("an upgraded tool answered from the old one's run (%d runs)", n)
	}
}

func TestCacheForwardedRead(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.version("a", "v1")
	f.eng.set("s.records", `[{"id":"from-the-engine"}]`)
	for i := 0; i < 3; i++ {
		if got := resultOf(t, f.serve(t, "read", req(i, "s.records", `{"store":"a"}`))[0]); got != `[{"id":"from-the-engine"}]` {
			t.Fatalf("answer %s", got)
		}
	}
	if n := len(f.eng.calls("s.records")); n != 1 {
		t.Fatalf("forwarded %d times", n)
	}
	// refused by the server: the tool's result is kept as well
	f.eng.version("a", "v2")
	f.eng.set("s.records", "error:69")
	f.serve(t, "read", req(4, "s.records", `{"store":"a"}`), req(5, "s.records", `{"store":"a"}`))
	if n := f.toolRuns("records"); n != 1 {
		t.Fatalf("the tool ran %d times", n)
	}
}

func TestCacheRunsRecentReadsAgainAfterAMove(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.version("a", "v1")
	f.serve(t, "read", req(1, "s.count", `{"store":"a"}`))
	f.serve(t, "read", req(2, "s.count", `{"store":"a","up":true}`))
	if n := f.toolRuns("count"); n != 2 {
		t.Fatalf("%d runs", n)
	}
	os.WriteFile(filepath.Join(f.dir, "count.json"), []byte(`{"count":3}`+"\n"), 0o644)
	f.eng.version("a", "v2")
	// the first read after the move: it runs, and the other recent read runs in the background
	if got := resultOf(t, f.serve(t, "read", req(3, "s.count", `{"store":"a"}`))[0]); got != `{"count":3}` {
		t.Fatalf("after the move: %s", got)
	}
	deadline := time.Now().Add(5 * time.Second)
	for f.toolRuns("count") < 4 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := f.toolRuns("count"); n != 4 {
		t.Fatalf("%d runs: the recent read was not run again", n)
	}
	// and the page after finds it
	if got := resultOf(t, f.serve(t, "read", req(4, "s.count", `{"store":"a","up":true}`))[0]); got != `{"count":3}` {
		t.Fatalf("the read run again: %s", got)
	}
	if n := f.toolRuns("count"); n != 4 {
		t.Fatalf("%d runs: not answered from the background run", n)
	}
	if st := f.srv.Stats(); st.Reruns != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// After a move the recent reads run again RerunAtOnce at a time, the most recently asked first
// (anfs-a58qo): four slow reads take about one's time, not four's.
func TestCacheRunsRecentReadsAgainTogether(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.version("a", "v1")
	f.eng.version("b", "w1")
	f.eng.version("c", "x1")
	params := []string{`{"store":"a"}`, `{"store":"a","up":true}`, `{"store":["a","b"]}`, `{"store":["a","c"]}`}
	for i, p := range params {
		f.serve(t, "read", req(i, "s.count", p))
	}
	os.WriteFile(filepath.Join(f.dir, "count.sleep"), []byte("0.6\n"), 0o644)
	os.WriteFile(filepath.Join(f.dir, "count.json"), []byte(`{"count":7}`+"\n"), 0o644)
	f.eng.version("a", "v2")
	t0 := time.Now()
	f.srv.rerunAfter([]string{"a"}, "")
	waitFor(t, 5*time.Second, func() bool { return f.toolRuns("count") == 8 })
	if d := time.Since(t0); d > 1800*time.Millisecond {
		t.Fatalf("four reads of 0.6 s each run again in %s: one after another", d)
	}
	os.Remove(filepath.Join(f.dir, "count.sleep"))
	for i, p := range params {
		if got := resultOf(t, f.serve(t, "read", req(10+i, "s.count", p))[0]); got != `{"count":7}` {
			t.Fatalf("%s after the reruns: %s", p, got)
		}
	}
	if n := f.toolRuns("count"); n != 8 {
		t.Fatalf("%d runs: not answered from the reruns", n)
	}
}
