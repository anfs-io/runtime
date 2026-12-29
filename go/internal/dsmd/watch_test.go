package dsmd

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/dsmd/dsmdtest"
)

// watch_test: every other writer is seen (lifeboat section 4): a hand edit, a commit in a counted
// repo, a pull, each through the file events; a lost event rescans (not loaded until it is
// done); the reconcile alone catches what no event told of. Each answer after it is the tool's.

func version(t *testing.T, srv *Server, b *dsmdtest.Box) string {
	t.Helper()
	var v struct {
		Versions map[string]string `json:"versions"`
	}
	if err := jsonUnmarshal(mustCall(t, srv, "dsm.index.list", `{"stores":["`+b.ID+`"]}`), &v); err != nil {
		t.Fatal(err)
	}
	return v.Versions[b.ID]
}

func loaded(t *testing.T, e *Engine, b *dsmdtest.Box) *Store {
	t.Helper()
	info, err := e.Resolve(context.Background(), b.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	s, err := e.Store(context.Background(), info)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestHandEditIsSeen(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	loaded(t, e, b)
	v0 := version(t, srv, b)
	file, title := anItem(t, b)
	retitle(t, b, file, title, title+" (edited by hand)")
	q := `{"store":"` + b.ID + `","type":"items","keys":"title"}`
	took := eventually(t, 5*time.Second, func() bool {
		res, err := call(t, srv, "dsm.record.list", q)
		return err == nil && strings.Contains(string(res), "(edited by hand)")
	})
	t.Logf("a hand edit seen in %s", took.Round(time.Millisecond))
	if version(t, srv, b) == v0 {
		t.Fatal("the version did not move")
	}
	equal(t, "after a hand edit", mustCall(t, srv, "dsm.record.list", q),
		toolJSON(t, b, nil, "record", "list", "--store", b.ID, "--type=items", "--keys=title"))
}

func TestCommitInACountedRepoIsSeen(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	s := loaded(t, e, b)
	found := false
	for _, r := range s.Repos() {
		found = found || r == b.Code
	}
	if !found {
		t.Fatalf("the code repo is not counted: %v", s.Repos())
	}
	v0 := version(t, srv, b)
	file, _ := anItem(t, b)
	id := strings.SplitN(filepath.Base(file), "-", 3)
	b.Git(t, b.Code, "commit", "-q", "--allow-empty", "-m", "work on it", "-m", "Dsm-Item: "+id[0]+"-"+id[1])
	took := eventually(t, 5*time.Second, func() bool { return version(t, srv, b) != v0 })
	t.Logf("a commit in a counted repo seen in %s", took.Round(time.Millisecond))
}

func TestPullIsSeen(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	loaded(t, e, b)
	v0 := version(t, srv, b)
	note := filepath.Join(b.Copy, "notes", "dsmd-pull-test.md")
	_ = os.MkdirAll(filepath.Dir(note), 0o755)
	if err := os.WriteFile(note, []byte("# a note pulled\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	b.Git(t, b.Copy, "add", "notes/dsmd-pull-test.md")
	b.Git(t, b.Copy, "commit", "-q", "-m", "a note to pull")
	b.Git(t, b.Store, "pull", "-q", "--ff-only")
	took := eventually(t, 5*time.Second, func() bool { return version(t, srv, b) != v0 })
	t.Logf("a pull seen in %s", took.Round(time.Millisecond))
	equal(t, "after a pull", mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`"}`), toolJSON(t, b, nil, "record", "list", "--store", b.ID))
}

func TestLostEventRescans(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	s := loaded(t, e, b)
	s.Rescan("test: events lost")
	if _, err := call(t, srv, "dsm.record.list", `{"store":"`+b.ID+`"}`); err == nil || err.Code != CodeUnavailable {
		// the rescan may be done already: then it answers, and equal
		if err != nil {
			t.Fatalf("mid-rescan: %v", err)
		}
	}
	eventually(t, 5*time.Second, func() bool { return s.Sure() })
	equal(t, "after the rescan", mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","type":"units"}`),
		toolJSON(t, b, nil, "record", "list", "--store", b.ID, "--type=units"))
	if s.LastRescan.IsZero() {
		t.Fatal("no rescan recorded")
	}
}

func TestReconcileAloneCatchesAChange(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, func(e *Engine) { e.NoWatch = true; e.Reconcile = 300 * time.Millisecond })
	srv := &Server{Eng: e}
	loaded(t, e, b)
	v0 := version(t, srv, b)
	file, title := anItem(t, b)
	retitle(t, b, file, title, title+" (no event)")
	took := eventually(t, 5*time.Second, func() bool { return version(t, srv, b) != v0 })
	t.Logf("the reconcile saw it in %s", took.Round(time.Millisecond))
	// fresh: true checks before answering (a caller that must be sure)
	retitle(t, b, file, title, title+" (fresh)")
	res := mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","type":"items","keys":"title","fresh":true}`)
	if !strings.Contains(string(res), "(fresh)") {
		t.Fatal("fresh: true answered from before the edit")
	}
}

func refreshes(s *Store) int {
	s.statMu.Lock()
	defer s.statMu.Unlock()
	return s.Refreshes
}

// quiet fails when the store is loaded again within d
func quiet(t *testing.T, s *Store, d time.Duration, what string) {
	t.Helper()
	n := refreshes(s)
	for t0 := time.Now(); time.Since(t0) < d; time.Sleep(20 * time.Millisecond) {
		if m := refreshes(s); m != n {
			s.statMu.Lock()
			why := s.LastReason
			s.statMu.Unlock()
			t.Fatalf("%s: loaded again %d time(s) in %s (%s)", what, m-n, time.Since(t0).Round(time.Millisecond), why)
		}
	}
}

// chive (anfs-550zy): what changes no content reloads nothing. dsmd's own refresh runs dsm index,
// which reads the store's files (the commits' map by git hash-object: on macOS kqueue reports the
// access as a Chmod event); a read, a chmod to the same mode, a touch and the same bytes written
// again are no change. A real write is seen under 1 s, and a burst of them is one refresh or two.
func TestWhatChangesNothingReloadsNothing(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	s := loaded(t, e, b)
	quiet(t, s, 2*time.Second, "after the first load")
	n0 := refreshes(s)
	s.Refresh("test: a refresh of its own")
	eventually(t, 5*time.Second, func() bool { return refreshes(s) > n0 })
	quiet(t, s, 2*time.Second, "after its own refresh (dsm index's reads)")

	file, title := anItem(t, b)
	p := filepath.Join(b.Store, file)
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	text, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(b.Store, ".anfs", "commits-map.tsv")); err == nil {
		for i := 0; i < 3; i++ {
			b.Git(t, b.Store, "hash-object", "--", ".anfs/commits-map.tsv")
		}
	}
	b.Git(t, b.Store, "hash-object", "--", file)
	if err := os.Chmod(p, fi.Mode().Perm()); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := os.Chtimes(p, now, now); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, text, fi.Mode().Perm()); err != nil {
		t.Fatal(err)
	}
	quiet(t, s, 2*time.Second, "after reads, a chmod, a touch and the same bytes written again")

	v0 := version(t, srv, b)
	n1 := refreshes(s)
	retitle(t, b, file, title, title+" (a real write)")
	// dsmd's part under 1 s (the events gathered, the fingerprint compared, the load begun); the
	// load's own is dsm index's
	w := time.Now()
	began := eventually(t, time.Second, func() bool {
		s.statMu.Lock()
		defer s.statMu.Unlock()
		return s.LoadBegan.After(w)
	})
	took := eventually(t, 5*time.Second, func() bool { return version(t, srv, b) != v0 })
	t.Logf("a real write: its refresh begun in %s, seen in %s", began.Round(time.Millisecond), (began + took).Round(time.Millisecond))
	quiet(t, s, 2*time.Second, "after a real write's refresh")
	if n := refreshes(s) - n1; n != 1 {
		t.Fatalf("a real write: %d refreshes, want 1", n)
	}

	n2 := refreshes(s)
	for i := 0; i < 20; i++ {
		retitle(t, b, file, title, title+" (a burst "+strings.Repeat("!", i+1)+")")
		time.Sleep(20 * time.Millisecond)
	}
	eventually(t, 3*time.Second, func() bool {
		res, err := call(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","type":"items","keys":"title"}`)
		return err == nil && strings.Contains(string(res), "(a burst "+strings.Repeat("!", 20)+")")
	})
	quiet(t, s, 2*time.Second, "after a burst")
	if n := refreshes(s) - n2; n < 1 || n > 2 {
		t.Fatalf("a burst of 20 writes: %d refreshes, want 1 or 2", n)
	}
}

// The kinds register is an input of the store's version (the types dsm keeps): a change of it is
// seen by its file events, the same bytes written again are none.
func TestKindsRegisterIsSeen(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	s := loaded(t, e, b)
	reg := e.kindsFile()
	text, err := os.ReadFile(reg)
	if err != nil {
		t.Skipf("no kinds register: %v", err)
	}
	t.Cleanup(func() { _ = os.WriteFile(reg, text, 0o644) })
	var kept []string
	for _, l := range strings.Split(string(text), "\n") {
		if !strings.HasPrefix(l, "units ") {
			kept = append(kept, l)
		}
	}
	if len(kept) == len(strings.Split(string(text), "\n")) {
		t.Skip("the register declares no units")
	}
	units := `{"store":"` + b.ID + `","type":"units"}`
	mustCall(t, srv, "dsm.record.list", units)
	quiet(t, s, time.Second, "after the first load")
	if err := os.WriteFile(reg, text, 0o644); err != nil {
		t.Fatal(err)
	}
	quiet(t, s, 2*time.Second, "after the register's same bytes written again")
	v0 := version(t, srv, b)
	// replaced as kinds.sh does it: a temporary file renamed
	tmp := reg + ".1"
	if err := os.WriteFile(tmp, []byte(strings.Join(kept, "\n")), 0o644); err != nil {
		t.Fatal(err)
	}
	w := time.Now()
	if err := os.Rename(tmp, reg); err != nil {
		t.Fatal(err)
	}
	began := eventually(t, time.Second, func() bool {
		s.statMu.Lock()
		defer s.statMu.Unlock()
		return s.LoadBegan.After(w)
	})
	// a change of the types is dsm index's whole build
	took := eventually(t, 30*time.Second, func() bool { return version(t, srv, b) != v0 })
	t.Logf("a change of the kinds register: its refresh begun in %s, seen in %s", began.Round(time.Millisecond), (began + took).Round(time.Millisecond))
	if _, err := call(t, srv, "dsm.record.list", units); err == nil || err.Code != CodeUnavailable {
		t.Fatalf("units with no units kind: %v, want not answered here", err)
	}
	if err := os.WriteFile(reg, text, 0o644); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool { return version(t, srv, b) == v0 })
	mustCall(t, srv, "dsm.record.list", units)
}

// dsm.index.watch (anfs-a58qo): without after, the snapshots swapped in so far at once; with it,
// an answer once a store's version moved (a hand edit), else after wait as it was; its params
// checked.
func TestIndexWatchAnswersWhenAVersionMoves(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	loaded(t, e, b)
	var w struct {
		Moved uint64 `json:"moved"`
	}
	if err := jsonUnmarshal(mustCall(t, srv, "dsm.index.watch", `{}`), &w); err != nil {
		t.Fatal(err)
	}
	n := w.Moved
	if n == 0 {
		t.Fatal("a loaded store and no snapshot swapped in")
	}
	t0 := time.Now()
	if err := jsonUnmarshal(mustCall(t, srv, "dsm.index.watch", fmt.Sprintf(`{"after":%d,"wait":0.2}`, n)), &w); err != nil {
		t.Fatal(err)
	}
	if w.Moved != n || time.Since(t0) < 150*time.Millisecond {
		t.Fatalf("nothing moved: %d after %s, want %d after the wait", w.Moved, time.Since(t0), n)
	}
	done := make(chan uint64, 1)
	go func() {
		var got struct {
			Moved uint64 `json:"moved"`
		}
		res, err := call(t, srv, "dsm.index.watch", fmt.Sprintf(`{"after":%d,"wait":20}`, n))
		if err == nil {
			_ = jsonUnmarshal(res, &got)
		}
		done <- got.Moved
	}()
	v0 := version(t, srv, b)
	file, title := anItem(t, b)
	t0 = time.Now()
	retitle(t, b, file, title, title+" (watched)")
	select {
	case got := <-done:
		if got <= n {
			t.Fatalf("answered %d, after %d", got, n)
		}
		t.Logf("the watch answered %s after a hand edit", time.Since(t0).Round(time.Millisecond))
	case <-time.After(15 * time.Second):
		t.Fatal("no answer 15 s after a hand edit")
	}
	if version(t, srv, b) == v0 {
		t.Fatal("answered, and the version did not move")
	}
	for _, bad := range []string{`{"after":-1}`, `{"after":"x"}`, `{"wait":"x"}`, `{"store":"x"}`} {
		if _, err := call(t, srv, "dsm.index.watch", bad); err == nil {
			t.Fatalf("%s: answered", bad)
		}
	}
}
