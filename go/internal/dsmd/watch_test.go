package dsmd

import (
	"context"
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
