package dsmd

import (
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/dsmd/dsmdtest"
)

// snapshot_test: a reader mid-refresh keeps the snapshot of its moment (lifeboat section 4):
// each snapshot is immutable and swapped whole; the old one is freed when its last reader is done.

func TestAReaderKeepsItsSnapshot(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	s := loaded(t, e, b)
	held, release, err := s.Snap()
	if err != nil {
		t.Fatal(err)
	}
	q := ListQuery{Types: []string{"items"}, Keys: []string{"title"}}
	before, err := s.List(held, q)
	if err != nil {
		t.Fatal(err)
	}
	file, title := anItem(t, b)
	retitle(t, b, file, title, title+" (a newer snapshot)")
	eventually(t, 5*time.Second, func() bool { return s.cur.Load() != held })
	// the held one answers as of its moment, from its own bytes (not its answer cache)
	held.cache.Clear()
	again, err := s.List(held, q)
	if err != nil {
		t.Fatal(err)
	}
	if again != before || strings.Contains(again, "(a newer snapshot)") {
		t.Fatal("a held snapshot changed under its reader")
	}
	now, rel2, err := s.Snap()
	if err != nil {
		t.Fatal(err)
	}
	defer rel2()
	if now.Version == held.Version {
		t.Fatal("the new snapshot has the old version")
	}
	if got, _ := s.List(now, q); !strings.Contains(got, "(a newer snapshot)") {
		t.Fatal("the new snapshot lacks the edit")
	}
	release()
	held.mu.Lock()
	freed := held.img == nil
	held.mu.Unlock()
	if !freed {
		t.Fatal("the retired snapshot was not freed after its last reader")
	}
}
