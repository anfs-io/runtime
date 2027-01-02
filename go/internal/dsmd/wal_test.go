package dsmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sqlite3 "modernc.org/sqlite/lib"
)

// wal_test: dsmd reads dsm's index in WAL mode (chowder, anfs-48dbt): its snapshot opens (the
// image a rollback database: a WAL-marked one failed every load, 2026-12-31), whatever WAL files
// are beside the index, never writing it, and neither waiting for a writer's transaction nor
// delaying its commit.

// walIndex is a WAL database at dir/i.sqlite3 with n rows in t, written as dsm writes (its own
// read-write connection: no other program), left open for the caller to write more.
func walIndex(t *testing.T, n int) (string, *Conn) {
	t.Helper()
	db := filepath.Join(t.TempDir(), "i.sqlite3")
	w, err := open(db, sqlite3.SQLITE_OPEN_READWRITE|sqlite3.SQLITE_OPEN_CREATE|sqlite3.SQLITE_OPEN_NOMUTEX)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	if mode, err := w.Value("PRAGMA journal_mode=WAL"); err != nil || mode != "wal" {
		t.Fatalf("journal mode %q %v", mode, err)
	}
	if err := w.Exec("PRAGMA wal_autocheckpoint=0; CREATE TABLE t(x TEXT); WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < CAST(?1 AS INTEGER)) INSERT INTO t SELECT printf('%0200d', i) FROM n", itoa(n)); err != nil {
		t.Fatal(err)
	}
	return db, w
}

func itoa(n int) string { return fmtInt(n) }

func fmtInt(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

func count(t *testing.T, im *Image) string {
	t.Helper()
	c, err := OpenImage(im)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	v, err := c.Value("SELECT count(*) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestLoadFileReadsAWALIndex(t *testing.T) {
	db, w := walIndex(t, 1000)
	// its rows still in the -wal (no checkpoint), the writer open
	if fi, err := os.Stat(db + "-wal"); err != nil || fi.Size() == 0 {
		t.Fatalf("no frames in the wal: %v", err)
	}
	im, err := LoadFile(db)
	if err != nil {
		t.Fatal(err)
	}
	defer im.Free()
	if n := count(t, im); n != "1000" {
		t.Fatalf("rows %s", n)
	}
	// the writer gone, its WAL files removed (a connection without persist_wal): read all the same
	w.Close()
	for _, f := range []string{"-wal", "-shm"} {
		_ = os.Remove(db + f)
	}
	im2, err := LoadFile(db)
	if err != nil {
		t.Fatal(err)
	}
	defer im2.Free()
	if n := count(t, im2); n != "1000" {
		t.Fatalf("rows %s", n)
	}
	// still WAL, nothing written by dsmd's connection
	c, err := OpenFile(db)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if mode, _ := c.Value("PRAGMA journal_mode"); mode != "wal" {
		t.Fatalf("journal mode %q", mode)
	}
	if err := c.Exec("INSERT INTO t VALUES ('x')"); err == nil || !strings.Contains(err.Error(), "readonly") {
		t.Fatalf("a write through dsmd's connection: %v", err)
	}
}

func TestLoadFileNeverWaitsForAWriter(t *testing.T) {
	db, w := walIndex(t, 2000)
	if err := w.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatal(err)
	}
	// a refresh's transaction open, uncommitted: the load reads what was committed, at once
	if err := w.Exec("BEGIN IMMEDIATE; DELETE FROM t WHERE rowid % 2 = 0"); err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	im, err := LoadFile(db)
	if err != nil {
		t.Fatal(err)
	}
	defer im.Free()
	if d := time.Since(t0); d > 2*time.Second {
		t.Fatalf("the load waited %s for the writer", d)
	}
	if n := count(t, im); n != "2000" {
		t.Fatalf("rows %s, the committed 2000", n)
	}
	// a reader of dsmd's holding a read open: the refresh commits without waiting for it
	r, err := OpenFile(db)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err := r.Exec("BEGIN; SELECT count(*) FROM t"); err != nil {
		t.Fatal(err)
	}
	t0 = time.Now()
	if err := w.Exec("COMMIT"); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(t0); d > 2*time.Second {
		t.Fatalf("the commit waited %s for the reader", d)
	}
	if v, _ := r.Value("SELECT count(*) FROM t"); v != "2000" {
		t.Fatalf("the reader's snapshot moved: %s", v)
	}
	_ = r.Exec("COMMIT")
	im2, err := LoadFile(db)
	if err != nil {
		t.Fatal(err)
	}
	defer im2.Free()
	if n := count(t, im2); n != "1000" {
		t.Fatalf("rows %s after the commit", n)
	}
}
