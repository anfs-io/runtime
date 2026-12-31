package rpc

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A fake anfs that composes rpc.discover as the CLI does: every tool's __schema (here s's, which
// counts its calls in schema.log) for __rpctable and for each rpc.discover anfs rpc answers. Its
// __rpctable waits for the file slow to go when it is there (a load in flight).
const discoverAnfs = `#!/bin/sh
case "$1" in
  __rpctable) "$DIR/s" __schema >/dev/null
              while [ -f "$DIR/slow" ]; do sleep 0.02; done
              cat "$DIR/table.json" ;;
  rpc) IFS= read -r line; printf '%s\n' "$line" >> "$DIR/fallback.log"
       case "$line" in *rpc.discover*) "$DIR/s" __schema >/dev/null ;; esac
       printf '{"jsonrpc":"2.0","id":0,"result":{"fallback":"%s"}}\n' "$3" ;;
esac
`

const schemaTool = `#!/bin/sh
[ "$1" = __schema ] && { echo x >> "$DIR/schema.log"; echo '{"tool":"s","methods":[]}'; }
`

// the table: one method of s, and rpc.discover's document with info.version v (spaces and a
// key order of its own, as the CLI's: kept byte for byte)
func discoverTable(dir, v string) string {
	return fmt.Sprintf(`{"discover":{"openrpc":"1.3.2", "info":{"version":%q,"x-anfs-timeout":60},"methods":[`+
		`{"name":"s.list","x-anfs-command":"list","x-anfs-tool":"s","x-anfs-grant":"read","params":[]},`+
		`{"name":"rpc.discover","params":[],"x-anfs-grant":"read","x-anfs-tool":"anfs"}],"x-anfs-tools":{"s":{"version":"1.0.0"}}},`+
		`"bins":{"s":%q,"anfs":%q},"watch":[%q]}`, v, filepath.Join(dir, "s"), filepath.Join(dir, "anfs"), filepath.Join(dir, "s"))
}

func discoverFixture(t *testing.T) (*fixture, func() int) {
	t.Helper()
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "anfs"), []byte(discoverAnfs), 0o755)
	os.WriteFile(filepath.Join(dir, "s"), []byte(schemaTool), 0o755)
	os.WriteFile(filepath.Join(dir, "table.json"), []byte(discoverTable(dir, "0.52.0")), 0o644)
	srv := &Server{Anfs: filepath.Join(dir, "anfs"), Env: []string{"DIR=" + dir, "PATH=/usr/bin:/bin", "HOME=" + dir},
		Timeout: 5 * time.Second, Tmp: dir, Logf: t.Logf, CheckEvery: time.Millisecond}
	schemas := func() int {
		b, _ := os.ReadFile(filepath.Join(dir, "schema.log"))
		return strings.Count(string(b), "\n")
	}
	return &fixture{dir: dir, srv: srv}, schemas
}

// docOf is the table's discover document as table.json has it, byte for byte
func docOf(t *testing.T, dir string) string {
	t.Helper()
	var raw struct {
		Discover json.RawMessage `json:"discover"`
	}
	b, _ := os.ReadFile(filepath.Join(dir, "table.json"))
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	return string(raw.Discover)
}

// rpc.discover with no params is the table's document, byte for byte as the CLI gave it: no
// tool's __schema runs for it after the load (it ran every one per read before, through anfs
// rpc); with params (a method's name or glob) it is still the CLI's
func TestDiscoverFromTheTable(t *testing.T) {
	f, schemas := discoverFixture(t)
	if err := f.srv.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := schemas(); n != 1 {
		t.Fatalf("the load ran __schema %d times", n)
	}
	doc := docOf(t, f.dir)
	got := f.serve(t, "read", req(1, "rpc.discover", ""), req(2, "rpc.discover", `{}`), req(3, "rpc.discover", `null`))
	got = append(got, f.serve(t, "write", `{"jsonrpc":"2.0","id":"w","method":"rpc.discover","params":{}}`)...)
	want := map[string]bool{}
	for _, id := range []string{"1", "2", "3", `"w"`} {
		want[`{"jsonrpc":"2.0","id":`+id+`,"result":`+doc+`}`] = true
	}
	for _, l := range got {
		if !want[l] {
			t.Errorf("not the table's document: %.200s", l)
		}
		delete(want, l)
	}
	if len(want) > 0 {
		t.Errorf("unanswered: %d of 4", len(want))
	}
	if n := schemas(); n != 1 {
		t.Errorf("__schema ran %d times for 4 reads after the load (1: the load's)", n)
	}
	if fb := f.fallbacks(); len(fb) != 0 {
		t.Errorf("to the CLI: %q", fb)
	}
	if st := f.srv.Stats(); st.Discovered != 4 || st.Fallback != 0 {
		t.Errorf("stats %+v", st)
	}
	// a filter, the API's own params: the CLI's (it asks only the tools the names can be)
	for i, p := range []string{`{"method":"s.*"}`, `{"rpc_timeout":30}`, `{"streaming":true}`} {
		f.serve(t, "read", req(10+i, "rpc.discover", p))
	}
	if fb := f.fallbacks(); len(fb) != 3 {
		t.Errorf("with params, %d of 3 to the CLI: %q", len(fb), fb)
	}
}

// A tool that changed (a stamp the table watches: its executable's size and mtime) reads the
// table again once, and rpc.discover waits for that read rather than run the CLI beside it
func TestDiscoverAfterAToolChanged(t *testing.T) {
	f, schemas := discoverFixture(t)
	if err := f.srv.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.serve(t, "read", req(1, "rpc.discover", ""))
	os.WriteFile(filepath.Join(f.dir, "table.json"), []byte(discoverTable(f.dir, "0.53.0")), 0o644)
	os.WriteFile(filepath.Join(f.dir, "s"), []byte(schemaTool+"# changed\n"), 0o755)
	time.Sleep(5 * time.Millisecond)
	for i := range 3 {
		got := f.serve(t, "read", req(2+i, "rpc.discover", ""))
		if len(got) != 1 || !strings.Contains(got[0], `"version":"0.53.0"`) {
			t.Fatalf("read %d after the change: %.200q", i, got)
		}
	}
	if n := schemas(); n != 2 {
		t.Errorf("__schema ran %d times (2: the first load's, the change's)", n)
	}
	if fb := f.fallbacks(); len(fb) != 0 {
		t.Errorf("to the CLI: %q", fb)
	}
}

// At anfsd's start the table loads in the background: an rpc.discover then waits for that load
// (computed once, not again by anfs rpc beside it); a Reload asked while one is read (a source
// pulled mid-load) reads it once more after it, and only once
func TestDiscoverWaitsForTheLoad(t *testing.T) {
	f, schemas := discoverFixture(t)
	slow := filepath.Join(f.dir, "slow")
	os.WriteFile(slow, nil, 0o644)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.srv.Start(ctx)
	answered := make(chan []string, 1)
	go func() { answered <- f.serve(t, "read", req(1, "rpc.discover", "")) }()
	time.Sleep(100 * time.Millisecond)
	select {
	case got := <-answered:
		t.Fatalf("answered before the load ended: %.200q", got)
	default:
	}
	f.srv.Reload(ctx)
	f.srv.Reload(ctx)
	os.Remove(slow)
	got := <-answered
	if len(got) != 1 || got[0] != `{"jsonrpc":"2.0","id":1,"result":`+docOf(t, f.dir)+`}` {
		t.Errorf("not the table's document: %.200q", got)
	}
	deadline := time.Now().Add(5 * time.Second)
	for schemas() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	f.srv.Wait(ctx)
	for {
		f.srv.mu.Lock()
		loading := f.srv.loading
		f.srv.mu.Unlock()
		if !loading || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if n := schemas(); n != 2 {
		t.Errorf("__schema ran %d times (2: the start's load, one more for the Reloads asked during it)", n)
	}
	if fb := f.fallbacks(); len(fb) != 0 {
		t.Errorf("to the CLI: %q", fb)
	}
}
