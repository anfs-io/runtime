package dsmd

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// wire_test: the toolkit API's wire on dsmd's one socket (contract 2): a token line read and
// skipped, JSON-RPC's errors, several requests in flight on one connection, no write method (a
// write is absent: the tool's), every shape it does not answer equal 69. No store needed: the
// engine's dsm is one that is not there (its reads fail: 69).

func wireServer(t *testing.T) *Server {
	t.Helper()
	e := &Engine{Dsm: filepath.Join(t.TempDir(), "no-dsm"), Env: []string{"PATH=/usr/bin:/bin", "HOME=" + t.TempDir()},
		Scope: Scope{Kind: "host"}, Logf: t.Logf, NoWatch: true}
	ctx, cancel := context.WithCancel(context.Background())
	e.Start(ctx)
	t.Cleanup(func() { e.Close(); cancel() })
	return &Server{Eng: e, Version: "test"}
}

func shortDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("/tmp", "dsmd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

type resp struct {
	ID     json.RawMessage `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *RPCError       `json:"error"`
}

func TestWireOnTheSocket(t *testing.T) {
	srv := wireServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	path := filepath.Join(shortDir(t), "d", "dsmd.sock")
	closeL, err := srv.Listen(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeL()
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Errorf("socket mode %v", fi.Mode().Perm())
	}
	if fi, _ := os.Stat(filepath.Dir(path)); fi.Mode().Perm() != 0o700 {
		t.Errorf("directory mode %v", fi.Mode().Perm())
	}
	// another dsmd never takes a socket one answers on
	if _, err := (&Server{Eng: srv.Eng}).Listen(ctx, path); err == nil {
		t.Fatal("took a socket that answers")
	}
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	lines := []string{
		`{"token":"whatever"}`,
		`{"jsonrpc":"2.0","id":1,"method":"rpc.discover"}`,
		`{"jsonrpc":"2.0","id":2,"method":"dsm.record.update","params":{"store":"x","ref":"a","set":{"state":"done"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"dsm.record.list","params":{"store":"x","up":true}}`,
		`{"jsonrpc":"2.0","id":4,"method":"dsm.record.show","params":{"store":"x","ref":"a"}}`,
		`{"jsonrpc":"2.0","method":"rpc.discover"}`,
		`not json`,
		`{"id":5,"method":"rpc.discover"}`,
		`{"jsonrpc":"2.0","id":"six","method":"dsm.record.list","params":{"store":"x"}}`,
		`{"jsonrpc":"2.0","id":7,"method":"dsm.record.list","params":[1]}`,
	}
	fmt.Fprint(c, strings.Join(lines, "\n")+"\n")
	got := map[string]resp{}
	sc := bufio.NewScanner(c)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	for len(got) < 8 && sc.Scan() {
		var r resp
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatalf("a line that is no response: %q", sc.Text())
		}
		got[string(r.ID)] = r
	}
	if len(got) != 8 {
		t.Fatalf("%d answers (a notification answered, or one missing): %v", len(got), got)
	}
	var disc struct {
		Methods []struct {
			Name  string `json:"name"`
			Grant string `json:"x-anfs-grant"`
		} `json:"methods"`
	}
	_ = json.Unmarshal(got["1"].Result, &disc)
	if len(disc.Methods) == 0 {
		t.Fatalf("rpc.discover: %s", got["1"].Result)
	}
	for _, m := range disc.Methods {
		if m.Grant != "read" || strings.HasSuffix(m.Name, ".update") || strings.HasSuffix(m.Name, ".create") {
			t.Errorf("a method that is no read: %s (%s)", m.Name, m.Grant)
		}
	}
	codes := map[string]int{"2": CodeNoMethod, "3": CodeUnavailable, "4": CodeUnavailable, "null": CodeParse,
		"5": CodeInvalid, `"six"`: CodeUnavailable, "7": CodeInvalid}
	for id, code := range codes {
		if r := got[id]; r.Error == nil || r.Error.Code != code {
			t.Errorf("id %s: %+v, want error %d", id, r.Error, code)
		}
	}
}

func TestParamsNotAnsweredEqual(t *testing.T) {
	srv := wireServer(t)
	for _, c := range []struct{ method, params string }{
		{"dsm.record.list", `{"store":"x","sort":"id"}`},
		{"dsm.record.list", `{"store":"x","streaming":true}`},
		{"dsm.record.list", `{"store":["x"]}`},
		{"dsm.record.list", `{"store":""}`},
		{"dsm.record.list", `{"store":"x","keys":"text"}`},
		{"dsm.record.list", `{"store":"x","where":"=x"}`},
		// a view: --up, --type, a key dsm splits or expands, a value list dsm reads its own way
		{"dsm.record.list", `{"store":"x","view":"wim","up":true}`},
		{"dsm.record.list", `{"store":"x","view":"wim","type":"items"}`},
		{"dsm.record.list", `{"store":"x","view":"wim","keys":"id*"}`},
		{"dsm.record.list", `{"store":"x","view":"wim","keys":"id state"}`},
		{"dsm.record.list", `{"store":"x","view":"wim","keys":"id,a=b"}`},
		{"dsm.record.list", `{"store":"x","view":"wim","where":"id=a,,b"}`},
		{"dsm.record.list", `{"store":"x","view":"wim","where":"id=a,"}`},
		{"dsm.record.list", `{"store":"x","view":"wim","where":"a b=c"}`},
		{"dsm.question.list", `{"store":"x","state":"nope"}`},
		{"dsm.store.list", `{"space":"x"}`},
		{"dsm.index.list", `{"stores":"x","fresh":true}`},
		{"dsm.record.list", `{"store":"x"}`}, // dsm fails: the tool's path
	} {
		if _, e := call(t, srv, c.method, c.params); e == nil || e.Code != CodeUnavailable {
			t.Errorf("%s %s: %v, want 69", c.method, c.params, e)
		}
	}
	// a null param is as none
	if _, e := call(t, srv, "dsm.index.list", `{"stores":null,"up":null}`); e != nil {
		t.Errorf("nulls: %v", e)
	}
}

func TestParseWhereAndKeys(t *testing.T) {
	w, err := ParseWhere("state=ready,active")
	if err != nil || w.Key != "state" || len(w.Values) != 2 {
		t.Fatalf("%+v %v", w, err)
	}
	if w, err := ParseWhere("tags="); err != nil || len(w.Values) != 0 {
		t.Fatalf("none: %+v %v", w, err)
	}
	for _, bad := range []string{"state", "=x", "a b=c", "state=a,", "state=,a", "k=a\nb"} {
		if _, err := ParseWhere(bad); err == nil {
			t.Errorf("%q answered", bad)
		}
	}
	keys, body, err := ParseKeys("state,,title,body")
	if err != nil || !body || strings.Join(keys, " ") != "state title" {
		t.Fatalf("%v %v %v", keys, body, err)
	}
	for _, bad := range []string{"git", "files", "text", "items:body", "a b", "x*"} {
		if _, _, err := ParseKeys(bad); err == nil {
			t.Errorf("keys %q answered", bad)
		}
	}
}

func TestScopeFromMachineYML(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "machine.yml")
	if sc, err := ReadScope(p); err != nil || sc.Kind != "organisation" {
		t.Fatalf("none: %+v %v", sc, err)
	}
	os.WriteFile(p, []byte("organizations: {}\ndsmd: {scope: host}\n"), 0o644)
	if sc, err := ReadScope(p); err != nil || sc.Kind != "host" || sc.Where != p {
		t.Fatalf("host: %+v %v", sc, err)
	}
	os.WriteFile(p, []byte("dsmd: {scope: galaxy}\n"), 0o644)
	if _, err := ReadScope(p); err == nil {
		t.Fatal("galaxy taken")
	}
	env := map[string]string{"HOME": "/h", "ANFS_STATE_HOME": "/s", "XDG_RUNTIME_DIR": "/r"}
	get := func(k string) string { return env[k] }
	if p := DefaultSocket(get); p != "/r/anfs/sockets/dsmd.sock" {
		t.Errorf("a runtime directory (Linux): %s", p)
	}
	env["ANFS_RUNTIME_HOME"] = "/a"
	if p := DefaultSocket(get); p != "/a/sockets/dsmd.sock" {
		t.Errorf("ANFS_RUNTIME_HOME: %s", p)
	}
	delete(env, "ANFS_RUNTIME_HOME")
	delete(env, "XDG_RUNTIME_DIR")
	if p := DefaultSocket(get); p != "/s/sockets/dsmd.sock" {
		t.Errorf("no runtime directory (macOS): %s", p)
	}
	delete(env, "ANFS_STATE_HOME")
	if p := DefaultSocket(get); p != "/h/.local/state/anfs/sockets/dsmd.sock" {
		t.Errorf("no runtime directory, no state home: %s", p)
	}
}

func TestScopeVisibility(t *testing.T) {
	sp := func(s string) *string { return &s }
	a := StoreInfo{ID: "a", Space: sp("anfs/technical"), SourceID: "anfs/technical/docs"}
	b := StoreInfo{ID: "b", Space: sp("anfs"), SourceID: "anfs/docs"}
	c := StoreInfo{ID: "c", Space: sp("rws/technical"), SourceID: "rws/technical/docs"}
	for _, x := range []struct {
		kind       string
		ab, ac, aa bool
	}{{"host", true, true, true}, {"organisation", true, false, true}, {"space", false, false, true}} {
		s := &Server{Eng: &Engine{Scope: Scope{Kind: x.kind}}}
		if s.visible(a, b) != x.ab || s.visible(a, c) != x.ac || s.visible(a, a) != x.aa {
			t.Errorf("%s: %v %v %v", x.kind, s.visible(a, b), s.visible(a, c), s.visible(a, a))
		}
	}
}
