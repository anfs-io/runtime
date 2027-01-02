package dsmd

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/dsmd/dsmdtest"
)

// The tests' store is dsmdtest's sandbox (DSMD_TEST_STORE: a copy of a docs store); the tests
// that need the real dsm skip without it. wire_test needs none.

func TestMain(m *testing.M) {
	code := m.Run()
	dsmdtest.Cleanup()
	os.Exit(code)
}

// newEngine is an engine of the box's stores (scope host), closed after the test.
func newEngine(t *testing.T, b *dsmdtest.Box, tune func(*Engine)) *Engine {
	t.Helper()
	e := &Engine{Env: b.Env, Scope: Scope{Kind: "host", Where: "test"}, Logf: t.Logf}
	if tune != nil {
		tune(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	e.Start(ctx)
	t.Cleanup(func() { e.Close(); cancel(); time.Sleep(20 * time.Millisecond) })
	return e
}

// call is a method's answer through the server: its result, else its error
func call(t *testing.T, srv *Server, method, params string) (json.RawMessage, *RPCError) {
	t.Helper()
	line := `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":` + params + `}`
	resp := srv.Handle(context.Background(), []byte(line))
	var r struct {
		Result json.RawMessage `json:"result"`
		Error  *RPCError       `json:"error"`
	}
	if err := json.Unmarshal(resp, &r); err != nil {
		t.Fatalf("%s %s: %v: %s", method, params, err, resp)
	}
	return r.Result, r.Error
}

func mustCall(t *testing.T, srv *Server, method, params string) json.RawMessage {
	t.Helper()
	res, e := call(t, srv, method, params)
	if e != nil {
		t.Fatalf("%s %s: %v", method, params, e)
	}
	return res
}

// toolJSON is what anfs rpc makes of the tool's --json output: the one value, its white space
// around taken off (internal/rpc's compact: the line as printed)
func toolJSON(t testing.TB, b *dsmdtest.Box, env []string, args ...string) []byte {
	t.Helper()
	if env == nil {
		env = b.Env
	}
	out := dsmdtest.Run(t, env, b.Dir, "dsm", append(args, "--json")...)
	v := bytes.TrimSpace([]byte(out))
	if bytes.ContainsAny(v, "\n\r") {
		var c bytes.Buffer
		if err := json.Compact(&c, v); err != nil {
			t.Fatalf("dsm %v: %v", args, err)
		}
		v = c.Bytes()
	}
	return v
}

// equal fails unless dsmd's result is byte for byte the tool's
func equal(t *testing.T, what string, got json.RawMessage, want []byte) {
	t.Helper()
	if !bytes.Equal(got, want) {
		var g, w any
		_ = json.Unmarshal(got, &g)
		_ = json.Unmarshal(want, &w)
		t.Fatalf("%s: dsmd's answer is not the tool's (%d bytes against %d)\n dsmd: %.300s\n tool: %.300s", what, len(got), len(want), got, want)
	}
}

// eventually waits up to d for ok, the time it took.
func eventually(t *testing.T, d time.Duration, ok func() bool) time.Duration {
	t.Helper()
	t0 := time.Now()
	for time.Since(t0) < d {
		if ok() {
			return time.Since(t0)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("not within %s", d)
	return 0
}

// anItem is a file of an item of the store and its title
func anItem(t *testing.T, b *dsmdtest.Box) (string, string) {
	t.Helper()
	var rows []struct {
		File  string `json:"file"`
		Title string `json:"title"`
	}
	if err := json.Unmarshal(toolJSON(t, b, nil, "record", "list", "--store", b.ID, "--type=items", "--keys", "title"), &rows); err != nil || len(rows) == 0 {
		t.Fatalf("no item: %v", err)
	}
	return rows[len(rows)/2].File, rows[len(rows)/2].Title
}

// retitle writes title in place of the item's title line (an outside edit), put back after the test
func retitle(t *testing.T, b *dsmdtest.Box, file, old, title string) {
	t.Helper()
	p := filepath.Join(b.Store, file)
	text, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	s := string(text)
	i := strings.Index(s, "\ntitle: ")
	if i < 0 {
		t.Fatalf("%s: no title line", file)
	}
	j := strings.Index(s[i+1:], "\n")
	s = s[:i+1] + "title: " + jsonQuote(title) + s[i+1+j:]
	if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.WriteFile(p, text, 0o644) })
}

func jsonQuote(s string) string { b, _ := json.Marshal(s); return string(b) }

func jsonUnmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
