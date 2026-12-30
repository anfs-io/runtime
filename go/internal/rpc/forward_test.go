package rpc

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// forward_test: a method the table declares served by a resident server is forwarded there
// under its grant, the answer the server's; refused (an error, 69, no server, too slow) the
// tool runs, its answer and its errors the tool's. The server is a fake on a unix socket, the
// tool a fake script: never a real one (the real dsm and dsmd: forward_equal_test).

// a fake tool, s: records, count and fail, each logging its argv
const fakeStoreTool = `#!/bin/sh
[ "$1" = --json ] && shift
printf '%s\n' "$*" >> "$DIR/argv.log"
cmd="$1"; shift
case "$cmd" in
  records) cat "$DIR/records.json" ;;
  count) [ -f "$DIR/count.sleep" ] && sleep "$(cat "$DIR/count.sleep")"; cat "$DIR/count.json" ;;
  fail) echo "the tool's own error" >&2; exit 3 ;;
  write) echo '{"item":"x","status":"done"}' ;;
esac
`

// fakeEngine is a resident server: its answers by method, its versions, every request it got
type fakeEngine struct {
	path     string
	mu       sync.Mutex
	got      []string // method params
	answer   map[string]string
	versions map[string]string
	moved    uint64        // the versions changed so far (s.index.watch's count)
	movedCh  chan struct{} // closed at each change
	delay    time.Duration
	l        net.Listener
}

func newFakeEngine(t *testing.T, path string) *fakeEngine {
	t.Helper()
	f := &fakeEngine{path: path, answer: map[string]string{}, versions: map[string]string{}}
	f.start(t)
	return f
}

func (f *fakeEngine) start(t *testing.T) {
	t.Helper()
	_ = os.MkdirAll(filepath.Dir(f.path), 0o700)
	_ = os.Remove(f.path)
	l, err := net.Listen("unix", f.path)
	if err != nil {
		t.Fatal(err)
	}
	f.l = l
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go f.serve(c)
		}
	}()
}

func (f *fakeEngine) stop() { f.l.Close(); os.Remove(f.path) }

func (f *fakeEngine) serve(c net.Conn) {
	defer c.Close()
	sc := bufio.NewScanner(c)
	for sc.Scan() {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal(sc.Bytes(), &req) != nil {
			return
		}
		if strings.HasSuffix(req.Method, ".index.watch") {
			f.watchAnswer(c, req.ID, req.Params)
			continue
		}
		f.mu.Lock()
		f.got = append(f.got, req.Method+" "+string(req.Params))
		delay := f.delay
		res, ok := f.answer[req.Method]
		if strings.HasSuffix(req.Method, ".index.list") {
			var p struct {
				Stores []string `json:"stores"`
			}
			_ = json.Unmarshal(req.Params, &p)
			v := map[string]string{}
			for _, s := range p.Stores {
				if ver, ok := f.versions[s]; ok {
					v[s] = ver
				}
			}
			b, _ := json.Marshal(map[string]any{"versions": v})
			res, ok = string(b), true
		}
		f.mu.Unlock()
		time.Sleep(delay)
		if ok && strings.HasPrefix(res, "error:") {
			fmt.Fprintf(c, `{"jsonrpc":"2.0","id":%s,"error":{"code":%s,"message":"not answered here"}}`+"\n", req.ID, strings.TrimPrefix(res, "error:"))
		} else if ok {
			fmt.Fprintf(c, `{"jsonrpc":"2.0","id":%s,"result":%s}`+"\n", req.ID, res)
		} else {
			fmt.Fprintf(c, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"no method"}}`+"\n", req.ID)
		}
	}
}

// calls is the requests of method the engine got
func (f *fakeEngine) calls(method string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, g := range f.got {
		if strings.HasPrefix(g, method+" ") {
			out = append(out, strings.TrimPrefix(g, method+" "))
		}
	}
	return out
}

func (f *fakeEngine) set(method, res string) { f.mu.Lock(); f.answer[method] = res; f.mu.Unlock() }
func (f *fakeEngine) version(store, v string) {
	f.mu.Lock()
	if f.versions[store] != v {
		f.moved++
		if f.movedCh != nil {
			close(f.movedCh)
			f.movedCh = nil
		}
	}
	f.versions[store] = v
	f.mu.Unlock()
}

// watchAnswer is dsmd's dsm.index.watch as the fake has it: {moved: n} at once without after,
// else once n > after or after wait seconds; "nowatch" set: no such method
func (f *fakeEngine) watchAnswer(c net.Conn, id, params json.RawMessage) {
	var p struct {
		After *uint64  `json:"after"`
		Wait  *float64 `json:"wait"`
	}
	_ = json.Unmarshal(params, &p)
	f.mu.Lock()
	f.got = append(f.got, "watch "+string(params))
	_, no := f.answer["nowatch"]
	f.mu.Unlock()
	if no {
		fmt.Fprintf(c, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"no method"}}`+"\n", id)
		return
	}
	d := 60 * time.Second
	if p.Wait != nil {
		d = time.Duration(*p.Wait * float64(time.Second))
	}
	deadline := time.After(d)
	for {
		f.mu.Lock()
		n := f.moved
		if p.After == nil || n > *p.After {
			f.mu.Unlock()
			fmt.Fprintf(c, `{"jsonrpc":"2.0","id":%s,"result":{"moved":%d}}`+"\n", id, n)
			return
		}
		if f.movedCh == nil {
			f.movedCh = make(chan struct{})
		}
		ch := f.movedCh
		f.mu.Unlock()
		select {
		case <-ch:
		case <-deadline:
			fmt.Fprintf(c, `{"jsonrpc":"2.0","id":%s,"result":{"moved":%d}}`+"\n", id, n)
			return
		}
	}
}

// storeTable is a table of the tool s: records (served by the engine, cacheable), count
// (cacheable, the tool's), fail (served), write (a write, served)
func storeTable(dir, socket, toolVersion string) string {
	p := func(name, kind, opt string, repeat bool) string {
		return fmt.Sprintf(`{"name":%q,"required":false,"schema":{"x-anfs-repeat":%v},"x-anfs-param":%q,"x-anfs-option":%q}`, name, repeat, kind, opt)
	}
	streaming := `{"name":"streaming","required":false,"schema":{"type":"boolean"}}`
	store, space, up, where := p("store", "value", "--store", true), p("space", "value", "--space", false), p("up", "flag", "--up", false), p("where", "value", "--where", true)
	m := func(name, cmd, grant, extra string, params ...string) string {
		params = append(params, streaming)
		return fmt.Sprintf(`{"name":%q,"x-anfs-command":%q,"x-anfs-tool":"s","x-anfs-grant":%q%s,"params":[%s]}`, name, cmd, grant, extra, strings.Join(params, ","))
	}
	served, cached := `,"x-anfs-served-by":"engine"`, `,"x-anfs-cache":"store"`
	methods := []string{
		m("s.records", "records", "read", served+cached, store, space, up, where),
		m("s.count", "count", "read", cached, store, space, up),
		m("s.plain", "records", "read", served, store),
		m("s.fail", "fail", "read", served, store),
		m("s.write", "write", "write", served, store),
	}
	return fmt.Sprintf(`{"discover":{"openrpc":"1.3.2","info":{"version":"0.52.0","x-anfs-timeout":60},"methods":[%s],"x-anfs-tools":{"s":{"version":%q}}},"bins":{"s":%q,"anfs":%q},"servers":{"engine":{"socket":%q}},"watch":[]}`,
		strings.Join(methods, ","), toolVersion, filepath.Join(dir, "s"), filepath.Join(dir, "anfs"), socket)
}

type storeFixture struct {
	*fixture
	eng *fakeEngine
}

func newStoreFixture(t *testing.T) *storeFixture {
	t.Helper()
	dir := t.TempDir()
	sock := filepath.Join(shortTemp(t), "e", "engine.sock")
	for name, body := range map[string]string{"anfs": fakeAnfs, "s": fakeStoreTool} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	os.WriteFile(filepath.Join(dir, "table.json"), []byte(storeTable(dir, sock, "1.0.0")), 0o644)
	os.WriteFile(filepath.Join(dir, "records.json"), []byte(`[{"id":"from-the-tool"}]`+"\n"), 0o644)
	os.WriteFile(filepath.Join(dir, "count.json"), []byte(`{"count":1}`+"\n"), 0o644)
	env := []string{"DIR=" + dir, "PATH=/usr/bin:/bin", "HOME=" + dir}
	srv := &Server{Anfs: filepath.Join(dir, "anfs"), Env: env, Timeout: 5 * time.Second, Tmp: dir, Logf: t.Logf,
		CheckEvery: time.Hour, ForwardTimeout: 300 * time.Millisecond}
	if err := srv.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	return &storeFixture{fixture: &fixture{dir: dir, srv: srv}, eng: newFakeEngine(t, sock)}
}

func resultOf(t *testing.T, line string) string {
	t.Helper()
	var r struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(line), &r); err != nil {
		t.Fatalf("%q: %v", line, err)
	}
	if r.Error != nil {
		return fmt.Sprintf("error %d: %s", r.Error.Code, r.Error.Message)
	}
	return string(r.Result)
}

func TestTableNamesServersAndCaches(t *testing.T) {
	f := newStoreFixture(t)
	tb := f.srv.table
	if m := tb.Methods["s.records"]; m.ServedBy != "engine" || m.Cache != "store" || m.ToolVersion != "1.0.0" {
		t.Fatalf("s.records: %+v", m)
	}
	if tb.Servers["engine"].Socket != f.eng.path {
		t.Fatalf("servers: %+v", tb.Servers)
	}
	if vs := tb.versionSources(); len(vs) != 1 || vs[0].Method != "s.index.list" || vs[0].Socket != f.eng.path {
		t.Fatalf("version sources: %+v", vs)
	}
	// a server the table gives no socket for serves nothing: the tool's
	t2, err := ParseTable([]byte(storeTable(f.dir, "relative.sock", "1")))
	if err != nil {
		t.Fatal(err)
	}
	if t2.Methods["s.records"].ServedBy != "" {
		t.Fatal("a relative socket taken")
	}
}

func TestForwardedReadIsTheServers(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.set("s.plain", `[{"id":"from-the-engine"}]`)
	out := f.serve(t, "read", req(1, "s.plain", `{"store":"a"}`), req(2, "s.plain", `{"store":"a","streaming":false}`))
	for _, l := range out {
		if got := resultOf(t, l); got != `[{"id":"from-the-engine"}]` {
			t.Fatalf("answer %s", got)
		}
	}
	if a := f.argv(); len(a) != 0 {
		t.Fatalf("the tool ran: %v", a)
	}
	// the params as the client sent them, streaming taken out
	if got := f.eng.calls("s.plain"); len(got) != 2 || got[0] != `{"store":"a"}` || got[1] != `{"store":"a"}` {
		t.Fatalf("forwarded params: %v", got)
	}
	if st := f.srv.Stats(); st.Forwarded != 2 || st.ForwardRefused != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestRefusedForwardRunsTheTool(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.set("s.plain", "error:69")
	if got := resultOf(t, f.serve(t, "read", req(1, "s.plain", `{"store":"a"}`))[0]); got != `[{"id":"from-the-tool"}]` {
		t.Fatalf("69: %s", got)
	}
	f.eng.set("s.plain", "error:-32603")
	if got := resultOf(t, f.serve(t, "read", req(2, "s.plain", `{"store":"a"}`))[0]); got != `[{"id":"from-the-tool"}]` {
		t.Fatalf("an error: %s", got)
	}
	// too slow: the tool, after the forward's timeout
	f.eng.set("s.plain", `[{"id":"too-late"}]`)
	f.eng.mu.Lock()
	f.eng.delay = time.Second
	f.eng.mu.Unlock()
	t0 := time.Now()
	if got := resultOf(t, f.serve(t, "read", req(3, "s.plain", `{"store":"a"}`))[0]); got != `[{"id":"from-the-tool"}]` {
		t.Fatalf("too slow: %s", got)
	}
	if d := time.Since(t0); d > 900*time.Millisecond {
		t.Fatalf("waited %s for a slow server", d)
	}
	f.eng.mu.Lock()
	f.eng.delay = 0
	f.eng.mu.Unlock()
	// no server: the tool, at once
	f.eng.stop()
	if got := resultOf(t, f.serve(t, "read", req(4, "s.plain", `{"store":"a"}`))[0]); got != `[{"id":"from-the-tool"}]` {
		t.Fatalf("no server: %s", got)
	}
	if n := len(f.argv()); n != 4 {
		t.Fatalf("the tool ran %d times", n)
	}
	if st := f.srv.Stats(); st.ForwardRefused != 4 || st.Forwarded != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestForwardErrorsAreTheTools(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.set("s.fail", "error:69")
	got := resultOf(t, f.serve(t, "read", req(1, "s.fail", `{"store":"a"}`))[0])
	if got != "error 3: the tool's own error" {
		t.Fatalf("the error: %s", got)
	}
}

func TestForwardUnderItsGrant(t *testing.T) {
	f := newStoreFixture(t)
	f.eng.set("s.write", `{"from":"the-engine"}`)
	// a write under the read grant: the CLI's (it refuses), never forwarded
	out := f.serve(t, "read", req(1, "s.write", `{"store":"a"}`))
	if got := resultOf(t, out[len(out)-1]); got != `{"fallback":"read"}` {
		t.Fatalf("read grant: %s", got)
	}
	// under the write grant: the tool's run (a write is never a server's)
	if got := resultOf(t, f.serve(t, "write", req(2, "s.write", `{"store":"a"}`))[0]); !strings.Contains(got, `"status":"done"`) {
		t.Fatalf("write grant: %s", got)
	}
	// a param the table does not map: the CLI's
	out = f.serve(t, "read", req(3, "s.plain", `{"store":"a","nope":1}`))
	if got := resultOf(t, out[len(out)-1]); got != `{"fallback":"read"}` {
		t.Fatalf("an unknown param: %s", got)
	}
	// streaming: the tool's stream, never forwarded
	f.eng.set("s.plain", `[{"id":"from-the-engine"}]`)
	out = f.serve(t, "read", req(4, "s.plain", `{"store":"a","streaming":true}`))
	if got := resultOf(t, out[len(out)-1]); got != `{"exit":0}` {
		t.Fatalf("streaming: %s", got)
	}
	if got := f.eng.calls("s.write"); len(got) != 0 {
		t.Fatalf("a write forwarded: %v", got)
	}
	if got := f.eng.calls("s.plain"); len(got) != 0 {
		t.Fatalf("forwarded: %v", got)
	}
}
