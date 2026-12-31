package rpc

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// A fake anfs (its __rpctable prints table.json; its rpc answers {"fallback": <grant>} and logs
// the line) and a fake tool, t, whose commands are what the tests need. Never a real tool.
const fakeAnfs = `#!/bin/sh
case "$1" in
  __rpctable) [ -f "$DIR/table.fail" ] && { echo "no table" >&2; exit 3; }; cat "$DIR/table.json" ;;
  rpc) IFS= read -r line; printf '%s\n' "$line" >> "$DIR/fallback.log"
       printf '{"jsonrpc":"2.0","method":"call.output","params":{"id":0,"out":"relayed"}}\n'
       printf '{"jsonrpc":"2.0","id":0,"result":{"fallback":"%s"}}\n' "$3" ;;
esac
`

const fakeTool = `#!/bin/sh
json=""; [ "$1" = --json ] && { json=1; shift; }
printf '%s\n' "$*" >> "$DIR/argv.log"
cmd="$1"; shift
case "$cmd" in
  list) [ -n "$json" ] && cat "$DIR/list.json" || echo "a b" ;;
  pretty) printf '{\n  "a": [1,\n 2],\n  "b": "\\u00e9 x"\n}\n' ;;
  lines) printf '{"item":"a"}\n\n{"item":"b"}\n' ;;
  quiet) : ;;
  text) printf 'one\ttab\nline "two"\n' ;;
  fail) echo first >&2; echo "the last line" >&2; echo >&2; exit 3 ;;
  ask) echo "needs a terminal to confirm" >&2; exit 77 ;;
  refuse) echo "checking x" >&2; echo '{"error":"no tenant '"'"'x'"'"'","field":"what","code":"unknown"}' >&2; exit 75 ;;
  missing) echo "t: no package 'x'" >&2; echo "next: t list" >&2; exit 1 ;;
  hang) sh -c 'echo $$ > "$DIR/hang.pid"; exec sleep 30' ; echo never ;;
  slow) sleep "${1:-2}"; echo '["slow"]' ;;
  env) printf '{"rpc":"%s","log":"%s","scope":"%s","listen":"%s"}\n' "$ANFS_RPC" "$ANFS_LOG" "$ANFS_SCOPE_RUN" "$LISTEN_FDS" ;;
  stream) echo "out one"; echo "err one" >&2; echo '{"item":"x","status":"ok"}'; [ "$1" = fail ] && exit 4; echo done ;;
  install) echo '{"item":"pkg","status":"installed"}' ;;
  login) tok=""; label=""
         for a in "$@"; do case "$a" in --token=*) tok=${a#--token=} ;; --label=*) label=${a#--label=} ;; esac; done
         echo "checking $label" >&2; echo "bad token $tok" >&2; echo "next: t login --token $tok" >&2; exit 3 ;;
  args) printf '['; sep=""; for a in "$@"; do printf '%s"%s"' "$sep" "$a"; sep=,; done; printf ']\n' ;;
esac
`

// a param cli_cmd --sensitive declares (methods.sh: x-anfs-sensitive)
const sensitiveToken = `{"name":"token","required":false,"schema":{"x-anfs-repeat":false},"x-anfs-param":"value","x-anfs-option":"--token","x-anfs-sensitive":true}`

// the table: a method per kind of param, a write, a terminal, a write-if
func tableJSON(dir string) string {
	p := func(name, kind, opt string, extra string) string {
		o := ""
		if opt != "" {
			o = fmt.Sprintf(`,"x-anfs-option":%q`, opt)
		}
		return fmt.Sprintf(`{"name":%q,"required":false,"schema":{%s},"x-anfs-param":%q%s}`, name, extra, kind, o)
	}
	streaming := `{"name":"streaming","required":false,"schema":{"type":"boolean"}}`
	yes := p("yes", "yes", "", "")
	m := func(name, cmd, grant string, params ...string) string {
		params = append(params, yes, streaming)
		return fmt.Sprintf(`{"name":%q,"x-anfs-command":%q,"x-anfs-tool":"t","x-anfs-grant":%q,"params":[%s]}`, name, cmd, grant, strings.Join(params, ","))
	}
	methods := []string{
		m("t.list", "list", "read", p("all", "flag", "--all", ""), p("state", "filter", "--state", ""), p("sort", "list", "--sort", "")),
		m("t.pretty", "pretty", "read"), m("t.lines", "lines", "read"), m("t.text", "text", "read"),
		m("t.quiet", "quiet", "write"), m("t.fail", "fail", "read"), m("t.ask", "ask", "read"),
		m("t.refuse", "refuse", "read"), m("t.missing", "missing", "read"),
		// a param of its own named timeout (agm.session.wait's): the command's, never the limit
		m("t.own", "args", "read", p("timeout", "value", "--timeout", `"x-anfs-repeat":false`)),
		m("t.hang", "hang", "read"), m("t.env", "env", "read"), m("t.install", "install", "write"),
		m("t.slow", "slow", "read", `{"name":"secs","required":false,"schema":{"x-anfs-arg":"[secs]"},"x-anfs-param":"arg"}`),
		// may ask for up to 3 s (cli_cmd --timeout 3), and the API's own timeout param
		strings.Replace(m("t.wait", "slow", "read", `{"name":"secs","required":false,"schema":{"x-anfs-arg":"[secs]"},"x-anfs-param":"arg"}`,
			`{"name":"rpc_timeout","required":false,"schema":{"type":"integer","minimum":1}}`), `"params"`, `"x-anfs-timeout":3,"params"`, 1),
		strings.Replace(m("t.hang3", "hang", "read"), `"params"`, `"x-anfs-timeout":3,"params"`, 1),
		m("t.stream", "stream", "write", `{"name":"how","required":false,"schema":{"x-anfs-arg":"[how]"},"x-anfs-param":"arg"}`),
		m("t.sign_in", "sign-in", "terminal"),
		// a secret (cli_cmd --sensitive token): masked wherever a call leaves (report 5fb2155f)
		m("t.login", "login", "write", sensitiveToken, p("label", "value", "--label", `"x-anfs-repeat":false`)),
		m("t.hangs", "hang", "read", sensitiveToken),
		`{"name":"t.logs","x-anfs-command":"logs","x-anfs-tool":"t","x-anfs-grant":"read","x-anfs-write-if":"follow","params":[` +
			p("follow", "flag", "--follow", "") + `]}`,
		m("t.args", "args", "read",
			p("repo", "value", "--repo", `"x-anfs-repeat":false`),
			p("link", "value", "--link", `"x-anfs-repeat":true`),
			p("n", "value", "-n", `"x-anfs-repeat":false`),
			`{"name":"what","required":true,"schema":{"x-anfs-arg":"what"},"x-anfs-param":"arg"}`,
			`{"name":"more","required":false,"schema":{"x-anfs-arg":"[more...]"},"x-anfs-param":"arg"}`),
		// as pcm exec: a passthrough command whose last argument is the command it runs
		m("t.exec", "args", "read", `{"name":"container","required":true,"schema":{"x-anfs-arg":"container"},"x-anfs-param":"arg"}`,
			`{"name":"cmd","required":true,"schema":{"x-anfs-arg":"cmd..."},"x-anfs-param":"arg"}`, p("passthrough", "passthrough", "", "")),
		m("t.pass", "args", "read", `{"name":"what","required":false,"schema":{"x-anfs-arg":"[what]"},"x-anfs-param":"arg"}`,
			p("passthrough", "passthrough", "", "")),
		// no annotations (an older methods.sh): the CLI's
		`{"name":"t.old","x-anfs-command":"list","x-anfs-tool":"t","x-anfs-grant":"read","params":[{"name":"all","schema":{"type":"boolean"}}]}`,
		// never: implode, a tool without an executable
		m("t.implode", "implode", "write"),
		`{"name":"gone.list","x-anfs-command":"list","x-anfs-tool":"gone","x-anfs-grant":"read","params":[]}`,
		`{"name":"rpc.discover","summary":"x","params":[],"x-anfs-grant":"read","x-anfs-tool":"anfs"}`,
	}
	return fmt.Sprintf(`{"discover":{"openrpc":"1.3.2","info":{"version":"0.51.0","x-anfs-timeout":60},"methods":[%s]},"bins":{"t":%q,"anfs":%q},"watch":[%q]}`,
		strings.Join(methods, ","), filepath.Join(dir, "t"), filepath.Join(dir, "anfs"), filepath.Join(dir, "t"))
}

type fixture struct {
	dir string
	srv *Server
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	dir := t.TempDir()
	for name, body := range map[string]string{"anfs": fakeAnfs, "t": fakeTool} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	os.WriteFile(filepath.Join(dir, "table.json"), []byte(tableJSON(dir)), 0o644)
	os.WriteFile(filepath.Join(dir, "list.json"), []byte(`[{"name":"b","n":1.50,"s":"\u00e9\"<x>"},{"name":"a","z":null}]`+"\n"), 0o644)
	os.MkdirAll(filepath.Join(dir, "rpc"), 0o700)
	os.WriteFile(filepath.Join(dir, "rpc", "token.read"), []byte("readtoken\n"), 0o600)
	os.WriteFile(filepath.Join(dir, "rpc", "token.write"), []byte("writetoken\n"), 0o600)
	env := []string{"DIR=" + dir, "PATH=/usr/bin:/bin", "HOME=" + dir, "LISTEN_FDS=2", "ANFS_RPC=0"}
	srv := &Server{Anfs: filepath.Join(dir, "anfs"), TokenDir: filepath.Join(dir, "rpc"), Env: env,
		Timeout: 2 * time.Second, Tmp: dir, Logf: t.Logf, CheckEvery: time.Millisecond}
	if err := srv.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	return &fixture{dir: dir, srv: srv}
}

// serve sends lines on one connection (a pipe) and returns every line answered, in order
func (f *fixture) serve(t *testing.T, grant string, lines ...string) []string {
	t.Helper()
	var out bytes.Buffer
	f.srv.Serve(context.Background(), strings.NewReader(strings.Join(lines, "\n")+"\n"), &out, grant, false)
	s := strings.TrimSuffix(out.String(), "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func req(id int, method, params string) string {
	if params == "" {
		return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q}`, id, method)
	}
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":%s}`, id, method, params)
}

func (f *fixture) fallbacks() []string {
	b, _ := os.ReadFile(filepath.Join(f.dir, "fallback.log"))
	s := strings.TrimSuffix(string(b), "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func (f *fixture) argv() []string {
	b, _ := os.ReadFile(filepath.Join(f.dir, "argv.log"))
	s := strings.TrimSuffix(string(b), "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func TestTable(t *testing.T) {
	f := newFixture(t)
	tb := f.srv.table
	for _, name := range []string{"t.list", "t.args", "t.sign_in", "t.logs", "t.pass"} {
		if tb.Methods[name] == nil {
			t.Errorf("%s is not in the table", name)
		}
	}
	for _, name := range []string{"t.old", "t.implode", "gone.list", "rpc.discover"} {
		if tb.Methods[name] != nil {
			t.Errorf("%s is in the table: the CLI's", name)
		}
	}
	if m := tb.Methods["t.sign_in"]; m.Command[0] != "sign-in" {
		t.Errorf("the command's words as declared: %v", m.Command)
	}
	if tb.Version != "0.51.0" {
		t.Errorf("version %q", tb.Version)
	}
	if _, err := ParseTable([]byte(`{"discover":{"methods":[]}}`)); err == nil {
		t.Error("an empty table parsed")
	}
	// the default limit is the table's, said once (the CLI's ANFS_RPC_TIMEOUT); a method's most its own
	if tb.Timeout != 60*time.Second || tb.Methods["t.wait"].Timeout != 3*time.Second || tb.Methods["t.list"].Timeout != 0 {
		t.Errorf("limits: table %v, t.wait %v, t.list %v", tb.Timeout, tb.Methods["t.wait"].Timeout, tb.Methods["t.list"].Timeout)
	}
	if _, ok := tb.Methods["t.own"].byName["timeout"]; !ok {
		t.Error("t.own's own timeout param is not its")
	}
	if argv, _, ok := tb.Methods["t.own"].Argv([]field{{Key: "timeout", Raw: []byte(`"7"`)}}); !ok || strings.Join(argv, "|") != "args|--timeout=7" {
		t.Errorf("t.own's timeout: %q %v", argv, ok)
	}
	if _, ok := tb.Methods["t.wait"].byName["rpc_timeout"]; ok {
		t.Error("timeout is the API's param, not the command's")
	}
	if _, err := ParseTable([]byte(`{"discover":{"info":{"version":"1"},"methods":[{"name":"rpc.discover","params":[],"x-anfs-grant":"read","x-anfs-tool":"anfs"}]}}`)); err == nil {
		t.Error("a table with no default time limit parsed")
	}
}

// A call's limit: the default unless it asks, never more than its method's most (a method that
// declares none: the default); the error names it, as anfs rpc's does
func TestCallTimeLimit(t *testing.T) {
	f := newFixture(t)
	f.srv.Timeout = time.Second
	timedOut := func(id, secs int, cmd string) string {
		return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"error":{"code":124,"message":"timed out after %ds","data":{"exit":124,"command":%s}}}`, id, secs, cmd)
	}
	got := f.serve(t, "read", req(1, "t.hang3", ""))
	if want := timedOut(1, 1, `["t","hang"]`); len(got) != 1 || got[0] != want {
		t.Errorf("not asked: %q", got)
	}
	got = f.serve(t, "read", req(2, "t.hang3", `{"rpc_timeout":30}`))
	if want := timedOut(2, 3, `["t","hang"]`); len(got) != 1 || got[0] != want {
		t.Errorf("asked past its most: %q", got)
	}
	got = f.serve(t, "read", req(3, "t.hang", `{"rpc_timeout":30}`))
	if want := timedOut(3, 1, `["t","hang"]`); len(got) != 1 || got[0] != want {
		t.Errorf("none declared: %q", got)
	}
	// asked for more than the default, within its most: the result
	got = f.serve(t, "read", req(4, "t.wait", `{"secs":"2","rpc_timeout":3}`))
	if want := `{"jsonrpc":"2.0","id":4,"result":["slow"]}`; len(got) != 1 || got[0] != want {
		t.Errorf("within its most: %q", got)
	}
	// not seconds: the CLI's to refuse (here, the fake's fallback)
	for _, v := range []string{`0`, `"5"`, `1.5`, `true`, `-3`, `0012`} {
		got = f.serve(t, "read", req(5, "t.wait", `{"rpc_timeout":`+v+`}`))
		if len(got) == 0 || !strings.Contains(got[len(got)-1], `"fallback"`) {
			t.Errorf("timeout %s: %q", v, got)
		}
	}
	// without a test's default, the table's
	srv := &Server{}
	if d := srv.limit(f.srv.table, f.srv.table.Methods["t.list"], 0); d != 60*time.Second {
		t.Errorf("the table's default: %v", d)
	}
	if d := srv.limit(f.srv.table, f.srv.table.Methods["t.wait"], 0); d != 3*time.Second {
		t.Errorf("a most below the default: %v", d)
	}
}

func TestArgv(t *testing.T) {
	f := newFixture(t)
	args := f.srv.table.Methods["t.args"]
	pass := f.srv.table.Methods["t.pass"]
	exec := f.srv.table.Methods["t.exec"]
	list := f.srv.table.Methods["t.list"]
	cases := []struct {
		m      *Method
		params string
		want   string // the argv, words joined by |; "" for not mapped (the CLI's)
	}{
		{args, `{"what":"x"}`, "args|x"},
		{args, `{"what":"x","repo":"anfs/docs","n":3,"yes":true}`, "args|--repo=anfs/docs|-n|3|-y|x"},
		{args, `{"n":-12,"what":"x"}`, "args|-n|-12|x"},
		{args, `{"n":1.50,"what":"x"}`, ""},              // yq writes 1.5: the CLI's
		{args, `{"n":12345678901234567,"what":"x"}`, ""}, // past what yq keeps as written
		{args, `{"n":-0,"what":"x"}`, ""},
		{args, `{"link":["a","b"],"what":"x","more":["m1","m2"]}`, "args|--link=a|--link=b|x|m1|m2"},
		{args, `{"what":"-x"}`, "args|--|-x"},
		{args, `{"what":"x","yes":false,"repo":null}`, "args|x"},
		{args, `{"what":"$(rm -rf /); x"}`, "args|$(rm -rf /); x"},
		{list, `{"state":["ready","draft"],"sort":["-a","b"],"all":true}`, "list|--state=ready|--state=draft|--sort=-a,b|--all"},
		{list, `{"sort":[]}`, "list|--sort="},
		{pass, `{"passthrough":["-a","b"],"what":"-w"}`, "args|-w|-a|b"},
		// a passthrough command's: a -- before the argument that has a value starting with -, so
		// the command it runs keeps its options (pcm exec s -- wget -qO- url)
		{exec, `{"container":"s","cmd":["wget","-qO-","http://x"]}`, "args|s|--|wget|-qO-|http://x"},
		{exec, `{"container":"s","cmd":["-v"]}`, "args|s|--|-v"},
		{exec, `{"container":"s","cmd":["echo","hi"]}`, "args|s|echo|hi"},
		// not as __argv maps them: the CLI answers (and says why)
		{args, `{}`, ""},                          // a missing argument
		{args, `{"more":"m"}`, ""},                // missing what
		{args, `{"what":"x","nope":1}`, ""},       // an unknown param
		{args, `{"what":["x","y"]}`, ""},          // an array for one argument
		{args, `{"what":"x","repo":["a"]}`, ""},   // an array for a one-value option
		{args, `{"what":"x","yes":"true"}`, ""},   // a flag that is no boolean
		{args, `{"what":true}`, ""},               // a boolean argument
		{args, `{"what":{"a":1}}`, ""},            // an object
		{args, `{"what":"x","more":[]}`, ""},      // an argument needs a value
		{args, `{"what":"x","link":[1,[2]]}`, ""}, // an array of arrays
		{args, `{"what":"a\u0000b"}`, ""},         // a NUL
		{args, `{"what":"x","n":1e3}`, ""},        // an exponent: yq's to say
		{pass, `{"passthrough":"a"}`, ""},         // passthrough is an array
	}
	for _, c := range cases {
		ps, ok := object([]byte(c.params))
		if !ok {
			t.Fatalf("params %s", c.params)
		}
		argv, _, ok := c.m.Argv(ps)
		got := ""
		if ok {
			got = strings.Join(argv, "|")
		}
		if got != c.want {
			t.Errorf("%s %s: %q, want %q", c.m.Name, c.params, got, c.want)
		}
	}
	// a read's --grant-write-if param given at all is a write
	logs := f.srv.table.Methods["t.logs"]
	for params, want := range map[string]string{`{}`: "read", `{"follow":true}`: "write", `{"follow":false}`: "write"} {
		ps, _ := object([]byte(params))
		if _, g, _ := logs.Argv(ps); g != want {
			t.Errorf("logs %s: %s, want %s", params, g, want)
		}
	}
}

func TestReadsPassTheJSONThrough(t *testing.T) {
	f := newFixture(t)
	got := f.serve(t, "read", req(1, "t.list", `{"all":true}`), req(2, "t.pretty", ""), req(3, "t.lines", ""), req(4, "t.text", ""))
	want := map[string]string{
		// the tool's JSON as it printed it: key order, 1.50, the \u00e9 escape, unchanged
		`"id":1`: `{"jsonrpc":"2.0","id":1,"result":[{"name":"b","n":1.50,"s":"\u00e9\"<x>"},{"name":"a","z":null}]}`,
		// on one line: compacted, nothing else changed
		`"id":2`: `{"jsonrpc":"2.0","id":2,"result":{"a":[1,2],"b":"\u00e9 x"}}`,
		// JSON Lines: an array of them
		`"id":3`: `{"jsonrpc":"2.0","id":3,"result":[{"item":"a"},{"item":"b"}]}`,
		// text: a string, anfs rpc's escapes, the last newline off
		`"id":4`: `{"jsonrpc":"2.0","id":4,"result":"one\ttab\nline \"two\""}`,
	}
	if len(got) != 4 {
		t.Fatalf("%d lines: %q", len(got), got)
	}
	for _, line := range got {
		for k, w := range want {
			if strings.Contains(line, k+",") && line != w {
				t.Errorf("got  %s\nwant %s", line, w)
			}
		}
	}
	if a := f.argv(); len(a) != 4 || !strings.Contains(strings.Join(a, "\n"), "list --all") {
		t.Errorf("argv %q", a)
	}
	if fb := f.fallbacks(); len(fb) != 0 {
		t.Errorf("fell back: %q", fb)
	}
	if st := f.srv.Stats(); st.Fast != 4 || st.Fallback != 0 {
		t.Errorf("stats %+v", st)
	}
}

func TestActions(t *testing.T) {
	f := newFixture(t)
	got := f.serve(t, "write", req(1, "t.quiet", ""), req(2, "t.install", `{"yes":true}`))
	joined := strings.Join(got, "\n")
	for _, w := range []string{`{"jsonrpc":"2.0","id":1,"result":[]}`, `{"jsonrpc":"2.0","id":2,"result":[{"item":"pkg","status":"installed"}]}`} {
		if !strings.Contains(joined, w) {
			t.Errorf("no %s in\n%s", w, joined)
		}
	}
	if a := strings.Join(f.argv(), "\n"); !strings.Contains(a, "install -y") {
		t.Errorf("argv %q", a)
	}
}

func TestRunEnvironment(t *testing.T) {
	f := newFixture(t)
	got := f.serve(t, "read", req(1, "t.env", ""))
	want := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"result":{"rpc":"1","log":"off","scope":"%d","listen":""}}`, os.Getpid())
	if len(got) != 1 || got[0] != want {
		t.Errorf("got %q\nwant %s", got, want)
	}
}

func TestErrors(t *testing.T) {
	f := newFixture(t)
	got := strings.Join(f.serve(t, "read", req(1, "t.fail", ""), req(2, "t.ask", ""), req(3, "t.refuse", ""), req(4, "t.missing", "")), "\n")
	for _, w := range []string{
		// the message the last line, data.stderr all of it (the cause above a next:)
		`{"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"the last line","data":{"exit":3,"command":["t","fail"],"stderr":"first\nthe last line\n"}}}`,
		`{"jsonrpc":"2.0","id":2,"error":{"code":77,"message":"needs a terminal to confirm","data":{"exit":77,"needs":"terminal","command":["t","ask"],"stderr":"needs a terminal to confirm"}}}`,
		// a refusal is the tool's own field error; a next: hint its own member (rws 480487d4, a7274f21)
		`{"jsonrpc":"2.0","id":3,"error":{"code":75,"message":"no tenant 'x'","data":{"exit":75,"command":["t","refuse"],"stderr":"checking x\n{\"error\":\"no tenant 'x'\",\"field\":\"what\",\"code\":\"unknown\"}","field":"what","code":"unknown"}}}`,
		`{"jsonrpc":"2.0","id":4,"error":{"code":1,"message":"t: no package 'x'","data":{"exit":1,"command":["t","missing"],"stderr":"t: no package 'x'\nnext: t list","next":"t list"}}}`,
	} {
		if !strings.Contains(got, w) {
			t.Errorf("no %s in\n%s", w, got)
		}
	}
}

func TestTimeoutKillsTheGroup(t *testing.T) {
	f := newFixture(t)
	f.srv.Timeout = time.Second
	start := time.Now()
	got := f.serve(t, "read", req(1, "t.hang", ""))
	if time.Since(start) > 5*time.Second {
		t.Errorf("took %v", time.Since(start))
	}
	want := `{"jsonrpc":"2.0","id":1,"error":{"code":124,"message":"timed out after 1s","data":{"exit":124,"command":["t","hang"]}}}`
	if len(got) != 1 || got[0] != want {
		t.Errorf("got %q", got)
	}
	b, _ := os.ReadFile(filepath.Join(f.dir, "hang.pid"))
	var pid int
	fmt.Sscan(string(b), &pid)
	if pid == 0 {
		t.Fatal("no grandchild pid")
	}
	deadline := time.Now().Add(3 * time.Second)
	for alive(pid) {
		if time.Now().After(deadline) {
			t.Fatalf("the grandchild %d outlived the timeout", pid)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func alive(pid int) bool {
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return p.Signal(syscallZero) == nil
}

// The CLI answers what the table does not: the built-ins (rpc.discover with params: with none
// it is the table's document, discover_test.go), a method it lacks, params that do not map, a
// refusal, a malformed request; the line as it came, under the connection's grant, every line it
// answers relayed
func TestFallback(t *testing.T) {
	f := newFixture(t)
	lines := []string{
		req(1, "rpc.discover", `{"method":"t.*"}`),
		req(2, "anfs.version.show", ""),
		req(3, "t.old", ""),
		req(4, "nope.list", ""),
		req(5, "t.args", `{}`),
		req(6, "t.install", ""), // a write under the read grant
		req(7, "t.sign_in", ""), // terminal
		req(8, "t.logs", `{"follow":true}`),
		req(9, "t.list", `{"streaming":"yes"}`),
		`not json`,
		`[` + req(10, "t.list", "") + `]`,
		`{"jsonrpc":"1.0","id":11,"method":"t.list"}`,
		`{"jsonrpc":"2.0","id":true,"method":"t.list"}`,
		`{"jsonrpc":"2.0","id":12,"method":"t.list","params":[1]}`,
		`{"jsonrpc":"2.0","id":13,"method":7}`,
		`{"jsonrpc":"2.0","id":14,"id":15,"method":"t.list"}`,
	}
	got := f.serve(t, "read", lines...)
	fb := f.fallbacks()
	if len(fb) != len(lines) {
		t.Fatalf("%d of %d to the CLI:\n%s", len(fb), len(lines), strings.Join(fb, "\n"))
	}
	sent := map[string]bool{}
	for _, l := range fb {
		sent[l] = true
	}
	for _, l := range lines {
		if !sent[l] {
			t.Errorf("not handed on as it came: %s", l)
		}
	}
	// (the calls run at once: their lines interleave)
	results := 0
	for _, l := range got {
		if strings.Contains(l, `"result":{"fallback":"read"}`) {
			results++
		}
	}
	if len(got) != 2*len(lines) || results != len(lines) {
		t.Errorf("relayed %d lines, %d results: %q", len(got), results, got)
	}
	if a := f.argv(); len(a) != 0 {
		t.Errorf("ran %q", a)
	}
	// under the write grant a write is the server's, terminal still the CLI's
	os.Remove(filepath.Join(f.dir, "fallback.log"))
	f.serve(t, "write", req(1, "t.install", ""), req(2, "t.sign_in", ""))
	if fb := f.fallbacks(); len(fb) != 1 || !strings.Contains(fb[0], "t.sign_in") {
		t.Errorf("fell back %q", fb)
	}
}

func TestNotificationsAreDropped(t *testing.T) {
	f := newFixture(t)
	got := f.serve(t, "read", `{"jsonrpc":"2.0","method":"t.list"}`, `{"jsonrpc":"2.0","method":"t.install"}`)
	if len(got) != 0 || len(f.argv()) != 0 || len(f.fallbacks()) != 0 {
		t.Errorf("answered %q, ran %q, fell back %q", got, f.argv(), f.fallbacks())
	}
}

func TestStreaming(t *testing.T) {
	f := newFixture(t)
	got := f.serve(t, "write", req(1, "t.stream", `{"streaming":true}`), req(2, "t.stream", `{"streaming":true,"how":"fail"}`))
	var one, two []string
	for _, l := range got {
		if strings.Contains(l, `"id":1`) {
			one = append(one, l)
		} else {
			two = append(two, l)
		}
	}
	// each line with its stream, each stream in order (between the two, as they came)
	var out, errs []string
	for _, l := range one {
		if strings.Contains(l, `"stream":"stderr"`) {
			errs = append(errs, l)
		} else {
			out = append(out, l)
		}
	}
	want := []string{
		`{"jsonrpc":"2.0","method":"call.output","params":{"id":1,"stream":"stdout","out":"out one"}}`,
		`{"jsonrpc":"2.0","method":"call.output","params":{"id":1,"stream":"stdout","data":{"item":"x","status":"ok"}}}`,
		`{"jsonrpc":"2.0","method":"call.output","params":{"id":1,"stream":"stdout","out":"done"}}`,
		`{"jsonrpc":"2.0","id":1,"result":{"exit":0}}`,
	}
	if strings.Join(out, "\n") != strings.Join(want, "\n") {
		t.Errorf("got\n%s\nwant\n%s", strings.Join(out, "\n"), strings.Join(want, "\n"))
	}
	if w := `{"jsonrpc":"2.0","method":"call.output","params":{"id":1,"stream":"stderr","out":"err one"}}`; len(errs) != 1 || errs[0] != w {
		t.Errorf("stderr %q", errs)
	}
	if n := len(two); n == 0 || two[n-1] != `{"jsonrpc":"2.0","id":2,"error":{"code":4,"message":"err one","data":{"exit":4,"command":["t","stream","fail"],"stderr":"err one"}}}` {
		t.Errorf("failed stream %q", two)
	}
	if a := f.argv(); len(a) != 2 || !strings.HasPrefix(a[0], "stream") {
		t.Errorf("argv %q (an action's streaming call has --json)", a)
	}
}

// Several requests in flight on one connection: a slow tool holds nothing else up, and each
// response comes as it is ready
func TestConcurrentOnOneConnection(t *testing.T) {
	f := newFixture(t)
	pr, pw := io.Pipe()
	var out safeBuf
	done := make(chan struct{})
	go func() { f.srv.Serve(context.Background(), pr, &out, "read", false); close(done) }()
	start := time.Now()
	fmt.Fprintln(pw, req(1, "t.slow", `{"secs":"2"}`))
	fmt.Fprintln(pw, req(2, "t.slow", `{"secs":"2"}`))
	fmt.Fprintln(pw, req(3, "t.list", ""))
	deadline := time.Now().Add(1500 * time.Millisecond)
	for !strings.Contains(out.String(), `"id":3`) {
		if time.Now().After(deadline) {
			t.Fatalf("the quick read waited for the slow ones: %q", out.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if strings.Contains(out.String(), `"id":1`) {
		t.Error("a slow one answered first")
	}
	pw.Close()
	<-done
	if el := time.Since(start); el > 3500*time.Millisecond {
		t.Errorf("two 2 s reads took %v: not at once", el)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Errorf("lines %q", lines)
	}
	for _, l := range lines {
		var v map[string]any
		if json.Unmarshal([]byte(l), &v) != nil {
			t.Errorf("a line that is not one response: %q", l)
		}
	}
}

func TestMaxRunsAtOnce(t *testing.T) {
	f := newFixture(t)
	f.srv.Max = 1
	f.srv.slots = make(chan struct{}, 1)
	start := time.Now()
	f.serve(t, "read", req(1, "t.slow", `{"secs":"1"}`), req(2, "t.slow", `{"secs":"1"}`))
	if el := time.Since(start); el < 1900*time.Millisecond {
		t.Errorf("two 1 s reads with one slot took %v", el)
	}
}

type safeBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *safeBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// TCP: the first line is the token, the token is the grant; a wrong one is unauthorized and
// the connection closes
func TestTokenOverTCP(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l, err := Listen(ctx, Place{Network: "tcp", Addr: "127.0.0.1:0"}, t.Logf, nil)
	if err != nil {
		t.Fatal(err)
	}
	go f.srv.Accept(ctx, l)
	talk := func(lines ...string) []string {
		c, err := net.Dial("tcp", l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		for _, s := range lines {
			fmt.Fprintln(c, s)
		}
		c.(*net.TCPConn).CloseWrite()
		var out []string
		sc := bufio.NewScanner(c)
		sc.Buffer(nil, 1<<20)
		for sc.Scan() {
			out = append(out, sc.Text())
		}
		return out
	}
	unauth := `{"jsonrpc":"2.0","id":null,"error":{"code":-32001,"message":"unauthorized: the first line is {\"token\":\"...\"}"}}`
	for _, first := range []string{req(1, "t.list", ""), `{"token":"wrong"}`, `{"token":"readtoken","x":1}`, `{"token":1}`} {
		if got := talk(first, req(2, "t.list", "")); len(got) != 1 || got[0] != unauth {
			t.Errorf("%s: %q", first, got)
		}
	}
	if got := talk(`{"token":"readtoken"}`, req(1, "t.list", ""), req(2, "t.install", "")); len(got) != 3 ||
		!strings.Contains(strings.Join(got, "\n"), `{"fallback":"read"}`) {
		t.Errorf("read token: %q", got)
	}
	if got := talk(`{"token":"writetoken"}`, req(2, "t.install", "")); len(got) != 1 || !strings.Contains(got[0], `"status":"installed"`) {
		t.Errorf("write token: %q", got)
	}
	// the token files are read at each connection: a new token opens at once
	os.WriteFile(filepath.Join(f.dir, "rpc", "token.read"), []byte("newtoken\n"), 0o600)
	if got := talk(`{"token":"newtoken"}`, req(1, "t.list", "")); len(got) != 1 || !strings.Contains(got[0], `"result":[`) {
		t.Errorf("new token: %q", got)
	}
}

// Over a unix socket the grant is the socket's, and a first token line is read and ignored
func TestUnixSocket(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	path := filepath.Join(shortTemp(t), "a", "rpc.sock")
	l, err := Listen(ctx, Place{Network: "unix", Addr: path, Grant: "read"}, t.Logf, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Errorf("mode %v", fi.Mode().Perm())
	}
	go f.srv.Accept(ctx, l)
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintln(c, `{"token":"whatever"}`)
	fmt.Fprintln(c, req(1, "t.list", ""))
	fmt.Fprintln(c, req(2, "t.list", ""))
	sc := bufio.NewScanner(c)
	for i := 0; i < 2; i++ {
		if !sc.Scan() || !strings.Contains(sc.Text(), `"result":[`) {
			t.Fatalf("response %d: %q", i+1, sc.Text())
		}
	}
	c.Close()
	// a socket something answers on is never taken
	ctx2, cancel2 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel2()
	if _, err := Listen(ctx2, Place{Network: "unix", Addr: path, Grant: "read"}, t.Logf, func(int) time.Duration { return 50 * time.Millisecond }); err == nil {
		t.Error("took a socket that answers")
	}
}

func shortTemp(t *testing.T) string {
	d, err := os.MkdirTemp("/tmp", "rpc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

// A port in use (anfs rpc's own socket service before the cutover) is taken once it is free
func TestListenWaitsForThePort(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := busy.Addr().String()
	var logs safeBuf
	logf := func(format string, a ...any) { fmt.Fprintf(&logs, format+"\n", a...) }
	got := make(chan Listener, 1)
	var tries atomic.Int32
	wait := func(n int) time.Duration { tries.Store(int32(n)); return 20 * time.Millisecond }
	go func() {
		l, _ := listen(context.Background(), Place{Network: "tcp", Addr: addr}, logf, wait, 150*time.Millisecond)
		got <- l
	}()
	// it goes on trying, long past the first waits, saying so at least every 150 ms
	time.Sleep(700 * time.Millisecond)
	if n := tries.Load(); n < 15 {
		t.Errorf("only %d tries in 700 ms", n)
	}
	busy.Close()
	select {
	case l := <-got:
		if l.Listener == nil {
			t.Fatal("no listener")
		}
		l.Close()
	case <-time.After(3 * time.Second):
		t.Fatal("never listened")
	}
	out := logs.String()
	if n := strings.Count(out, "address already in use (trying again every"); n != 1 {
		t.Errorf("the first failure %d times:\n%s", n, out)
	}
	if n := strings.Count(out, ": still "); n < 3 || n > 6 {
		t.Errorf("%d lines while it went on (one every 150 ms of 700):\n%s", n, out)
	}
	if !regexp.MustCompile(`is free now: listening \(after \d+ tries\)`).MatchString(out) {
		t.Errorf("log:\n%s", out)
	}
}

// The real waits: 1, 2, then every 5 s; the failure said again every minute
func TestBackoff(t *testing.T) {
	var got []time.Duration
	for n := 1; n <= 5; n++ {
		got = append(got, Backoff(n))
	}
	want := []time.Duration{time.Second, 2 * time.Second, 5 * time.Second, 5 * time.Second, 5 * time.Second}
	if fmt.Sprint(got) != fmt.Sprint(want) || SayEvery != time.Minute {
		t.Errorf("%v, every %v", got, SayEvery)
	}
}

// Stopping while it waits: it says so and returns
func TestListenStops(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	var logs safeBuf
	logf := func(format string, a ...any) { fmt.Fprintf(&logs, format+"\n", a...) }
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	l, err := Listen(ctx, Place{Network: "tcp", Addr: busy.Addr().String()}, logf, func(int) time.Duration { return 10 * time.Millisecond })
	if err == nil || l.Listener != nil || !strings.Contains(logs.String(), "not listening (stopping)") {
		t.Errorf("%v %v\n%s", l, err, logs.String())
	}
}

// What the old per-connection service leaves on the port, a connection still open (the ui's,
// through gvproxy) or closing, from a listener without SO_REUSEADDR, never keeps anfsd off it:
// only another listener does
func TestListenBesideTheOldConnections(t *testing.T) {
	// Linux refuses the bind while a connection from a listener without SO_REUSEADDR is open;
	// there anfsd waits for the port (tried every 5 s)
	if runtime.GOOS != "darwin" {
		t.Skip("BSD sockets only: Linux keeps the port while the old connection is open")
	}
	lc := net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) error {
		return c.Control(func(fd uintptr) { _ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 0) })
	}}
	old, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := old.Addr().String()
	client, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	served, err := old.Accept()
	if err != nil {
		t.Fatal(err)
	}
	old.Close()
	l, err := listenOnce(Place{Network: "tcp", Addr: addr})
	if err != nil {
		t.Fatalf("an open connection kept the port: %v", err)
	}
	l.Close()
	served.Close() // the old side closes first: TIME_WAIT on the port
	l, err = listenOnce(Place{Network: "tcp", Addr: addr})
	if err != nil {
		t.Fatalf("a closing connection kept the port: %v", err)
	}
	var on int
	raw, _ := l.Listener.(*net.TCPListener).SyscallConn()
	_ = raw.Control(func(fd uintptr) { on, _ = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR) })
	if on == 0 {
		t.Error("no SO_REUSEADDR")
	}
	l.Close()
}

// A changed tool makes the table stale: the CLI answers until it is read again
func TestStaleTableIsReadAgain(t *testing.T) {
	f := newFixture(t)
	first := f.srv.table
	time.Sleep(20 * time.Millisecond)
	now := time.Now().Add(time.Second)
	os.Chtimes(filepath.Join(f.dir, "t"), now, now)
	time.Sleep(5 * time.Millisecond)
	f.serve(t, "read", req(1, "t.list", ""))
	if len(f.fallbacks()) != 1 {
		t.Errorf("a stale table answered: %q", f.fallbacks())
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		f.srv.mu.Lock()
		again := f.srv.table != first && !f.srv.loading
		f.srv.mu.Unlock()
		if again {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never read again")
		}
		time.Sleep(20 * time.Millisecond)
	}
	f.serve(t, "read", req(2, "t.list", ""))
	if len(f.fallbacks()) != 1 || len(f.argv()) != 1 {
		t.Errorf("after: fell back %q, ran %q", f.fallbacks(), f.argv())
	}
}

// No table (anfs __rpctable failed): every request is the CLI's
func TestNoTable(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "anfs"), []byte(fakeAnfs), 0o755)
	os.WriteFile(filepath.Join(dir, "table.fail"), nil, 0o644)
	srv := &Server{Anfs: filepath.Join(dir, "anfs"), Env: []string{"DIR=" + dir, "PATH=/usr/bin:/bin"}, Logf: t.Logf}
	if err := srv.Load(context.Background()); err == nil || !strings.Contains(err.Error(), "no table") {
		t.Errorf("load: %v", err)
	}
	var out bytes.Buffer
	srv.Serve(context.Background(), strings.NewReader(req(1, "t.list", "")+"\n"), &out, "write", false)
	if !strings.Contains(out.String(), `{"fallback":"write"}`) {
		t.Errorf("got %q", out.String())
	}
}

func TestStr(t *testing.T) {
	for in, want := range map[string]string{
		"a\\b\"c\n\r\t": `"a\\b\"c\n\r\t"`,
		"\x01\x1f\x7f":  `"\u0001\u001f` + "\x7f" + `"`,
		"é <&>":         `"é <&>"`,
	} {
		if got := string(str(in)); got != want {
			t.Errorf("str(%q) = %s, want %s", in, got, want)
		}
	}
}

var syscallZero = syscall.Signal(0)

// Writes: every method the read grant does not run, mapped or not, through the forwarders too,
// and every tool's implode (anfs-x11ls: a dispatched run's denials)
func TestWrites(t *testing.T) {
	tb, err := ParseTable([]byte(`{"discover":{"info":{"x-anfs-timeout":60},"methods":[
	 {"name":"ppm.list","x-anfs-tool":"ppm","x-anfs-command":"list","x-anfs-grant":"read","params":[]},
	 {"name":"ppm.install","x-anfs-tool":"ppm","x-anfs-command":"install","x-anfs-grant":"write","params":[{"name":"x"}]},
	 {"name":"anfs.bus.logs","x-anfs-tool":"anfs bus","x-anfs-command":"logs","x-anfs-grant":"read","x-anfs-write-if":"follow","params":[]},
	 {"name":"anfs.bus.stop","x-anfs-tool":"anfs bus","x-anfs-command":"stop","x-anfs-grant":"write","params":[]},
	 {"name":"anfs.setup","x-anfs-tool":"anfs","x-anfs-command":"setup","x-anfs-grant":"terminal","params":[]},
	 {"name":"rpc.discover","x-anfs-tool":"anfs","x-anfs-grant":"read","params":[]}]},
	 "bins":{},"aliases":{"package":"ppm"},"watch":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(tb.Writes(), "; ")
	if want := "anfs bus stop; anfs implode; anfs package implode; anfs package install; anfs setup; ppm implode; ppm install"; got != want {
		t.Errorf("writes:\n%s\nwant:\n%s", got, want)
	}
}
