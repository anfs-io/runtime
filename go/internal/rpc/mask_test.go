package rpc

import (
	"strings"
	"testing"
	"time"
)

// made up: never a real secret
const testToken = "test-token-made-up"

// A failed call's command, its stderr, message and next show <sensitive> for the value of an
// option its method declares sensitive, as anfs rpc does (report 5fb2155f; anfs-ed871)
func TestSensitiveFailure(t *testing.T) {
	f := newFixture(t)
	got := f.serve(t, "write", req(1, "t.login", `{"token":"`+testToken+`","label":"mine"}`))
	want := `{"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"bad token <sensitive>","data":{"exit":3,"command":["t","login","--token=<sensitive>","--label=mine"],"stderr":"checking mine\nbad token <sensitive>\nnext: t login --token <sensitive>","next":"t login --token <sensitive>"}}}`
	if len(got) != 1 || got[0] != want {
		t.Errorf("got\n%s\nwant\n%s", strings.ReplaceAll(strings.Join(got, "\n"), testToken, "<the test value>"), want)
	}
	// the tool was given the value itself
	if a := f.argv(); len(a) != 1 || !strings.Contains(a[0], "--token="+testToken) {
		t.Errorf("argv %q", a)
	}
}

// A streaming call's stderr lines, and its failure after them
func TestSensitiveStreaming(t *testing.T) {
	f := newFixture(t)
	got := f.serve(t, "write", req(1, "t.login", `{"token":"`+testToken+`","label":"mine","streaming":true}`))
	all := strings.Join(got, "\n")
	if strings.Contains(all, testToken) {
		t.Fatalf("the value left the server:\n%s", strings.ReplaceAll(all, testToken, "<the test value>"))
	}
	if w := `{"jsonrpc":"2.0","method":"call.output","params":{"id":1,"stream":"stderr","out":"bad token <sensitive>"}}`; !strings.Contains(all, w) {
		t.Errorf("no %s in\n%s", w, all)
	}
	if n := len(got); n == 0 || !strings.Contains(got[n-1], `"command":["t","login","--token=<sensitive>","--label=mine"]`) {
		t.Errorf("failure %q", got)
	}
}

// A timed-out call's command
func TestSensitiveTimeout(t *testing.T) {
	f := newFixture(t)
	f.srv.Timeout = time.Second
	got := f.serve(t, "read", req(1, "t.hangs", `{"token":"`+testToken+`"}`))
	want := `{"jsonrpc":"2.0","id":1,"error":{"code":124,"message":"timed out after 1s","data":{"exit":124,"command":["t","hang","--token=<sensitive>"]}}}`
	if len(got) != 1 || got[0] != want {
		t.Errorf("got %q", got)
	}
}

// The options are the tool's: every one any of its methods declares (its log's mask, whichever
// command), the form --opt X too; nothing for a tool that declares none
func TestMaskArgv(t *testing.T) {
	f := newFixture(t)
	m := f.srv.table.Methods["t.pass"]
	if !m.Sensitive["--token"] || len(m.Sensitive) != 1 {
		t.Fatalf("t.pass's sensitive options %v (its tool's: --token)", m.Sensitive)
	}
	shown, values := maskArgv([]string{"args", "--", "--token", "abc", "--token=def", "--tokens=x", "--label=y"}, m.Sensitive)
	if w := "args -- --token <sensitive> --token=<sensitive> --tokens=x --label=y"; strings.Join(shown, " ") != w {
		t.Errorf("shown %q", shown)
	}
	if strings.Join(values, ",") != "abc,def" {
		t.Errorf("values %q", values)
	}
	if shown, values := maskArgv([]string{"--token", "abc"}, nil); strings.Join(shown, " ") != "--token abc" || values != nil {
		t.Errorf("no declaration: %q %q", shown, values)
	}
}

// The value's forms in output (mask.sh's): as given, URL-encoded, a space as +, a line of it at a
// time; a line shorter than 8 characters is left
func TestScrubber(t *testing.T) {
	s := newScrubber([]string{"made up/secret value", "short\nlonger-line-x", ""})
	in := "a made up/secret value b made%20up%2Fsecret%20value c made%20up%2fsecret%20value d made+up%2Fsecret+value e short f longer-line-x"
	want := "a <sensitive> b <sensitive> c <sensitive> d <sensitive> e short f <sensitive>"
	if got := string(s.text([]byte(in))); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if newScrubber([]string{"tiny", ""}) != nil {
		t.Error("a scrubber for values under 8 characters")
	}
	var none *scrubber
	if got := string(none.text([]byte("as is"))); got != "as is" {
		t.Errorf("nil scrubber %q", got)
	}
}
