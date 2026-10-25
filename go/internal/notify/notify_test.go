package notify

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/testfake"
	"github.com/anfs-io/runtime/go/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	devID   = "abcde23456"
	quietID = "qqqqq23456"
)

type logs struct {
	mu sync.Mutex
	l  []string
}

func (g *logs) logf(f string, a ...any) {
	g.mu.Lock()
	g.l = append(g.l, fmt.Sprintf(f, a...))
	g.mu.Unlock()
}

func (g *logs) all() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return strings.Join(g.l, "\n")
}

// the fakes, with the fake notifier linked under the OS notifiers' names in a directory of its
// own: the sink's LookPath finds them there and nowhere else (never /usr/bin/osascript)
func fakes(t *testing.T, names ...string) (*testfake.Fakes, func(string) (string, error)) {
	f := testfake.New(t)
	f.Setenv(t)
	dir := filepath.Join(t.TempDir(), "notifiers")
	os.MkdirAll(dir, 0o755)
	for _, n := range names {
		os.Symlink(filepath.Join(testfake.Dir(), "fake-notify"), filepath.Join(dir, n))
	}
	return f, func(p string) (string, error) {
		if filepath.IsAbs(p) {
			return p, nil
		}
		c := filepath.Join(dir, p)
		if _, err := os.Stat(c); err != nil {
			return "", os.ErrNotExist
		}
		return c, nil
	}
}

func setup(t *testing.T) (*bus.Bus, context.Context) {
	srv := testnats.Start(t, nil)
	b, err := bus.Connect(bus.Options{URL: srv.URL()}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := b.EnsureStream(ctx, bus.StreamSettings{MaxAge: time.Hour, MaxBytes: 1 << 20, DupWindow: time.Minute}); err != nil {
		t.Fatal(err)
	}
	return b, ctx
}

func spaces() []*space.Space {
	return []*space.Space{
		{ID: devID, Path: "anfs-dev", Notify: space.DefaultNotify()},
		{ID: quietID, Path: "quiet", Notify: []string{}},
		{ID: "lgat234567", Path: "lgat", Notify: []string{"approval.requested", "run.rejected"}},
	}
}

func publish(t *testing.T, ctx context.Context, b *bus.Bus, scope, typ, subject string, data map[string]string) {
	t.Helper()
	l, ev, err := cloudevent.Line(cloudevent.New{Scope: scope, Type: typ, Subject: subject, Actor: "anfsd", Data: data}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.JetStream().Publish(ctx, ev.NatsSubject(), l); err != nil {
		t.Fatal(err)
	}
}

func merge(report string) map[string]string {
	return map[string]string{"step": "merge", "to": "person", "policy": "person", "repos": "core,stack",
		"commits": "core=3,stack=1", "report": report}
}

func start(t *testing.T, ctx context.Context, b *bus.Bus, s *Sink) {
	s.Spaces(spaces())
	go s.Run(ctx, b)
	waitFor(t, "the consumer", func() bool {
		_, err := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
		return err == nil
	})
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("waited for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func settled(t *testing.T, ctx context.Context, b *bus.Bus) {
	t.Helper()
	waitFor(t, "every message acked", func() bool {
		c, err := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
		if err != nil {
			return false
		}
		ci, err := c.Info(ctx)
		return err == nil && ci.NumAckPending == 0 && ci.NumPending == 0
	})
}

// one notification per space for what is unanswered at the window's end: two requests in
// anfs-dev are "2 approvals waiting", one in lgat is the step and what; nothing for a space with
// notify: [], an answered (auto) request, one not to the person, or a type no space lists; the
// space's own extra type (run.rejected) is notified; every message acked after
func TestOnePerSpaceInTheWindow(t *testing.T) {
	f, look := fakes(t, "terminal-notifier", "osascript")
	b, ctx := setup(t)
	g := &logs{}
	st := filepath.Join(t.TempDir(), "notify.json")
	s := &Sink{OS: "darwin", LookPath: look, Logf: g.logf, Window: 500 * time.Millisecond, StateFile: st}
	start(t, ctx, b, s)
	c, _ := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
	ci, _ := c.Info(ctx)
	if strings.Join(ci.Config.FilterSubjects, " ") != "anfs.*.anfs.approval.> anfs.*.anfs.run.rejected anfs.*.anfs.run.resolved" ||
		ci.Config.DeliverPolicy != jetstream.DeliverNewPolicy || ci.Config.AckPolicy != jetstream.AckExplicitPolicy {
		t.Errorf("config %+v", ci.Config)
	}

	publish(t, ctx, b, devID, "approval.requested", "a-1", merge("r-20261024-2"))
	publish(t, ctx, b, devID, "approval.requested", "a-2", map[string]string{"step": "install", "to": "person", "packages": "core/pcm,core/anfs"})
	// auto: requested, then given at once
	publish(t, ctx, b, devID, "approval.requested", "a-3", map[string]string{"step": "install", "to": "person", "policy": "auto"})
	publish(t, ctx, b, devID, "approval.given", "a-3", map[string]string{"step": "install", "via": "auto"})
	publish(t, ctx, b, devID, "approval.requested", "a-4", map[string]string{"step": "merge", "to": "anfs-dev/reviewer"})
	publish(t, ctx, b, devID, "run.rejected", "r-1", nil) // anfs-dev does not list it
	publish(t, ctx, b, quietID, "approval.requested", "a-5", merge("r-1"))
	publish(t, ctx, b, "lgat234567", "approval.requested", "a-6", merge("r-20261024-7"))
	publish(t, ctx, b, "lgat234567", "run.rejected", "r-9", nil)
	publish(t, ctx, b, "lgat234567", "approval.refused", "a-6", nil)

	waitFor(t, "two notifications", func() bool { return len(f.Notifications()) == 2 })
	time.Sleep(700 * time.Millisecond)
	got := map[string][]string{}
	for _, n := range f.Notifications() {
		got[n[2]] = n
	}
	if n := len(f.Notifications()); n != 2 {
		t.Fatalf("%d notifications: %q", n, f.Notifications())
	}
	want := []string{"terminal-notifier", "-title", "anfs-dev: 2 approvals waiting", "-message", "anfs inbox", "-group", "anfs-" + devID}
	if strings.Join(got[want[2]], "|") != strings.Join(want, "|") {
		t.Errorf("anfs-dev: %q", got)
	}
	want = []string{"terminal-notifier", "-title", "lgat: run.rejected r-9", "-message", "anfs events ls", "-group", "anfs-lgat234567"}
	if strings.Join(got[want[2]], "|") != strings.Join(want, "|") {
		t.Errorf("lgat: %q", got)
	}
	settled(t, ctx, b)
	var state State
	raw, _ := os.ReadFile(st)
	if json.Unmarshal(raw, &state); state.State != "ok" || state.Via != "terminal-notifier" || state.Sent != 2 ||
		state.Day != time.Now().Format("2006-01-02") {
		t.Errorf("state %s", raw)
	}
	if strings.Count(g.all(), "notify: terminal-notifier") != 1 {
		t.Errorf("log:\n%s", g.all())
	}
}

// at most one a minute per space (Every): what comes meanwhile is counted into the next, which
// waits for the minute's end; one request alone is its step and what
func TestOneAMinute(t *testing.T) {
	f, look := fakes(t, "notify-send")
	b, ctx := setup(t)
	s := &Sink{OS: "linux", LookPath: look, Getenv: env{"DBUS_SESSION_BUS_ADDRESS": "unix:path=/run/user/1/bus"}.get,
		Window: 200 * time.Millisecond, Every: 2 * time.Second}
	start(t, ctx, b, s)
	publish(t, ctx, b, devID, "approval.requested", "a-1", merge("r-20261024-2"))
	waitFor(t, "the first", func() bool { return len(f.Notifications()) == 1 })
	first := time.Now()
	publish(t, ctx, b, devID, "approval.requested", "a-2", merge(""))
	time.Sleep(500 * time.Millisecond)
	publish(t, ctx, b, devID, "approval.requested", "a-3", map[string]string{"step": "push", "to": "person", "remote": "core=origin main"})
	waitFor(t, "the second", func() bool { return len(f.Notifications()) == 2 })
	if d := time.Since(first); d < 1700*time.Millisecond {
		t.Errorf("the second after %s, want the minute (2 s)", d)
	}
	n := f.Notifications()
	if strings.Join(n[0], "|") != "notify-send|-a|anfs|anfs-dev: merge core +3, stack +1 (r-20261024-2)|anfs inbox" ||
		strings.Join(n[1], "|") != "notify-send|-a|anfs|anfs-dev: 2 approvals waiting|anfs inbox" {
		t.Errorf("%q", n)
	}
	settled(t, ctx, b)
}

type env map[string]string

func (e env) get(k string) string { return e[k] }

// the text is its own arguments, never a shell's: quotes, $(...) and backticks arrive intact
// and nothing runs; osascript gets the title and message as argv, not in its script
func TestNoShell(t *testing.T) {
	f, look := fakes(t, "osascript")
	mark := filepath.Join(t.TempDir(), "ran")
	s := &Sink{OS: "darwin", LookPath: look, Logf: t.Logf}
	s.init()
	title := `it's "$(touch ` + mark + `)" ` + "`touch " + mark + "`; touch " + mark
	s.send(devID, title, "$HOME 'x'")
	n := f.Notifications()
	if len(n) != 1 || strings.Join(n[0], "\x00") != strings.Join([]string{"osascript", "-e", "on run argv", "-e", osaScript, "-e", "end run", title, "$HOME 'x'"}, "\x00") {
		t.Errorf("%q", n)
	}
	if _, err := os.Stat(mark); err == nil {
		t.Error("something ran the title")
	}
	// ANFSD_NOTIFY_CMD: {{title}} and {{message}} replaced inside one word each, nothing split
	s.Cmd = []string{filepath.Join(f.Bin, "notify"), "-t", "T={{title}}", "{{message}}"}
	s.send(devID, title, "a b")
	n = f.Notifications()
	if len(n) != 2 || strings.Join(n[1], "\x00") != strings.Join([]string{"notify", "-t", "T=" + title, "a b"}, "\x00") {
		t.Errorf("%q", n)
	}
}

// which notifier: ANFSD_NOTIFY_CMD, else terminal-notifier before osascript on macOS,
// notify-send with a session bus on Linux; none says why
func TestArgv(t *testing.T) {
	_, both := fakes(t, "terminal-notifier", "osascript", "notify-send")
	_, osa := fakes(t, "osascript")
	_, none := fakes(t)
	rt := t.TempDir()
	os.WriteFile(filepath.Join(rt, "bus"), nil, 0o600)
	for _, c := range []struct {
		name string
		s    *Sink
		via  string
		err  string
	}{
		{"terminal-notifier first", &Sink{OS: "darwin", LookPath: both}, "terminal-notifier", ""},
		{"osascript otherwise", &Sink{OS: "darwin", LookPath: osa}, "osascript", ""},
		{"none on macOS", &Sink{OS: "darwin", LookPath: none}, "", "no terminal-notifier or osascript"},
		{"notify-send", &Sink{OS: "linux", LookPath: both, Getenv: env{"DBUS_SESSION_BUS_ADDRESS": "x"}.get}, "notify-send", ""},
		{"the runtime dir's bus", &Sink{OS: "linux", LookPath: both, Getenv: env{"XDG_RUNTIME_DIR": rt}.get}, "notify-send", ""},
		{"no session bus", &Sink{OS: "linux", LookPath: both, Getenv: env{}.get}, "", "no session bus (DBUS_SESSION_BUS_ADDRESS)"},
		{"no notify-send", &Sink{OS: "linux", LookPath: osa, Getenv: env{"DBUS_SESSION_BUS_ADDRESS": "x"}.get}, "", "no notify-send"},
		{"another OS", &Sink{OS: "freebsd", LookPath: both}, "", "no notifier on freebsd (ANFSD_NOTIFY_CMD)"},
		{"the command wins", &Sink{OS: "linux", LookPath: none, Cmd: []string{"/opt/ntfy", "{{title}}"}}, "ntfy", ""},
		{"the command not found", &Sink{OS: "darwin", LookPath: none, Cmd: []string{"ntfy", "{{title}}"}}, "", "ANFSD_NOTIFY_CMD: ntfy not found"},
	} {
		_, via, err := c.s.Argv(devID, "t", "m")
		if via != c.via || (err == nil) != (c.err == "") || (err != nil && err.Error() != c.err) {
			t.Errorf("%s: via %q err %v", c.name, via, err)
		}
	}
}

// no notifier: said once at start (the state unavailable, why), not again at each window; a
// notifier that fails: logged once, failing, then ok again
func TestUnavailableLoggedOnce(t *testing.T) {
	f, look := fakes(t)
	g := &logs{}
	st := filepath.Join(t.TempDir(), "notify.json")
	s := &Sink{OS: "linux", LookPath: look, Getenv: env{}.get, Logf: g.logf, StateFile: st}
	s.init()
	s.Probe()
	s.send(devID, "a", "b")
	s.send(devID, "c", "d")
	if strings.Count(g.all(), "notify: unavailable (no notify-send)") != 1 || len(f.Notifications()) != 0 {
		t.Errorf("log:\n%s", g.all())
	}
	if raw, _ := os.ReadFile(st); !strings.Contains(string(raw), `"state":"unavailable"`) || !strings.Contains(string(raw), `"error":"no notify-send"`) {
		t.Errorf("state %s", raw)
	}
	s.Cmd = []string{filepath.Join(f.Bin, "notify"), "{{title}}"}
	f.Touch("notify-fail", "no route to the phone\n")
	s.send(devID, "a", "b")
	s.send(devID, "a", "b")
	if strings.Count(g.all(), "notify: failing (notify: no route to the phone)") != 1 {
		t.Errorf("log:\n%s", g.all())
	}
	os.Remove(filepath.Join(f.Ctl, "notify-fail"))
	s.send(devID, "a", "b")
	if raw, _ := os.ReadFile(st); !strings.Contains(string(raw), `"state":"ok"`) || !strings.Contains(string(raw), `"sent":1`) ||
		!strings.Contains(g.all(), "notify: notify") {
		t.Errorf("state %s\nlog:\n%s", raw, g.all())
	}
	s.Off()
	if raw, _ := os.ReadFile(st); !strings.Contains(string(raw), `"state":"off"`) {
		t.Errorf("state %s", raw)
	}
}

// a space's notify: changing changes the consumer's filters
func TestFiltersFollowTheSpaces(t *testing.T) {
	_, look := fakes(t, "osascript")
	b, ctx := setup(t)
	g := &logs{}
	s := &Sink{OS: "darwin", LookPath: look, Logf: g.logf}
	start(t, ctx, b, s)
	sp := spaces()
	sp[0].Notify = []string{"approval.requested", "report.filed", "cnfs.partitia.report.filed"}
	sp[1].NotifyErr = fmt.Errorf("notify: is a list of event types ([] for none)")
	s.Spaces(sp)
	want := "anfs.*.anfs.approval.> anfs.*.anfs.report.filed anfs.*.anfs.run.rejected anfs.*.cnfs.partitia.report.filed"
	waitFor(t, "the filters", func() bool {
		c, err := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
		if err != nil {
			return false
		}
		ci, err := c.Info(ctx)
		return err == nil && strings.Join(ci.Config.FilterSubjects, " ") == want
	})
	s.Spaces(sp)
	if strings.Count(g.all(), "space quiet: notify: is a list") != 1 {
		t.Errorf("log:\n%s", g.all())
	}
}

// run.resolved (agents/04 outcomes), a notice by default: what came of the report; one that
// waits in the inbox says anfs inbox, the others anfs events ls
func TestResolvedText(t *testing.T) {
	ev := func(d map[string]string) cloudevent.Event {
		return cloudevent.Event{Type: "io.anfs.run.resolved", Subject: "0190-run", Data: d}
	}
	for _, c := range []struct {
		d         map[string]string
		what, msg string
	}{
		{map[string]string{"outcome": "closed", "verdict": "not-a-bug", "report": "r-1"}, "r-1 closed (not-a-bug)", "anfs events ls"},
		{map[string]string{"outcome": "redispatched", "verdict": "fixed", "report": "r-1"}, "r-1 redispatched (verify failed)", "anfs events ls"},
		{map[string]string{"outcome": "inbox", "verdict": "fixed", "report": "r-1", "detail": "verify failed again: exit 3"}, "r-1 waits on you (verify failed)", "anfs inbox"},
		{map[string]string{"outcome": "inbox", "verdict": "needs-decision"}, "run 0190-run waits on you (needs-decision)", "anfs inbox"},
	} {
		e := ev(c.d)
		if w := what(e); w != c.what {
			t.Errorf("%v: %q", c.d, w)
		}
		it := &item{what: what(e), inbox: c.d["outcome"] == "inbox"}
		if title, msg := text("anfs-dev", []*item{it}); title != "anfs-dev: "+c.what || msg != c.msg {
			t.Errorf("%v: %q %q", c.d, title, msg)
		}
	}
}
