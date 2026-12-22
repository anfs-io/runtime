package notify

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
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

// the fakes: anfs notify is the fake anfs's (each call a notify.* file; what it prints and its
// exit from ctl), so no notifier is ever run
func fakes(t *testing.T) *testfake.Fakes {
	f := testfake.New(t)
	f.Setenv(t)
	return f
}

// the notifications sent: anfs notify's calls but the probe's (-n)
func notes(f *testfake.Fakes) [][]string {
	var out [][]string
	for _, n := range f.Notifications() {
		if !strings.Contains(strings.Join(n, "\x00"), "\x00--dry-run\x00") {
			out = append(out, n)
		}
	}
	return out
}

// a notification's title and message, from the fake anfs's argv (after --)
func tm(n []string) string {
	for i, a := range n {
		if a == "--" && i+2 < len(n) {
			return n[i+1] + "|" + n[i+2]
		}
	}
	return strings.Join(n, " ")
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

// a space with notify: rules on these types
func sp(id, path string, types ...string) *space.Space {
	s := &space.Space{ID: id, Path: path}
	for _, t := range types {
		s.NotifyRules = append(s.NotifyRules, &space.NotifyRule{Name: t, Enabled: true, On: space.On{Type: t}, Space: s})
	}
	return s
}

func spaces() []*space.Space {
	return []*space.Space{
		sp(devID, "anfs-dev", "approval.requested", "run.resolved"),
		sp(quietID, "quiet"),
		sp("lgat234567", "lgat", "approval.requested", "run.rejected"),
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
// no notify: rule, an answered (auto) request (its drop logged), one not to the person, or a type
// the space's rules do not name; lgat's own extra type (run.rejected) is notified; through anfs
// notify, its argv fixed; every message acked after
func TestOnePerSpaceInTheWindow(t *testing.T) {
	f := fakes(t)
	b, ctx := setup(t)
	g := &logs{}
	st := filepath.Join(t.TempDir(), "notify.json")
	s := &Sink{Anfs: f.Anfs, Logf: g.logf, Window: 500 * time.Millisecond, StateFile: st}
	start(t, ctx, b, s)
	c, _ := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
	ci, _ := c.Info(ctx)
	if strings.Join(ci.Config.FilterSubjects, " ") != "anfs.*.anfs.approval.> anfs.*.anfs.notify.test anfs."+devID+".anfs.run.resolved anfs.lgat234567.anfs.run.rejected" ||
		ci.Config.DeliverPolicy != jetstream.DeliverNewPolicy || ci.Config.AckPolicy != jetstream.AckExplicitPolicy {
		t.Errorf("config %+v", ci.Config)
	}

	publish(t, ctx, b, devID, "approval.requested", "a-1", merge("r-20261024-2"))
	publish(t, ctx, b, devID, "approval.requested", "a-2", map[string]string{"step": "install", "to": "person", "packages": "core/pcm,core/anfs"})
	// auto: requested, then given at once
	publish(t, ctx, b, devID, "approval.requested", "a-3", map[string]string{"step": "install", "to": "person", "policy": "auto"})
	publish(t, ctx, b, devID, "approval.given", "a-3", map[string]string{"step": "install", "via": "auto"})
	publish(t, ctx, b, devID, "approval.requested", "a-4", map[string]string{"step": "merge", "to": "anfs-dev/reviewer"})
	publish(t, ctx, b, devID, "run.rejected", "r-1", nil) // anfs-dev's rules do not name it
	publish(t, ctx, b, quietID, "approval.requested", "a-5", merge("r-1"))
	publish(t, ctx, b, "lgat234567", "approval.requested", "a-6", merge("r-20261024-7"))
	publish(t, ctx, b, "lgat234567", "run.rejected", "r-9", nil)
	publish(t, ctx, b, "lgat234567", "approval.refused", "a-6", nil)

	waitFor(t, "two notifications", func() bool { return len(notes(f)) == 2 })
	time.Sleep(700 * time.Millisecond)
	got := map[string][]string{}
	for _, n := range notes(f) {
		got[tm(n)] = n
	}
	if n := len(notes(f)); n != 2 {
		t.Fatalf("%d notifications: %q", n, notes(f))
	}
	want := []string{"anfs", "notify", "--json", "--from", "anfsd", "--group", "anfs-" + devID, "--", "anfs-dev: 2 approvals waiting", "anfs inbox"}
	if strings.Join(got["anfs-dev: 2 approvals waiting|anfs inbox"], " ") != strings.Join(want, " ") {
		t.Errorf("anfs-dev: %q", got)
	}
	if _, ok := got["lgat: run.rejected r-9|anfs events ls"]; !ok {
		t.Errorf("lgat: %q", got)
	}
	settled(t, ctx, b)
	var state State
	raw, _ := os.ReadFile(st)
	if json.Unmarshal(raw, &state); state.State != "ok" || state.Via != "terminal-notifier" || state.Sent != 2 || state.Rules != 4 ||
		state.Day != time.Now().Format("2006-01-02") {
		t.Errorf("state %s", raw)
	}
	l := g.all()
	if strings.Count(l, "notify: terminal-notifier (anfs notify)") != 1 || !strings.Contains(l, "notify: sent via terminal-notifier: anfs-dev: 2 approvals waiting") ||
		!strings.Contains(l, "notify: dropped lgat: merge core +3, stack +1 (r-20261024-7) (approval.refused within the window)") {
		t.Errorf("log:\n%s", l)
	}
}

// none by default (anfs-hgiui decision 8): with no notify: rule the consumer takes notify.test
// alone, and an approval waiting is told to no one
func TestNoneByDefault(t *testing.T) {
	f := fakes(t)
	b, ctx := setup(t)
	s := &Sink{Anfs: f.Anfs, Window: 100 * time.Millisecond}
	s.Spaces([]*space.Space{sp(devID, "anfs-dev")})
	go s.Run(ctx, b)
	waitFor(t, "the consumer", func() bool { _, err := b.JetStream().Consumer(ctx, bus.Stream, Consumer); return err == nil })
	c, _ := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
	ci, _ := c.Info(ctx)
	if strings.Join(ci.Config.FilterSubjects, " ") != TestSubject {
		t.Errorf("filters %q", ci.Config.FilterSubjects)
	}
	publish(t, ctx, b, devID, "approval.requested", "a-1", merge("r-1"))
	time.Sleep(400 * time.Millisecond)
	if n := notes(f); len(n) != 0 {
		t.Errorf("%q", n)
	}
}

// at most one a minute per space (Every): what comes meanwhile is counted into the next, which
// waits for the minute's end; one request alone is its step and what
func TestOneAMinute(t *testing.T) {
	f := fakes(t)
	b, ctx := setup(t)
	s := &Sink{Anfs: f.Anfs, Window: 200 * time.Millisecond, Every: 2 * time.Second}
	start(t, ctx, b, s)
	publish(t, ctx, b, devID, "approval.requested", "a-1", merge("r-20261024-2"))
	waitFor(t, "the first", func() bool { return len(notes(f)) == 1 })
	first := time.Now()
	publish(t, ctx, b, devID, "approval.requested", "a-2", merge(""))
	time.Sleep(500 * time.Millisecond)
	publish(t, ctx, b, devID, "approval.requested", "a-3", map[string]string{"step": "push", "to": "person", "remote": "core=origin main"})
	waitFor(t, "the second", func() bool { return len(notes(f)) == 2 })
	if d := time.Since(first); d < 1700*time.Millisecond {
		t.Errorf("the second after %s, want the minute (2 s)", d)
	}
	n := notes(f)
	if tm(n[0]) != "anfs-dev: merge core +3, stack +1 (r-20261024-2)|anfs inbox" || tm(n[1]) != "anfs-dev: 2 approvals waiting|anfs inbox" {
		t.Errorf("%q", n)
	}
	settled(t, ctx, b)
}

// anfs-9i7j: the hub tells of every host's events (its stream holds its leaves'), the host named;
// its own and one with no host (before the host extension) as before. A leaf runs no sink (main): nothing
// is told twice
func TestTheHubTellsOfItsLeaves(t *testing.T) {
	f := fakes(t)
	b, ctx := setup(t)
	s := &Sink{Anfs: f.Anfs, Window: 200 * time.Millisecond, Every: time.Millisecond, Host: "mbp2"}
	start(t, ctx, b, s)
	pub := func(scope, host, typ, subject string, data map[string]string) {
		t.Helper()
		l, ev, err := cloudevent.Line(cloudevent.New{Scope: scope, Type: typ, Subject: subject, Actor: "anfsd", Host: host, Data: data}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.JetStream().Publish(ctx, ev.NatsSubject(), l); err != nil {
			t.Fatal(err)
		}
	}
	pub("lgat234567", "sapphire", "approval.requested", "a-1", merge("r-20261024-7"))
	waitFor(t, "the leaf's", func() bool { return len(notes(f)) == 1 })
	pub("lgat234567", "mbp2", "run.rejected", "r-2", nil)
	waitFor(t, "the hub's own", func() bool { return len(notes(f)) == 2 })
	n := notes(f)
	if tm(n[0]) != "lgat: merge core +3, stack +1 (r-20261024-7) on sapphire|anfs inbox" || tm(n[1]) != "lgat: run.rejected r-2|anfs events ls" {
		t.Fatalf("%q", n)
	}
	settled(t, ctx, b)
}

// notify.test (anfs bus notify-test) is told at once, whatever the rules, and its result kept in
// notify.json; a leaf's names it
func TestTheTest(t *testing.T) {
	f := fakes(t)
	b, ctx := setup(t)
	st := filepath.Join(t.TempDir(), "notify.json")
	s := &Sink{Anfs: f.Anfs, Window: time.Hour, Host: "mbp2", StateFile: st}
	s.Spaces(nil)
	go s.Run(ctx, b)
	waitFor(t, "the consumer", func() bool { _, err := b.JetStream().Consumer(ctx, bus.Stream, Consumer); return err == nil })
	l, ev, _ := cloudevent.Line(cloudevent.New{Scope: "machine", Type: Test, Subject: "t-1", Actor: "shell:x", Host: "mbp2"}, time.Now())
	b.JetStream().Publish(ctx, ev.NatsSubject(), l)
	waitFor(t, "the test", func() bool { return len(notes(f)) == 1 })
	read := func() State {
		var x State
		raw, _ := os.ReadFile(st)
		json.Unmarshal(raw, &x)
		return x
	}
	waitFor(t, "its result", func() bool { x := read(); return x.Test != nil && x.Test.Subject == "t-1" })
	if x := read(); x.Test.Status != "sent" || x.Test.Detail != "terminal-notifier" || x.Rules != 0 {
		t.Errorf("%+v", x.Test)
	}
	l, ev, _ = cloudevent.Line(cloudevent.New{Scope: "machine", Type: Test, Subject: "t-2", Actor: "shell:x", Host: "sapphire"}, time.Now())
	b.JetStream().Publish(ctx, ev.NatsSubject(), l)
	waitFor(t, "the leaf's test", func() bool { return len(notes(f)) == 2 })
	if n := notes(f); tm(n[1]) != "anfs: a test notification from sapphire|anfs bus notify-test on sapphire: its hub tells you" {
		t.Errorf("%q", n[1])
	}
	settled(t, ctx, b)
}

// what anfs notify says becomes the state, logged when it changes and per notification: sent
// (ok), dropped (off: ANFS_NOTIFY=off), failed with 69 (unavailable), failed (failing), and an
// anfs notify that is not there; the probe is anfs notify -n
func TestWhatAnfsNotifySays(t *testing.T) {
	f := fakes(t)
	g := &logs{}
	st := filepath.Join(t.TempDir(), "notify.json")
	s := &Sink{Anfs: f.Anfs, Logf: g.logf, StateFile: st}
	s.init()
	out := func(status, detail string, code int) {
		f.Touch("notify-out", fmt.Sprintf(`{"item":"t","status":%q,"detail":%q}`+"\n", status, detail))
		f.Touch("notify-exit", strconv.Itoa(code))
	}
	state := func() string {
		raw, _ := os.ReadFile(st)
		var x State
		json.Unmarshal(raw, &x)
		return x.State + " " + x.Via + x.Error + " " + strconv.Itoa(x.Sent)
	}
	out("would send", "osascript", 0)
	s.Probe()
	if n := f.Notifications(); len(n) != 1 || !strings.Contains(strings.Join(n[0], " "), "--dry-run") || state() != "ok osascript 0" {
		t.Errorf("probe: %q %s", n, state())
	}
	out("sent", "osascript", 0)
	s.send(devID, "a", "b")
	if state() != "ok osascript 1" {
		t.Errorf("sent: %s", state())
	}
	out("dropped", "ANFS_NOTIFY=off", 0)
	s.send(devID, "a", "b")
	if state() != "off ANFS_NOTIFY=off 1" {
		t.Errorf("dropped: %s", state())
	}
	out("failed", "no notifier (no notify-send: libnotify; or set ANFS_NOTIFY_CMD)", 69)
	s.send(devID, "a", "b")
	s.send(devID, "a", "b")
	if !strings.HasPrefix(state(), "unavailable no notifier") {
		t.Errorf("unavailable: %s", state())
	}
	out("failed", "ANFS_NOTIFY_CMD: no route", 1)
	s.send(devID, "a", "b")
	if state() != "failing ANFS_NOTIFY_CMD: no route 1" {
		t.Errorf("failing: %s", state())
	}
	l := g.all()
	for _, w := range []string{"notify: sent via osascript: a", "notify: dropped (ANFS_NOTIFY=off): a", "notify: off (ANFS_NOTIFY=off)", "notify: failing (ANFS_NOTIFY_CMD: no route)"} {
		if !strings.Contains(l, w) {
			t.Errorf("log: want %q:\n%s", w, l)
		}
	}
	if strings.Count(l, "notify: unavailable (no notifier") != 1 || strings.Count(l, "notify: failed (no notifier") != 2 {
		t.Errorf("log:\n%s", l)
	}
	s.Anfs = filepath.Join(t.TempDir(), "no-anfs")
	s.send(devID, "a", "b")
	if !strings.HasPrefix(state(), "unavailable anfs notify:") {
		t.Errorf("no anfs: %s", state())
	}
	s.Off("a leaf: the hub mbp2 notifies")
	if !strings.HasPrefix(state(), "off a leaf") {
		t.Errorf("off: %s", state())
	}
}

// the text is anfs notify's arguments after --, never a shell's: quotes, $(...), a leading dash
// arrive intact and nothing runs
func TestNoShell(t *testing.T) {
	f := fakes(t)
	mark := filepath.Join(t.TempDir(), "ran")
	s := &Sink{Anfs: f.Anfs}
	s.init()
	title := `-it's "$(touch ` + mark + `)" ` + "`touch " + mark + "`; touch " + mark
	s.send(devID, title, "$HOME 'x'")
	n := notes(f)
	if len(n) != 1 || tm(n[0]) != title+"|$HOME 'x'" {
		t.Errorf("%q", n)
	}
	if _, err := os.Stat(mark); err == nil {
		t.Error("something ran the title")
	}
}

// the spaces' rules changing change the consumer's filters; a space's notify warnings logged once
func TestFiltersFollowTheSpaces(t *testing.T) {
	f := fakes(t)
	b, ctx := setup(t)
	g := &logs{}
	s := &Sink{Anfs: f.Anfs, Logf: g.logf}
	start(t, ctx, b, s)
	sps := []*space.Space{sp(devID, "anfs-dev", "report.created", "cnfs.partitia.report.filed"), sp(quietID, "quiet")}
	sps[1].Warnings = []string{`rules[0]: notify: "everyone" is person (the only one for now) (it notifies no one)`}
	s.Spaces(sps)
	want := "anfs.*.anfs.notify.test anfs." + devID + ".anfs.report.created anfs." + devID + ".cnfs.partitia.report.filed"
	waitFor(t, "the filters", func() bool {
		c, err := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
		if err != nil {
			return false
		}
		ci, err := c.Info(ctx)
		return err == nil && strings.Join(ci.Config.FilterSubjects, " ") == want
	})
	s.Spaces(sps)
	if strings.Count(g.all(), `space quiet: rules[0]: notify: "everyone"`) != 1 {
		t.Errorf("log:\n%s", g.all())
	}
}

// run.resolved (agents/04 outcomes): what came of the report; one that waits in the inbox says
// anfs inbox, the others anfs events ls; another type names its subject and data.title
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
	if w := what(cloudevent.Event{Type: "io.anfs.report.created", Subject: "r-1", Data: map[string]string{"title": "pcm up hangs"}}); w != "report.created r-1: pcm up hangs" {
		t.Errorf("%q", w)
	}
}
