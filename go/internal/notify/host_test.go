package notify

import (
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
)

// spec 1.3.0: an approval.requested or run.resolved another host wrote (the hub's stream holds it
// once it sources that host's) is acked and not notified: that host's anfsd notifies it, so the
// hub does not notify twice; this host's, and one with no host (before 1.3.0), are notified
func TestForeignHostNotNotified(t *testing.T) {
	f, look := fakes(t, "terminal-notifier")
	b, ctx := setup(t)
	s := &Sink{OS: "darwin", LookPath: look, Window: 200 * time.Millisecond, Every: time.Millisecond, Host: "mini"}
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
	// another host's, in two spaces: nothing
	pub(devID, "mbp2", "approval.requested", "a-1", merge("r-20261024-2"))
	pub("lgat234567", "mbp2", "run.resolved", "run-1", map[string]string{"outcome": "closed", "verdict": "not-a-bug", "report": "r-9"})
	// this host's, in lgat: one
	pub("lgat234567", "mini", "approval.requested", "a-2", merge("r-20261024-7"))
	waitFor(t, "this host's notification", func() bool { return len(f.Notifications()) == 1 })
	time.Sleep(500 * time.Millisecond)
	n := f.Notifications()
	if len(n) != 1 || n[0][2] != "lgat: merge core +3, stack +1 (r-20261024-7)" {
		t.Fatalf("%q", n)
	}
	settled(t, ctx, b)
}
