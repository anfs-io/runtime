package sink

import (
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/cloudevent"
)

// spec 0.50.0: another host's report.* is acked, never rendered (its record is on that host)
func TestForeignHostNotRendered(t *testing.T) {
	f, b, ctx := setup(t)
	s := &Sink{Anfs: f.Anfs, Logf: (&logs{}).logf, Host: "mini"}
	go s.Run(ctx, b)
	waitFor(t, "the consumer", func() bool {
		_, err := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
		return err == nil
	})
	pub := func(host, subject string) []byte {
		l, ev, err := cloudevent.Line(cloudevent.New{Scope: "abcde23456", Type: "report.filed", Subject: subject, Actor: "shell:t", Host: host,
			Data: map[string]string{"to": "file"}}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.JetStream().Publish(ctx, ev.NatsSubject(), l); err != nil {
			t.Fatal(err)
		}
		return l
	}
	pub("mbp2", "r-1")
	mine := pub("mini", "r-2")
	waitFor(t, "a render", func() bool { return len(sinkCalls(f)) == 1 })
	time.Sleep(300 * time.Millisecond)
	if calls := sinkCalls(f); len(calls) != 1 || calls[0] != strings.TrimSpace(string(mine)) {
		t.Errorf("calls %v", calls)
	}
	c, _ := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
	if ci, _ := c.Info(ctx); ci.NumAckPending != 0 || ci.NumPending != 0 {
		t.Errorf("the foreign one not acked: %+v", ci)
	}
}

// a hub hands another host's report.* to __sink too (which writes it into a chorus project only)
func TestForeignHostRenderedOnHub(t *testing.T) {
	f, b, ctx := setup(t)
	s := &Sink{Anfs: f.Anfs, Logf: (&logs{}).logf, Host: "mbp2", Role: "hub"}
	go s.Run(ctx, b)
	waitFor(t, "the consumer", func() bool {
		_, err := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
		return err == nil
	})
	l, ev, err := cloudevent.Line(cloudevent.New{Scope: "abcde23456", Type: "report.filed", Subject: "r-1", Actor: "shell:t", Host: "sapphire",
		Data: map[string]string{"to": "file"}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.JetStream().Publish(ctx, ev.NatsSubject(), l); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a render", func() bool { return len(sinkCalls(f)) == 1 })
	if calls := sinkCalls(f); calls[0] != strings.TrimSpace(string(l)) {
		t.Errorf("calls %v", calls)
	}
}
