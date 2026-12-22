package bus

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

// The two configs of spec 0.50.0's "several hosts, one bus", cut to what the link needs: a hub
// with a leaf node listener, a leaf with one remote that never forwards anfs.> either way. Each in
// its own JetStream domain. The link's own authentication is a device's nkey with its join's
// permissions in core/nats (internal/recorder's TestJoinSpaces); here a plain fixture user.
func hubConf(leafPort int) string {
	return fmt.Sprintf(`server_name: anfs-hub
jetstream { domain: hub }
authorization { users: [ {user: "anfsd", password: "pw"} ] }
leafnodes {
  listen: "127.0.0.1:%d"
  authorization { users: [ {user: "mbp2", password: "leafpw"} ] }
}
`, leafPort)
}

func leafConf(leafPort int) string {
	return fmt.Sprintf(`server_name: anfs-mbp2
jetstream { domain: mbp2 }
authorization { users: [ {user: "anfsd", password: "pw"} ] }
leafnodes {
  reconnect: 1
  remotes: [ {
    url: "nats-leaf://mbp2:leafpw@127.0.0.1:%d"
    deny_imports: ["anfs.>"]
    deny_exports: ["anfs.>"]
  } ]
}
`, leafPort)
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	// generous: after a leaf restarts, JetStream re-establishes the hub's source of its stream
	// with backoff, and the whole suite in parallel (CI, the release) slows it past 15 s
	deadline := time.Now().Add(45 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func publishEvent(t *testing.T, b *Bus, host, subject string) cloudevent.Event {
	t.Helper()
	line, ev, err := cloudevent.Line(cloudevent.New{Scope: "tkj76y3nfx", Type: "report.created", Subject: subject,
		Actor: "shell:rob", Host: host, Data: map[string]string{"title": "x", "to": "file"}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	f, err := b.Publish(ev.NatsSubject(), []byte(strings.TrimSpace(string(line))), ev.ID)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-f.Ok():
	case err := <-f.Err():
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("no ack")
	}
	return ev
}

func msgs(t *testing.T, b *Bus) uint64 {
	t.Helper()
	info, err := b.StreamInfo(ctx(t))
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Msgs
}

// A hub's ANFS sources its leaf's ANFS across the leaf node connection, for the join's space
// only, delivered under the leaf's prefix: each host keeps its own stream (and works alone), the
// hub holds both hosts' events once each, the leaf only its own; a leaf that was down catches up
// when it is back; the leaf's reader reads the hub's stream in the hub's domain with a durable
// consumer on the hub. A source without spaces is not sourced.
func TestLeafSourcing(t *testing.T) {
	lp := testnats.FreePort(t)
	hub := testnats.StartConfig(t, hubConf(lp))
	leaf := testnats.StartConfig(t, leafConf(lp))
	waitFor(t, "the leaf connection", func() bool { return hub.Leaves() == 1 })

	hb := connect(t, hub, "anfsd", "pw")
	lb := connect(t, leaf, "anfsd", "pw")
	set := StreamSettings{MaxAge: time.Hour, MaxBytes: 1 << 20, DupWindow: time.Hour}
	if err := lb.EnsureStream(ctx(t), set); err != nil {
		t.Fatal(err)
	}
	hset := set
	hset.Sources = []string{"mbp2", "nospaces"}
	hset.SourceSpaces = map[string][]string{"mbp2": {"tkj76y3nfx"}}
	if err := hb.EnsureStream(ctx(t), hset); err != nil {
		t.Fatal(err)
	}
	info, err := hb.StreamInfo(ctx(t))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(info.Config.Sources); n != 1 || info.Config.Sources[0].Name != StagingStream("mbp2") || info.Config.Sources[0].External != nil ||
		len(info.Config.Sources[0].SubjectTransforms) != 1 || info.Config.Sources[0].SubjectTransforms[0].Source != "anfs.tkj76y3nfx.>" {
		t.Fatalf("hub's sources: %+v", info.Config.Sources)
	}
	// the staging stream: the leaf's ANFS through its domain, under its deliver prefix
	st, err := hb.js.Stream(ctx(t), StagingStream("mbp2"))
	if err != nil {
		t.Fatal(err)
	}
	si, _ := st.Info(ctx(t))
	if src := si.Config.Sources; len(src) != 1 || src[0].Name != Stream || src[0].External == nil ||
		src[0].External.APIPrefix != "$JS.mbp2.API" || src[0].External.DeliverPrefix != "$JS.S.mbp2" || len(si.Config.Subjects) != 0 {
		t.Fatalf("staging stream: %+v", si.Config)
	}
	if _, err := hb.js.Stream(ctx(t), StagingStream("nospaces")); err == nil {
		t.Error("a source without spaces was staged")
	}

	// one event on each host: the hub gathers both, the leaf keeps its own only (nothing on
	// anfs.> crosses the link by itself)
	publishEvent(t, lb, "mbp2", "r-20261215-1")
	publishEvent(t, hb, "mini", "r-20261215-2")
	waitFor(t, "the leaf's event on the hub", func() bool { return msgs(t, hb) == 2 })
	time.Sleep(500 * time.Millisecond)
	if n := msgs(t, hb); n != 2 {
		t.Errorf("hub: %d messages, want 2 (no event twice)", n)
	}
	if n := msgs(t, lb); n != 1 {
		t.Errorf("leaf: %d messages, want 1 (its own)", n)
	}

	// the leaf is down; its events wait in its own stream; it comes back and the hub catches up
	leaf.Stop()
	waitFor(t, "the link down", func() bool { return hub.Leaves() == 0 })
	leaf.Restart()
	lb2 := connect(t, leaf, "anfsd", "pw")
	publishEvent(t, lb2, "mbp2", "r-20261215-3")
	leaf.Stop()
	publishEvent(t, hb, "mini", "r-20261215-4")
	if n := msgs(t, hb); n != 3 {
		t.Errorf("hub with the leaf down: %d, want 3", n)
	}
	leaf.Restart()
	waitFor(t, "the leaf back", func() bool { return hub.Leaves() == 1 })
	waitFor(t, "the hub caught up", func() bool { return msgs(t, hb) == 4 })

	// a reader on the leaf of the hub's stream, in the hub's domain: every host's events
	lb3 := connect(t, leaf, "anfsd", "pw")
	got := make(chan string, 16)
	cctx := ctx(t)
	cfg := jetstream.ConsumerConfig{Durable: "anfsd-recorder-mbp2-tkj76y3nfx", FilterSubject: "anfs.tkj76y3nfx.>",
		DeliverPolicy: jetstream.DeliverAllPolicy, AckPolicy: jetstream.AckExplicitPolicy}
	go lb3.ConsumeDomain(cctx, "hub", cfg, func(m jetstream.Msg) {
		ev, err := cloudevent.Parse(m.Data())
		if err == nil {
			got <- ev.Subject + "@" + ev.Host
		}
		m.Ack()
	})
	seen := map[string]bool{}
	for len(seen) < 4 {
		select {
		case s := <-got:
			seen[s] = true
		case <-time.After(10 * time.Second):
			t.Fatalf("from the hub's stream on the leaf: %v", seen)
		}
	}
	for _, w := range []string{"r-20261215-1@mbp2", "r-20261215-2@mini", "r-20261215-3@mbp2", "r-20261215-4@mini"} {
		if !seen[w] {
			t.Errorf("not read from the hub: %s (%v)", w, seen)
		}
	}

	// sources the settings no longer name are dropped
	if err := hb.EnsureStream(ctx(t), set); err != nil {
		t.Fatal(err)
	}
	if info, _ := hb.StreamInfo(ctx(t)); len(info.Config.Sources) != 0 {
		t.Errorf("sources kept: %+v", info.Config.Sources)
	}
	if _, err := hb.js.Stream(ctx(t), StagingStream("mbp2")); err == nil {
		t.Error("the staging stream of a source no longer named was kept")
	}
}
