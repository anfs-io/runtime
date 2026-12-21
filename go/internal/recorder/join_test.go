package recorder

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
)

// A device's join as core/nats renders it (lib/anfs.d/nats/bus.sh's anfs_bus_device_perms, from
// dvm's active joins): on the hub the device is an nkey user that only a leaf node connection may
// use, allowed its join's spaces and its own names only: its recorder's consumers (one per space,
// by name and filter), the replies to the hub's API requests of its stream ($JSC.R.<device>: the
// hub's js_api_reply_v2), its source's deliveries ($JS.S.<device>: bus.DeliverPrefix), the flow
// control of its source and its own inboxes; the leaf's remote signs with the seed.
const (
	shared    = "aaaaaaaaa1" // the join's space
	notShared = "bbbbbbbbb2" // a space of the hub's the join does not name
)

func joinHubConf(leafPort int, pub, leaf string, spaces []string) string {
	var pubs, subs []string
	for _, id := range spaces {
		c := SpaceConsumer(leaf, id)
		pubs = append(pubs, `"anfs.`+id+`.>"`,
			`"$JS.hub.API.CONSUMER.CREATE.ANFS.`+c+`.anfs.`+id+`.>"`,
			`"$JS.hub.API.CONSUMER.MSG.NEXT.ANFS.`+c+`"`,
			`"$JS.hub.API.CONSUMER.INFO.ANFS.`+c+`"`,
			`"$JS.ACK.ANFS.`+c+`.>"`)
		subs = append(subs, `"anfs.`+id+`.>"`)
	}
	pubs = append(pubs, `"$JSC.R.`+leaf+`.>"`, `"`+bus.DeliverPrefix(leaf)+`.>"`)
	subs = append(subs, `"$JS.`+leaf+`.API.>"`, `"$JS.FC.ANFS.JS_SRC_*.*"`, `"$JS.FC.`+leaf+`.>"`, `"_INBOX.`+leaf+`.>"`)
	return fmt.Sprintf(`server_name: anfs-hub
jetstream { domain: hub }
authorization { users: [
  {user: "anfsd", password: "pw", allowed_connection_types: ["STANDARD"]}
  {nkey: %q, allowed_connection_types: ["LEAFNODE"], permissions: {
    publish: {allow: [%s]}
    subscribe: {allow: [%s]}
  }}
] }
leafnodes { listen: "127.0.0.1:%d" }
feature_flags { js_api_reply_v2: true }
`, pub, strings.Join(pubs, ", "), strings.Join(subs, ", "), leafPort)
}

func joinLeafConf(leafPort int, seed, leaf string) string {
	return fmt.Sprintf(`server_name: anfs-%s
jetstream { domain: %s }
authorization { users: [ {user: "anfsd", password: "pw"} ] }
leafnodes {
  remotes: [ {
    url: "nats-leaf://127.0.0.1:%d"
    nkey: %q
    deny_imports: ["anfs.>"]
    deny_exports: ["anfs.>"]
  } ]
}
`, leaf, leaf, leafPort, seed)
}

func joinConnect(t *testing.T, s *testnats.Server, inbox string) *bus.Bus {
	t.Helper()
	b, err := bus.Connect(bus.Options{URL: s.URL(), User: "anfsd", Password: "pw", InboxPrefix: inbox,
		ReconnectDelay: func(int) time.Duration { return 100 * time.Millisecond }}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := b.WaitConnected(c); err != nil {
		t.Fatal(err)
	}
	return b
}

func joinEvent(t *testing.T, b *bus.Bus, scope, host, subject string) cloudevent.Event {
	t.Helper()
	line, ev, err := cloudevent.Line(cloudevent.New{Scope: scope, Type: "report.filed", Subject: subject,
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

func streamMsgs(t *testing.T, b *bus.Bus) uint64 {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := b.StreamInfo(c)
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Msgs
}

// The bus filtered by space, both ways (anfs-u8krt): the hub sources only the join's spaces of
// the leaf's stream, the leaf records only the join's spaces of the hub's, and the hub's
// permissions refuse a consumer of anything else, so a space not shared does not pass.
func TestJoinSpaces(t *testing.T) {
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	pub, _ := kp.PublicKey()
	seed, _ := kp.Seed()
	lp := testnats.FreePort(t)
	hub := testnats.StartConfig(t, joinHubConf(lp, pub, "third", []string{shared}))
	leaf := testnats.StartConfig(t, joinLeafConf(lp, string(seed), "third"))
	waitFor(t, "the leaf connection", func() bool { return hub.Leaves() == 1 })

	hb := joinConnect(t, hub, "")
	lb := joinConnect(t, leaf, "_INBOX.third")
	set := bus.StreamSettings{MaxAge: time.Hour, MaxBytes: 1 << 20, DupWindow: time.Hour}
	if err := lb.EnsureStream(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	hset := set
	hset.Sources = []string{"third"}
	hset.SourceSpaces = map[string][]string{"third": {shared}}
	if err := hb.EnsureStream(context.Background(), hset); err != nil {
		t.Fatal(err)
	}

	// each host writes in both spaces: the hub gets the leaf's shared one only
	leafShared := joinEvent(t, lb, shared, "third", "l-1")
	joinEvent(t, lb, notShared, "third", "l-2")
	hubShared := joinEvent(t, hb, shared, "hub", "h-1")
	hubNot := joinEvent(t, hb, notShared, "hub", "h-2")
	waitFor(t, "the leaf's shared event on the hub", func() bool { return streamMsgs(t, hb) == 3 })
	time.Sleep(time.Second)
	if m := streamMsgs(t, hb); m != 3 {
		t.Fatalf("hub: %d, want 3 (its two, the leaf's shared one)", m)
	}

	// the hub's source of the leaf delivers under the leaf's own prefix, the only one the leaf may
	// publish (the shared event above arrived under it)
	hinfo, err := hb.StreamInfo(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if src := hinfo.Config.Sources; len(src) != 1 || src[0].Name != bus.StagingStream("third") {
		t.Errorf("the hub's source of the leaf: %+v", src)
	}

	// the leaf records the hub's shared space only
	dir := t.TempDir()
	r := &Recorder{Events: dir, Logf: t.Logf}
	cctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.RunJoin(cctx, lb, "hub", "third", []string{shared})
	month := hubShared.Month()
	got := func() string { return read(t, filepath.Join(dir, shared, month+".bus.jsonl")) }
	waitFor(t, "the hub's shared event on the leaf", func() bool { return strings.Contains(got(), hubShared.ID) })
	time.Sleep(500 * time.Millisecond)
	// the leaf's own shared event comes back from the hub (sourced): recorded here, as no spool
	// holds it in this test; with the spool it is found by id and skipped
	waitFor(t, "the leaf's own shared event back", func() bool { return strings.Contains(got(), leafShared.ID) })
	if s := read(t, filepath.Join(dir, notShared, hubNot.Month()+".bus.jsonl")); s != "" {
		t.Errorf("a space not shared was recorded: %s", s)
	}

	// the hub refuses a consumer of a space not shared, or of everything, and one by another name
	nc, err := nats.Connect(leaf.URL(), nats.UserInfo("anfsd", "pw"), nats.CustomInboxPrefix("_INBOX.third"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.NewWithDomain(nc, "hub")
	if err != nil {
		t.Fatal(err)
	}
	// the same connection may make the join's own consumer (so the refusals below are the hub's)
	ok, cancelOK := context.WithTimeout(context.Background(), 5*time.Second)
	if _, err := js.CreateOrUpdateConsumer(ok, bus.Stream, SpaceConfig("third", shared)); err != nil {
		t.Errorf("the join's own consumer: %v", err)
	}
	cancelOK()
	for _, cfg := range []jetstream.ConsumerConfig{
		{Durable: SpaceConsumer("third", notShared), FilterSubject: "anfs." + notShared + ".>"},
		{Durable: SpaceConsumer("third", shared), FilterSubject: "anfs." + notShared + ".>"},
		{Durable: "anfsd-recorder-third", FilterSubject: "anfs.>"},
	} {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := js.CreateOrUpdateConsumer(c, bus.Stream, cfg)
		cancel()
		if err == nil {
			t.Errorf("the hub made the consumer %s (%s) for the leaf", cfg.Durable, cfg.FilterSubject)
		}
	}
	// the leaf cannot touch the hub's stream
	c2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if err := js.DeleteStream(c2, bus.Stream); err == nil {
		t.Error("the leaf deleted the hub's stream")
	}
	if m := streamMsgs(t, hb); m != 3 {
		t.Errorf("hub after the refusals: %d, want 3", m)
	}
}
