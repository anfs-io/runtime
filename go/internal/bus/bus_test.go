package bus

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/testnats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return c
}

func TestBackoff(t *testing.T) {
	want := []time.Duration{time.Second, 2 * time.Second, 5 * time.Second, 10 * time.Second, 30 * time.Second, 30 * time.Second}
	for i, w := range want {
		if got := Backoff(i + 1); got != w {
			t.Errorf("attempt %d: %v", i+1, got)
		}
	}
}

func connect(t *testing.T, s *testnats.Server, user, pw string) *Bus {
	t.Helper()
	b, err := Connect(Options{URL: s.URL(), User: user, Password: pw, ReconnectDelay: func(int) time.Duration { return 100 * time.Millisecond }}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	if err := b.WaitConnected(ctx(t)); err != nil {
		t.Fatal(err)
	}
	return b
}

// ANFS is created with the settings, and its limits are updated when they change
func TestEnsureStream(t *testing.T) {
	s := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	b := connect(t, s, "anfsd", "pw")
	if !b.NeedsEnsure() {
		t.Fatal("a new connection needs the stream made sure of")
	}
	set := StreamSettings{MaxAge: time.Hour, MaxBytes: 1 << 20, DupWindow: 10 * time.Minute}
	if err := b.EnsureStream(ctx(t), set); err != nil {
		t.Fatal(err)
	}
	if b.NeedsEnsure() {
		t.Error("still needs it")
	}
	info, err := b.StreamInfo(ctx(t))
	if err != nil {
		t.Fatal(err)
	}
	c := info.Config
	if c.Name != "ANFS" || len(c.Subjects) != 1 || c.Subjects[0] != "anfs.>" || c.Storage != jetstream.FileStorage ||
		c.Retention != jetstream.LimitsPolicy || c.Discard != jetstream.DiscardOld || c.MaxAge != time.Hour ||
		c.MaxBytes != 1<<20 || c.Duplicates != 10*time.Minute || c.MaxMsgSize != 4095+107 {
		t.Fatalf("config %+v", c)
	}
	set.MaxAge, set.MaxBytes = 2*time.Hour, 2<<20
	if err := b.EnsureStream(ctx(t), set); err != nil {
		t.Fatal(err)
	}
	info, _ = b.StreamInfo(ctx(t))
	if info.Config.MaxAge != 2*time.Hour || info.Config.MaxBytes != 2<<20 {
		t.Errorf("not updated: %+v", info.Config)
	}
}

// Another stream holding anfs.> is reported by name, and ANFS is not made
func TestForeignStream(t *testing.T) {
	s := testnats.Start(t, nil)
	b := connect(t, s, "", "")
	if _, err := b.JetStream().CreateStream(ctx(t), jetstream.StreamConfig{Name: "OTHER", Subjects: []string{"anfs.machine.>"}}); err != nil {
		t.Fatal(err)
	}
	err := b.EnsureStream(ctx(t), StreamSettings{MaxAge: time.Hour, MaxBytes: 1 << 20, DupWindow: time.Minute})
	if !errors.Is(err, ErrForeignStream) || err.Error() != "another stream holds anfs.>: OTHER (remove it, or give it other subjects)" {
		t.Fatalf("err %v", err)
	}
	if _, err := b.StreamInfo(ctx(t)); err == nil {
		t.Error("ANFS was made")
	}
}

// A publish carries Nats-Msg-Id and the CloudEvents content type; the same id twice is stored once
func TestPublishDedup(t *testing.T) {
	s := testnats.Start(t, nil)
	b := connect(t, s, "", "")
	if err := b.EnsureStream(ctx(t), StreamSettings{MaxAge: time.Hour, MaxBytes: 1 << 20, DupWindow: time.Hour}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		f, err := b.Publish("anfs.machine.anfs.x.y", []byte(`{"a":1}`), "id-1")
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
	}
	info, _ := b.StreamInfo(ctx(t))
	if info.State.Msgs != 1 {
		t.Fatalf("%d messages", info.State.Msgs)
	}
	st, _ := b.JetStream().Stream(ctx(t), "ANFS")
	m, err := st.GetMsg(ctx(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	if m.Header.Get(nats.MsgIdHdr) != "id-1" || m.Header.Get("Content-Type") != "application/cloudevents+json" || m.Subject != "anfs.machine.anfs.x.y" {
		t.Errorf("message %+v", m)
	}
}

// NATS down at the start: Connect returns, WaitConnected blocks until it is up
func TestConnectLater(t *testing.T) {
	s := testnats.Start(t, nil)
	s.Stop()
	b, err := Connect(Options{URL: s.URL(), ReconnectDelay: func(int) time.Duration { return 100 * time.Millisecond }}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if b.Connected() {
		t.Fatal("connected to nothing")
	}
	short, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := b.WaitConnected(short); err == nil {
		t.Fatal("WaitConnected returned with NATS down")
	}
	s.Restart()
	if err := b.WaitConnected(ctx(t)); err != nil {
		t.Fatal(err)
	}
}

// A wrong password never connects
func TestAuth(t *testing.T) {
	s := testnats.Start(t, testnats.Users{"anfsd": "right"})
	b, err := Connect(Options{URL: s.URL(), User: "anfsd", Password: "wrong", ReconnectDelay: func(int) time.Duration { return 100 * time.Millisecond }}, func(string, ...any) {})
	if err != nil {
		return
	}
	defer b.Close()
	short, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if b.WaitConnected(short) == nil {
		t.Fatal("connected with a wrong password")
	}
}

// The stream refuses a body over 4095 bytes (a line of 4097 with its newline) published with the
// two headers every publish carries, and takes one of 4095: NATS counts the headers
func TestMaxMsgSize(t *testing.T) {
	s := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	b := connect(t, s, "anfsd", "pw")
	if err := b.EnsureStream(ctx(t), StreamSettings{MaxAge: time.Hour, MaxBytes: 1 << 20, DupWindow: time.Minute}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		n  int
		ok bool
	}{{4095, true}, {4096, false}} {
		f, err := b.Publish("anfs.machine.anfs.x.y", bytes.Repeat([]byte("x"), c.n), fmt.Sprintf("01a16d78-ab3d-7aed-a913-%012d", c.n))
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-f.Ok():
			if !c.ok {
				t.Errorf("%d bytes stored", c.n)
			}
		case err := <-f.Err():
			if c.ok || !strings.Contains(err.Error(), "message size exceeds maximum") {
				t.Errorf("%d bytes: %v", c.n, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no ack")
		}
	}
}

// A layer's publisher user, as core/nats renders it (testdata/core-nats-users.conf): cnfs stores
// on its own subjects (anfs.<scope>.cnfs.>), is refused anfs's and another layer's, and stream
// management; it makes and reads its own consumer
func TestLayerUser(t *testing.T) {
	conf, err := os.ReadFile("testdata/core-nats-users.conf")
	if err != nil {
		t.Fatal(err)
	}
	s := testnats.StartConfig(t, string(conf))
	a := connect(t, s, "anfsd", "anfsdpw")
	if err := a.EnsureStream(ctx(t), StreamSettings{MaxAge: time.Hour, MaxBytes: 1 << 20, DupWindow: time.Minute}); err != nil {
		t.Fatal(err)
	}
	nc, err := nats.Connect(s.URL(), nats.UserInfo("cnfs", "cnfspw"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, _ := jetstream.New(nc)
	pub := func(subject string) error {
		c, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := js.Publish(c, subject, []byte(`{}`))
		return err
	}
	if err := pub("anfs.m2vq7cfr4k.cnfs.partitia.report.filed"); err != nil {
		t.Errorf("its own subject: %v", err)
	}
	if err := pub("anfs.machine.cnfs.appwork.worker.started"); err != nil {
		t.Errorf("its own subject on the host: %v", err)
	}
	for _, subj := range []string{"anfs.m2vq7cfr4k.anfs.report.created", "anfs.q7mwx4ne2r.lgat.escrow.payment.settled", "anfs.m2vq7cfr4k.report.created"} {
		if err := pub(subj); err == nil {
			t.Errorf("%s: stored", subj)
		}
	}
	c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := js.DeleteStream(c, Stream); err == nil {
		t.Error("cnfs deleted the stream")
	}
	c2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	cons, err := js.CreateOrUpdateConsumer(c2, Stream, jetstream.ConsumerConfig{Durable: "cnfs-test", FilterSubject: "anfs.*.cnfs.>", AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy})
	if err != nil {
		t.Fatalf("its own consumer: %v", err)
	}
	batch, err := cons.Fetch(2, jetstream.FetchMaxWait(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for m := range batch.Messages() {
		m.Ack()
		n++
	}
	if n != 2 {
		t.Errorf("read %d of its 2", n)
	}
	info, _ := a.StreamInfo(ctx(t))
	if info.State.Msgs != 2 {
		t.Errorf("%d messages in the stream", info.State.Msgs)
	}
}
