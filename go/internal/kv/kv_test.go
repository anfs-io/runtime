package kv

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/testnats"
)

type rig struct {
	t       *testing.T
	srv     *testnats.Server
	b       *bus.Bus
	v       *View
	changes atomic.Int32
	cancel  context.CancelFunc
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{t: t, srv: testnats.Start(t, nil)}
	b, err := bus.Connect(bus.Options{URL: r.srv.URL(), ReconnectDelay: func(int) time.Duration { return 50 * time.Millisecond }}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	r.b = b
	t.Cleanup(b.Close)
	r.v = &View{Bus: b, Logf: t.Logf, Rescan: 100 * time.Millisecond, OnChange: func() { r.changes.Add(1) }}
	return r
}

func (r *rig) run() {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	done := make(chan struct{})
	go func() { r.v.Run(ctx); close(done) }()
	r.t.Cleanup(func() { cancel(); <-done })
}

// put writes key in bucket as its owner would (agm's kv.sh)
func (r *rig) put(bucket, key string, v any) {
	r.t.Helper()
	ctx := context.Background()
	kv, err := r.b.JetStream().CreateOrUpdateKeyValue(ctx, Config(bucket))
	if err != nil {
		r.t.Fatal(err)
	}
	b, ok := v.([]byte)
	if !ok {
		b, _ = json.Marshal(v)
	}
	if _, err := kv.Put(ctx, key, b); err != nil {
		r.t.Fatal(err)
	}
}

// eventually: Paused() satisfies ok within 5 s
func (r *rig) eventually(what string, ok func(string) bool) string {
	r.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		p := r.v.Paused()
		if ok(p) {
			return p
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("%s: Paused() = %q", what, p)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func at(d time.Duration) string { return time.Now().UTC().Add(d).Format(time.RFC3339) }

func TestFailsClosedBeforeItReadsAndWithNoKey(t *testing.T) {
	r := newRig(t)
	// not run yet: nothing read
	if p := r.v.Paused(); !strings.Contains(p, "dispatch fails closed") {
		t.Fatalf("before Run: %q", p)
	}
	r.run()
	// no bucket at all, then a bucket with other keys only: no pause key anywhere
	r.eventually("no bucket", func(p string) bool { return strings.HasPrefix(p, "no dispatch.pause on the bus") })
	r.put("ppm", "handler.anfs.cxm", map[string]any{"schedule": []any{}})
	time.Sleep(300 * time.Millisecond)
	r.eventually("no pause key", func(p string) bool { return strings.HasPrefix(p, "no dispatch.pause on the bus") })
	if got := r.v.Prefix("handler."); len(got) != 1 || got[0].Bucket != "ppm" || got[0].Key != "handler.anfs.cxm" {
		t.Errorf("Prefix: %+v", got)
	}
}

func TestNewestPauseHolds(t *testing.T) {
	r := newRig(t)
	r.put("agm", PauseKey, Pause{Paused: false, Since: at(-time.Hour), By: "shell:t"})
	r.run()
	r.eventually("resumed", func(p string) bool { return p == "" })
	n := r.changes.Load()
	// the breaker (anfsd's own bucket), newer: paused
	if err := r.v.Pause("anfsd", "breaker: 3 runs failed in a row"); err != nil {
		t.Fatal(err)
	}
	p := r.eventually("breaker", func(p string) bool { return p != "" })
	if !strings.Contains(p, "by anfsd: breaker: 3 runs failed in a row") {
		t.Errorf("breaker: %q", p)
	}
	if r.changes.Load() == n {
		t.Error("no OnChange for the breaker's pause")
	}
	// agm dispatch resume, newer still: running again; anfsd's own pause stays as it was, superseded
	r.put("agm", PauseKey, Pause{Paused: false, Since: at(time.Minute), By: "shell:t"})
	r.eventually("resumed after the breaker", func(p string) bool { return p == "" })
	if es := r.v.Get(PauseKey); len(es) != 2 || es[0].Bucket != "agm" || es[1].Bucket != Own {
		t.Errorf("Get: %+v", es)
	}
	// a pause by the person, newer: paused, its line
	r.put("agm", PauseKey, Pause{Paused: true, Since: at(2 * time.Minute), By: "shell:t", Reason: "looking at the spend"})
	p = r.eventually("paused", func(p string) bool { return p != "" })
	if want := "since " + at(2*time.Minute) + " by shell:t: looking at the spend"; p != want {
		t.Errorf("paused %q, want %q", p, want)
	}
}

func TestATiePausesAndABadValueFailsClosed(t *testing.T) {
	es := []Entry{
		{Bucket: "agm", Value: []byte(`{"paused":false,"since":"2026-12-24T01:00:00Z","by":"shell:t"}`)},
		{Bucket: "anfsd", Value: []byte(`{"paused":true,"since":"2026-12-24T01:00:00Z","by":"anfsd","reason":"breaker"}`)},
	}
	p, b, err := Newest(es)
	if err != nil || !p.Paused || b != "anfsd" {
		t.Errorf("tie: %+v %s %v", p, b, err)
	}
	es[1], es[0] = es[0], es[1]
	if p, _, _ := Newest(es); !p.Paused {
		t.Errorf("tie, the other order: %+v", p)
	}
	r := newRig(t)
	r.put("agm", PauseKey, []byte(`{"paused":false,"since":"yesterday","by":"shell:t"}`))
	r.run()
	p2 := r.eventually("bad since", func(p string) bool {
		return p != "" && !strings.Contains(p, "not read yet") && !strings.Contains(p, "not reachable")
	})
	if !strings.Contains(p2, "agm's dispatch.pause cannot be read") || !strings.HasSuffix(p2, "dispatch fails closed") {
		t.Errorf("bad value: %q", p2)
	}
}

// NATS away: fail closed; back: the state read again, what changed meanwhile included
func TestNATSAwayFailsClosed(t *testing.T) {
	r := newRig(t)
	r.put("agm", PauseKey, Pause{Paused: false, Since: at(-time.Hour), By: "shell:t"})
	r.run()
	r.eventually("resumed", func(p string) bool { return p == "" })
	r.srv.Stop()
	r.eventually("NATS away", func(p string) bool { return strings.Contains(p, "NATS is not reachable") })
	r.srv.Restart()
	r.eventually("NATS back", func(p string) bool { return p == "" })
	r.put("agm", PauseKey, Pause{Paused: true, Since: at(0), By: "shell:t", Reason: "x"})
	r.eventually("paused after the reconnect", func(p string) bool { return strings.HasSuffix(p, "by shell:t: x") })
}

func TestFromFlag(t *testing.T) {
	p := FromFlag("since 2026-12-23T16:49:54Z by shell:robertroach: the person's pause since 2026-12-16, restored")
	if !p.Paused || p.Since != "2026-12-23T16:49:54Z" || p.By != "shell:robertroach" || p.Reason != "the person's pause since 2026-12-16, restored" {
		t.Errorf("%+v", p)
	}
	q := FromFlag("paused by hand")
	if !q.Paused || q.By != "anfsd-migrate" || q.Reason != "paused by hand" {
		t.Errorf("%+v", q)
	}
	if _, _, err := ParsePause(mustJSON(p)); err != nil {
		t.Error(err)
	}
}

func mustJSON(v any) []byte { b, _ := json.Marshal(v); return b }

// Read: every bucket's keys as they are now, a deleted key gone; Lookup the first bucket's by name;
// WaitReady returns once the view has read every bucket, at once when it has
func TestReadSnapshotAndWaitReady(t *testing.T) {
	r := newRig(t)
	r.put("agm", "routes.h.abcde23456", []byte(`{"id":"abcde23456"}`))
	r.put("agm", "gone", []byte(`x`))
	r.put("wsm", "routes.h.abcde23456", []byte(`{"id":"other"}`))
	kv, _ := r.b.JetStream().KeyValue(context.Background(), "agm")
	kv.Delete(context.Background(), "gone")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := Read(ctx, r.b.JetStream())
	if err != nil {
		t.Fatal(err)
	}
	if es := s.Get("routes.h.abcde23456"); len(es) != 2 || es[0].Bucket != "agm" || es[1].Bucket != "wsm" {
		t.Errorf("get: %+v", es)
	}
	if v, ok := Lookup(s)("routes.h.abcde23456"); !ok || string(v) != `{"id":"abcde23456"}` {
		t.Errorf("lookup: %s %t", v, ok)
	}
	if _, ok := Lookup(s)("gone"); ok || len(s.Prefix("routes.")) != 2 {
		t.Errorf("a deleted key, or the prefix: %+v", s.Prefix(""))
	}
	r.run()
	if !r.v.WaitReady(ctx) {
		t.Fatal("not ready")
	}
	if !r.v.WaitReady(ctx) {
		t.Fatal("not ready the second time")
	}
	if v, ok := Lookup(r.v)("routes.h.abcde23456"); !ok || string(v) != `{"id":"abcde23456"}` {
		t.Errorf("the view's lookup: %s %t", v, ok)
	}
	done, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stop()
	away := &View{Bus: r.b}
	if away.WaitReady(done) {
		t.Error("a view never run is ready")
	}
}
