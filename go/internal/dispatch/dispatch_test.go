package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
	"github.com/anfs-io/runtime/go/internal/testfake"
	"github.com/anfs-io/runtime/go/internal/testnats"
)

const sid = "abcde23456"

const spaceYML = `id: abcde23456
agm:
  coordinator: {harness: claude, concurrency: 1, queue: 1}
  routes:
    - name: fix-core-report
      on: {type: report.created, data: {to: file, package: "core/*"}}
      wake: coordinator
      job: {name: "fix-{{subject}}", repos: [core]}
      prompt: "Fix {{subject}}: {{data.title}} ({{job}})"
      rate: 2/h
      stale: 1h
    - name: off
      enabled: false
      on: {type: report.created}
      wake: coordinator
      prompt: x
    - name: bad
      on: {type: run.failed}
      wake: coordinator
      prompt: x
anfsd:
`

type rig struct {
	d    *Dispatcher
	sup  *supervise.Supervisor
	f    *testfake.Fakes
	now  time.Time
	logs []string
}

func newRig(t *testing.T, yml string) *rig {
	f := testfake.New(t)
	dir := t.TempDir()
	env := space.Env{Home: f.Home, LookPath: f.LookPath}
	r := &rig{f: f, now: time.Date(2026, 10, 23, 18, 0, 0, 0, time.UTC)}
	sp := space.Parse([]byte(yml), "anfs-dev", dir, env)
	r.sup = &supervise.Supervisor{Store: supervise.Store{Dir: filepath.Join(dir, "runs")}, Events: filepath.Join(dir, "events"), MaxRuns: 2}
	if err := r.sup.Open(); err != nil {
		t.Fatal(err)
	}
	r.d = &Dispatcher{Sup: r.sup, Now: func() time.Time { return r.now },
		Load: func(context.Context) ([]*space.Space, error) { return []*space.Space{sp}, nil },
		Logf: func(f string, a ...any) { r.logs = append(r.logs, f) }}
	if err := r.d.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	return r
}

func event(t *testing.T, scope, typ, subject, actor string, at time.Time, data map[string]string) []byte {
	t.Helper()
	l, _, err := cloudevent.Line(cloudevent.New{Scope: scope, Type: typ, Subject: subject, Actor: actor, Data: data}, at)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func filed(t *testing.T, r *rig, subject, actor string, age time.Duration) []byte {
	return event(t, sid, "report.created", subject, actor, r.now.Add(-age), map[string]string{"to": "file", "package": "core/pcm", "title": "It broke"})
}

func actions(ds []Decision) string {
	var s []string
	for _, d := range ds {
		a := d.Route.Name + ":" + d.Action
		if d.Reason != "" {
			a += "(" + d.Reason + ")"
		}
		s = append(s, a)
	}
	return strings.Join(s, " ")
}

func TestLoadAndFilters(t *testing.T) {
	r := newRig(t, spaceYML)
	if rules := r.d.Routes(); len(rules) != 1 || rules[0].Name != "fix-core-report" {
		t.Fatalf("loaded %v", rules)
	}
	if got := strings.Join(r.d.Filters(), " "); got != "anfs.abcde23456.anfs.report.created anfs.machine.anfs.source.updated" {
		t.Errorf("filters %s", got)
	}
	for _, c := range []struct{ in, want []string }{
		{[]string{"anfs.a.anfs.report.created", "anfs.a.anfs.report.>"}, []string{"anfs.a.anfs.report.>"}},
		{[]string{"anfs.a.anfs.report.created", "anfs.a.anfs.report.created"}, []string{"anfs.a.anfs.report.created"}},
		{[]string{"anfs.*.anfs.report.created", "anfs.a.>"}, []string{"anfs.>"}},
		{[]string{"anfs.a.anfs.x.y", "anfs.b.anfs.x.y"}, []string{"anfs.a.anfs.x.y", "anfs.b.anfs.x.y"}},
		{[]string{"anfs.*.anfs.x.y", "anfs.b.anfs.x.y"}, []string{"anfs.*.anfs.x.y"}},
		{[]string{"anfs.a.anfs.report.created", "anfs.a.cnfs.>"}, []string{"anfs.a.anfs.report.created", "anfs.a.cnfs.>"}},
		{[]string{"anfs.a.cnfs.>", "anfs.a.cnfs.partitia.report.filed"}, []string{"anfs.a.cnfs.>"}},
		{[]string{"anfs.*.cnfs.x.y", "anfs.a.>"}, []string{"anfs.>"}},
	} {
		var rules []*space.Route
		for _, s := range c.in {
			parts := strings.SplitN(s, ".", 3)
			ru := &space.Route{Space: &space.Space{ID: parts[1]}, On: space.On{Type: strings.ReplaceAll(strings.TrimPrefix(parts[2], "anfs."), ">", "*")}}
			if parts[1] == "*" {
				ru.Space.ID, ru.On.Space = "zzzzz23456", "lgat/"
			}
			rules = append(rules, ru)
		}
		got := Filters(rules)
		want := append(append([]string{}, c.want...), SourceUpdated)
		if c.want[0] == "anfs.>" {
			want = c.want
		}
		if strings.Join(got, " ") != strings.Join(sortedCopy(want), " ") {
			t.Errorf("%v: %v, want %v", c.in, got, want)
		}
	}
}

// a Load that fails keeps the last routes; wsm's projection missing (anfs-1e99h Q13) loads none,
// the last ones neither (failing closed)
func TestLoadFailsClosed(t *testing.T) {
	r := newRig(t, spaceYML)
	r.d.Load = func(context.Context) ([]*space.Space, error) {
		return nil, errors.New("the bus's state is not read yet")
	}
	if err := r.d.Reload(context.Background()); err == nil || len(r.d.Routes()) != 1 {
		t.Fatalf("%v %d", err, len(r.d.Routes()))
	}
	r.d.Load = func(context.Context) ([]*space.Space, error) {
		return nil, fmt.Errorf("%w (spaces.h1): no space loads", space.ErrSpacesMissing)
	}
	if err := r.d.Reload(context.Background()); err != nil || len(r.d.Routes()) != 0 || !strings.Contains(strings.Join(r.logs, "\n"), "no space loaded: %v") {
		t.Errorf("%v %d %q", err, len(r.d.Routes()), r.logs)
	}
}

func sortedCopy(s []string) []string {
	c := append([]string{}, s...)
	for i := range c {
		for j := i + 1; j < len(c); j++ {
			if c[j] < c[i] {
				c[i], c[j] = c[j], c[i]
			}
		}
	}
	return c
}

func TestSubmitOncePerEvent(t *testing.T) {
	r := newRig(t, spaceYML)
	l := filed(t, r, "r-20261023-4", "shell:me", time.Minute)
	ds, err := r.d.Handle(l)
	if err != nil || actions(ds) != "fix-core-report:submitted" {
		t.Fatalf("%v %s", err, actions(ds))
	}
	rec := ds[0].Record
	if rec.Job != "fix-r-20261023-4" || rec.Repos[0] != "core" || rec.Space != "anfs-dev" || rec.Harness != "claude" {
		t.Errorf("%+v", rec)
	}
	if b, _ := os.ReadFile(filepath.Join(r.sup.Store.RunDir(rec.ID), "prompt.md")); string(b) != "Fix r-20261023-4: It broke (fix-r-20261023-4)" {
		t.Errorf("prompt %q", b)
	}
	// delivered twice: the record is found, nothing new
	ds, err = r.d.Handle(l)
	if err != nil || len(ds) != 0 {
		t.Errorf("redelivery: %v %s", err, actions(ds))
	}
	recs, _ := r.sup.Store.All()
	if len(recs) != 1 {
		t.Errorf("%d records", len(recs))
	}
	// not matching: another package, another type, another space
	for _, l := range [][]byte{
		event(t, sid, "report.created", "r-x", "shell:me", r.now, map[string]string{"to": "file", "package": "stack/go"}),
		event(t, sid, "report.closed", "r-x", "shell:me", r.now, map[string]string{"to": "file", "package": "core/pcm"}),
		event(t, "zzzzz23456", "report.created", "r-x", "shell:me", r.now, map[string]string{"to": "file", "package": "core/pcm"}),
	} {
		if ds, _ := r.d.Handle(l); len(ds) != 0 {
			t.Errorf("matched: %s", actions(ds))
		}
	}
	if _, err := r.d.Handle([]byte("not an event")); err == nil {
		t.Error("not an event: no error")
	}
}

func TestGuards(t *testing.T) {
	r := newRig(t, strings.Replace(spaceYML, "      stale: 1h\n", "      stale: 1h\n      overflow: reject\n", 1))
	// stale
	ds, _ := r.d.Handle(filed(t, r, "r-1", "shell:me", 2*time.Hour))
	if actions(ds) != "fix-core-report:rejected(stale)" {
		t.Errorf("stale: %s", actions(ds))
	}
	// queue under overflow: reject: concurrency 1 and queue 1, no run started (the supervisor is
	// only open): the first waits, the second is beyond the queue
	ds, _ = r.d.Handle(filed(t, r, "r-2", "shell:me", 0))
	first := ds[0].Record
	l3 := filed(t, r, "r-3", "shell:me", 0)
	ds2, _ := r.d.Handle(l3)
	if actions(ds) != "fix-core-report:submitted" || actions(ds2) != "fix-core-report:rejected(queue)" {
		t.Errorf("queue: %s / %s", actions(ds), actions(ds2))
	}
	// rejected for the queue: seen (a redelivery gives no second run.rejected), not handled
	ev3, _ := cloudevent.Parse(l3)
	if ds, _ := r.d.Handle(l3); len(ds) != 0 || !r.sup.Seen(sid, "fix-core-report", ev3.ID) || r.sup.Handled(sid, "fix-core-report", ev3.ID) {
		t.Errorf("redelivery of a rejection: %s", actions(ds))
	}
	// loop: an event from a run of this rule
	ds, _ = r.d.Handle(filed(t, r, "r-4", "claude:"+first.Last8(), 0))
	if actions(ds) != "fix-core-report:rejected(loop)" {
		t.Errorf("loop: %s", actions(ds))
	}
	// loop through actorrun (02d): the run's line, stamped by anfsd, says another actor: still a loop
	stamped, _, err := cloudevent.StampLine(filed(t, r, "r-5", "shell:person", 0),
		cloudevent.Stamp{Actor: "shell:person", ActorSpace: sid, ActorRun: first.ID})
	if err != nil {
		t.Fatal(err)
	}
	ds, _ = r.d.Handle(stamped)
	if actions(ds) != "fix-core-report:rejected(loop)" {
		t.Errorf("loop by actorrun: %s", actions(ds))
	}
	// rate under overflow: reject: 2/h, two queued; the third is rejected
	r2 := newRig(t, strings.Replace(strings.Replace(spaceYML, "queue: 1", "queue: 5", 1), "      stale: 1h\n", "      stale: 1h\n      overflow: reject\n", 1))
	for i, want := range []string{"submitted", "submitted", "rejected(rate)"} {
		ds, _ := r2.d.Handle(filed(t, r2, "r-"+string(rune('a'+i)), "shell:me", 0))
		if actions(ds) != "fix-core-report:"+want {
			t.Errorf("rate %d: %s", i, actions(ds))
		}
	}
	// every rejection is a record and a run.rejected
	recs, _ := r.sup.Store.All()
	rej := 0
	for _, rc := range recs {
		if rc.State == supervise.Rejected {
			rej++
		}
	}
	if rej != 4 {
		t.Errorf("%d rejected records", rej)
	}
}

// overflow: delay (the default): a full queue or a spent rate holds the run, up to hold:; a rule
// that holds runs holds the next one too; a loop is never held
func TestHold(t *testing.T) {
	r := newRig(t, strings.Replace(spaceYML, "      stale: 1h\n", "      stale: 1h\n      hold: 2\n", 1))
	ds, _ := r.d.Handle(filed(t, r, "r-1", "shell:me", 0))
	first := ds[0].Record
	var got []string
	for _, s := range []string{"r-2", "r-3", "r-4"} {
		ds, _ := r.d.Handle(filed(t, r, s, "shell:me", 0))
		got = append(got, actions(ds)+" "+ds[0].Detail)
	}
	want := []string{
		"fix-core-report:held(queue) anfs-dev's queue is full (queue: 1)",
		"fix-core-report:held(queue) anfs-dev's queue is full (queue: 1)",
		"fix-core-report:rejected(queue) hold: 2 full (anfs-dev's queue is full (queue: 1))",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("got:\n%s", strings.Join(got, "\n"))
	}
	if n, why := r.sup.Held(sid, "fix-core-report"); n != 2 || why != "queue" {
		t.Errorf("held %d %s", n, why)
	}
	// a loop is rejected, not held
	ds, _ = r.d.Handle(filed(t, r, "r-5", "claude:"+first.Last8(), 0))
	if actions(ds) != "fix-core-report:rejected(loop)" {
		t.Errorf("loop: %s", actions(ds))
	}
	// the records: two held (submitted + held), run.submitted with held and detail
	recs, _ := r.sup.Store.All()
	h := 0
	for _, rc := range recs {
		if rc.State == supervise.Submitted && rc.Held == "queue" && rc.HeldSince != "" && rc.Queued == "" {
			h++
		}
	}
	if h != 2 {
		t.Errorf("%d held records", h)
	}
	b, _ := os.ReadFile(filepath.Join(r.sup.Events, sid, time.Now().UTC().Format("2006-01")+".jsonl"))
	if !strings.Contains(string(b), `"detail":"anfs-dev's queue is full (queue: 1)","event":`) || !strings.Contains(string(b), `"held":"queue"`) {
		t.Errorf("run.submitted:\n%s", b)
	}
	// rate: 2/h with a roomy queue: the third is held for the rate, the fourth behind it
	r2 := newRig(t, strings.Replace(spaceYML, "queue: 1", "queue: 5", 1))
	got = nil
	for i := 0; i < 4; i++ {
		ds, _ := r2.d.Handle(filed(t, r2, "r-"+string(rune('a'+i)), "shell:me", 0))
		got = append(got, actions(ds))
	}
	if strings.Join(got, " ") != "fix-core-report:submitted fix-core-report:submitted fix-core-report:held(rate) fix-core-report:held(rate)" {
		t.Errorf("rate: %v", got)
	}
}

func TestDecideDry(t *testing.T) {
	r := newRig(t, spaceYML)
	sp := r.d.spaces[0]
	ev, _ := cloudevent.Parse(filed(t, r, "r-9", "shell:me", 0))
	var off *space.Route
	for _, ru := range sp.Routes {
		if ru.Name == "off" {
			off = ru
		}
	}
	if d := r.d.Decide(off, ev, nil, true); !d.Match || d.Action != "disabled" {
		t.Errorf("%+v", d)
	}
	ev2, _ := cloudevent.Parse(event(t, sid, "report.created", "r-9", "shell:me", r.now, map[string]string{"to": "file", "package": "stack/go"}))
	if d := r.d.Decide(sp.Routes[0], ev2, nil, true); d.Match || d.Matched != "data.package: stack/go is not core/*" {
		t.Errorf("%+v", d)
	}
	if recs, _ := r.sup.Store.All(); len(recs) != 0 {
		t.Errorf("Decide wrote %d records", len(recs))
	}
	// the trigger's trace context is the run's (anfs-f03d: TRACEPARENT)
	ev.TraceParent, ev.TraceState = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "anfs=1"
	if d := r.d.Decide(sp.Routes[0], ev, nil, true); d.Record == nil || d.Record.TraceParent != ev.TraceParent || d.Record.TraceState != "anfs=1" {
		t.Errorf("%+v", d.Record)
	}
}

// a rule this machine lacks a program for (agm, for a job:, here) is unavailable: not loaded, counted and
// logged apart from invalid ones, and anfsd match still says what it would do (anfs-f03d)
func TestUnavailableRule(t *testing.T) {
	f := testfake.New(t)
	os.Remove(filepath.Join(f.Bin, "agm"))
	dir := t.TempDir()
	sp := space.Parse([]byte(spaceYML), "anfs-dev", dir, space.Env{Home: f.Home, LookPath: f.LookPath})
	sup := &supervise.Supervisor{Store: supervise.Store{Dir: filepath.Join(dir, "runs")}, MaxRuns: 2}
	if err := sup.Open(); err != nil {
		t.Fatal(err)
	}
	var logs []string
	d := &Dispatcher{Sup: sup, Load: func(context.Context) ([]*space.Space, error) { return []*space.Space{sp}, nil },
		Logf: func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) }}
	d.Reload(context.Background())
	all := strings.Join(logs, "\n")
	if !strings.Contains(all, "rule anfs-dev/fix-core-report unavailable here, not loaded: job: needs agm job") || !strings.Contains(all, " unavailable, ") {
		t.Errorf("%s", all)
	}
	for _, ru := range d.Routes() {
		if ru.Name == "fix-core-report" {
			t.Errorf("loaded")
		}
	}
	ev, _ := cloudevent.Parse(event(t, sid, "report.created", "r-9", "shell:me", time.Now(), map[string]string{"to": "file", "package": "core/pcm"}))
	if dec := d.Decide(sp.Routes[0], ev, nil, true); dec.Action != space.StatusUnavailable {
		t.Errorf("%+v", dec)
	}
}

// The consumer on a real JetStream: its filter subjects, an event published is a run submitted
// once, and a source.updated reads the rules again
func TestConsumer(t *testing.T) {
	srv := testnats.Start(t, nil)
	b, err := bus.Connect(bus.Options{URL: srv.URL()}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := b.EnsureStream(ctx, bus.StreamSettings{MaxAge: time.Hour, MaxBytes: 1 << 20, DupWindow: time.Minute}); err != nil {
		t.Fatal(err)
	}
	r := newRig(t, spaceYML)
	r.now = time.Now()
	var loads atomic.Int32
	inner := r.d.Load
	r.d.Load = func(c context.Context) ([]*space.Space, error) { loads.Add(1); return inner(c) }
	r.d.Logf = t.Logf
	done := make(chan struct{})
	go func() { r.d.Run(ctx, b); close(done) }()
	js := b.JetStream()
	var info *consumerInfo
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := js.Consumer(ctx, bus.Stream, Consumer)
		if err == nil {
			ci, _ := c.Info(ctx)
			info = &consumerInfo{filters: ci.Config.FilterSubjects}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no consumer")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if strings.Join(info.filters, " ") != "anfs.abcde23456.anfs.report.created anfs.machine.anfs.source.updated" {
		t.Errorf("filters %v", info.filters)
	}
	// an event on the old shape's subject (anfs.<scope>.<short type>) is not the dispatcher's
	old := filed(t, r, "r-76", "shell:me", 0)
	if _, err := js.Publish(ctx, "anfs.abcde23456.report.created", old); err != nil {
		t.Fatal(err)
	}
	l := filed(t, r, "r-77", "shell:me", 0)
	ev, _ := cloudevent.Parse(l)
	for i := 0; i < 2; i++ { // the same event twice (another msg id: past the duplicate window)
		if _, err := js.Publish(ctx, ev.NatsSubject(), l); err != nil {
			t.Fatal(err)
		}
	}
	src := event(t, "machine", "source.updated", "core", "shell:me", time.Now(), nil)
	js.Publish(ctx, "anfs.machine.anfs.source.updated", src)
	deadline = time.Now().Add(5 * time.Second)
	for {
		recs, _ := r.sup.Store.All()
		if len(recs) == 1 && loads.Load() >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d records, %d loads", len(recs), loads.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
}

type consumerInfo struct{ filters []string }

// requests is the bus's session.create keys as the dispatcher sees them: asked, then answered
type requests struct {
	asked    []RawRequest
	answered map[string][]string
}

// queue gives d its requests from a fresh queue
func queue(d *Dispatcher) *requests {
	q := &requests{answered: map[string][]string{}}
	d.Requests = func() []RawRequest {
		var out []RawRequest
		for _, r := range q.asked {
			if _, ok := q.answered[r.Key]; !ok {
				out = append(out, r)
			}
		}
		return out
	}
	d.Answer = func(key string, said, runs []string) { q.answered[key] = said }
	return q
}

func request(t *testing.T, q *requests, line []byte, rule string, again bool) {
	t.Helper()
	b, _ := json.Marshal(Request{Event: strings.TrimSpace(string(line)), Route: rule, By: "shell:person", Again: again})
	q.asked = append(q.asked, RawRequest{Key: "session.create.h." + supervise.NewID(), Value: b})
}

// agm session create --event's requests: a run that skips stale, rate and loop (it can be held for
// the queue); refused for a run not ended, a handled event without again, a disabled rule; each
// answered, and handled once
func TestRedispatch(t *testing.T) {
	r := newRig(t, strings.Replace(spaceYML, "      stale: 1h\n", "      stale: 1h\n      overflow: reject\n", 1))
	q := queue(r.d)
	a := filed(t, r, "r-1", "shell:me", 0)
	b := filed(t, r, "r-2", "shell:me", 0)
	c := filed(t, r, "r-3", "shell:me", 2*time.Hour)
	ds, _ := r.d.Handle(a)
	first := ds[0].Record
	d := filed(t, r, "r-4", "claude:"+first.Last8(), 0)
	for _, l := range [][]byte{b, c, d} {
		r.d.Handle(l)
	}
	request(t, q, b, "", false)
	got := r.d.Redispatch()
	if len(got) == 0 || !strings.HasPrefix(got[0], "anfs-dev/fix-core-report: submitted run ") || !strings.HasSuffix(got[0], "held for the queue") {
		t.Errorf("rejected for the queue: %v", got)
	}
	for _, c := range []struct {
		line  []byte
		rule  string
		again bool
		want  string
	}{
		{a, "", false, "anfs-dev/fix-core-report: refused: it has a run for this event that has not ended"},
		{b, "", false, "anfs-dev/fix-core-report: refused: it has a run for this event that has not ended"},
		{c, "fix-core-report", false, "anfs-dev/fix-core-report: refused: it already handled this event (--again for another run)"},
		{d, "", true, "anfs-dev/fix-core-report: submitted run "},
		{a, "off", false, "anfs-dev/off: refused: the rule is disabled (enabled: false)"},
		{a, "nonesuch", false, "no rule nonesuch"},
		{event(t, sid, "report.closed", "r-9", "shell:me", r.now, nil), "", false, "no rule matches report.closed r-9"},
	} {
		request(t, q, c.line, c.rule, c.again)
		got := r.d.Redispatch()
		if len(got) == 0 || !strings.HasPrefix(got[0], c.want) {
			t.Errorf("%s: %v", c.want, got)
		}
	}
	// stale skipped: c, stale and rejected, is handled (a stale rejection is final); with again it
	// is submitted though 2h old
	request(t, q, c, "", true)
	if got := r.d.Redispatch(); len(got) == 0 || !strings.Contains(got[0], "submitted run ") {
		t.Errorf("stale with again: %v", got)
	}
	if len(q.answered) != len(q.asked) {
		t.Errorf("%d of %d requests answered", len(q.answered), len(q.asked))
	}
	// handled once: an answer not yet read back from the bus does not make it run again
	q.answered = map[string][]string{}
	if got := r.d.Redispatch(); len(got) != 0 {
		t.Errorf("again: %v", got)
	}
	recs, _ := r.sup.Store.All()
	n := 0
	for _, rc := range recs {
		if rc.RedispatchBy == "shell:person" {
			n++
		}
	}
	if n != 3 {
		t.Errorf("%d redispatched records", n)
	}
}

type cancelLog struct {
	*supervise.Supervisor
	calls []string
}

func (c *cancelLog) CancelUnstarted(spaceID, by string) int {
	c.calls = append(c.calls, spaceID+" "+by)
	return 0
}

// anfsd.dispatcher: none (02d): the space's rules are not loaded nor in the filters, a matching event
// starts nothing, and what is not started of it is canceled at the reload
func TestDispatcherNone(t *testing.T) {
	r := newRig(t, strings.Replace(spaceYML, "anfsd:\n", "anfsd:\n  dispatcher: none\n", 1))
	c := &cancelLog{Supervisor: r.sup}
	r.d.Sup = c
	r.d.Reload(context.Background())
	if len(r.d.Routes()) != 0 || strings.Join(r.d.Filters(), " ") != SourceUpdated {
		t.Errorf("rules %v filters %v", r.d.Routes(), r.d.Filters())
	}
	if ds, _ := r.d.Handle(filed(t, r, "r-1", "shell:me", 0)); len(ds) != 0 {
		t.Errorf("%s", actions(ds))
	}
	if strings.Join(c.calls, ",") != sid+" dispatcher:none" {
		t.Errorf("cancel calls %v", c.calls)
	}
	// redispatch refuses it
	q := queue(r.d)
	request(t, q, filed(t, r, "r-2", "shell:me", 0), "fix-core-report", false)
	if got := r.d.Redispatch(); len(got) != 1 || !strings.Contains(got[0], "refused: the space's dispatcher is none") {
		t.Errorf("%v", got)
	}
}

// 04 (the inbox's delayed work): a redispatch of an event whose run is held for the rate takes it
// out of that hold (the rate skipped, marked redispatched); one held for the queue stays refused
func TestRedispatchReleasesRateHeld(t *testing.T) {
	yml := strings.Replace(strings.Replace(spaceYML, "rate: 2/h", "rate: 1/h", 1), "queue: 1", "queue: 5", 1)
	r := newRig(t, yml)
	q := queue(r.d)
	a, b := filed(t, r, "r-1", "shell:me", 0), filed(t, r, "r-2", "shell:me", 0)
	r.d.Handle(a)
	ds, _ := r.d.Handle(b)
	if actions(ds) != "fix-core-report:held(rate)" {
		t.Fatalf("%s", actions(ds))
	}
	held := ds[0].Record
	request(t, q, b, "", false)
	got := r.d.Redispatch()
	if len(got) == 0 || got[0] != "anfs-dev/fix-core-report: run "+held.ID+" released from hold (the rate skipped; it may still wait for the queue)" {
		t.Errorf("%v", got)
	}
	if rec, _ := r.sup.Store.Load(held.ID); rec.RedispatchBy != "shell:person" {
		t.Errorf("%+v", rec)
	}
	// again: it is released already
	request(t, q, b, "", false)
	if got := r.d.Redispatch(); len(got) == 0 || !strings.Contains(got[0], "refused: it has a run for this event that has not ended") {
		t.Errorf("%v", got)
	}
}

// anfsd's own redispatch (outcomes): at once, no file; the note after the rule's prompt; the
// new run's id, or why not
func TestRedispatchNow(t *testing.T) {
	r := newRig(t, spaceYML)
	a := filed(t, r, "r-1", "shell:me", 0)
	ds, _ := r.d.Handle(a)
	first := ds[0].Record
	if _, err := r.d.RedispatchNow(Request{Event: string(a), Route: "fix-core-report", By: "anfsd", Again: true, Note: "the check failed:\nboom"}); err == nil ||
		!strings.Contains(err.Error(), "refused: it has a run for this event that has not ended") {
		t.Errorf("unended: %v", err)
	}
	// the first run ended (as a verify: failure would)
	first.State = supervise.Failed
	r.sup.Store.Save(first)
	r.sup.Open()
	id, err := r.d.RedispatchNow(Request{Event: string(a), Route: "fix-core-report", By: "anfsd", Again: true, Note: "the check failed:\nboom"})
	if err != nil || id == "" || id == first.ID {
		t.Fatalf("%q %v", id, err)
	}
	rc, _ := r.sup.Store.Load(id)
	if rc.RedispatchBy != "anfsd" || rc.Job != "fix-r-1" {
		t.Errorf("%+v", rc)
	}
	p, _ := os.ReadFile(filepath.Join(r.sup.Store.RunDir(id), "prompt.md"))
	if want := "Fix r-1: It broke (fix-r-1)\n\n---\n\nRedispatched by anfsd, with a note:\n\nthe check failed:\nboom\n"; string(p) != want {
		t.Errorf("prompt %q", p)
	}
}

// a source.updated is handed to SourceUpdated (the post-merge suite); other events are not
func TestSourceUpdatedHook(t *testing.T) {
	r := newRig(t, spaceYML)
	r.now = time.Now()
	var got []string
	r.d.SourceUpdated = func(ev cloudevent.Event) { got = append(got, ev.Subject+" "+ev.Data["to"]) }
	if _, err := r.d.Handle(filed(t, r, "r-1", "shell:me", 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.d.Handle(event(t, "machine", "source.updated", "core", "anfsd", r.now, map[string]string{"from": "a", "to": "b"})); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "core b" {
		t.Errorf("%q", got)
	}
}
