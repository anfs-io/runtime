// Package sink renders the report records where ANFS_REPORT_TO says: anfsd's durable consumer
// anfsd-sink-report (anfs.*.anfs.report.>) hands each event, one at a time, to `anfs report
// __sink` (the kernel's plumbing) on stdin. The render is the kernel's, idempotent, under its own lock: into
// a person's own file, the file as a view of the records; into a docs store (dsm's format 2), the
// report as its item (items/<id>-<slug>.md). When it wrote something it says so on stdout, and
// anfsd commits that one path (commit.go). A failure is delivered again, at most 5 times in all,
// then logged and dropped (the record is still there; the next report.* of it renders it, and so
// does `anfs report new` or `close` while anfsd is down).
//
// Another host's events (spec 0.50.0's host extension) are acked, not rendered, but on a hub: there
// they go to __sink too, which writes them into a docs store only (one host per bus writes into
// the store, the hub; its record is on that host, so the item is made from the event's data).
package sink

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/nats-io/nats.go/jetstream"
)

// Consumer is the durable consumer's name.
const Consumer = "anfsd-sink-report"

// Filter is what it consumes.
const Filter = "anfs.*.anfs.report.>"

// MaxDeliver is how often an event is tried in all.
const MaxDeliver = 5

// Sink runs the render.
type Sink struct {
	Anfs    string        // the anfs program
	Timeout time.Duration // per event (1 min)
	Logf    func(string, ...any)
	// Delay is the wait before delivery n+1 after n failed (5 s, 30 s, 2 min, 5 min)
	Delay      func(n int) time.Duration
	Git        string        // the git program (commit.go)
	GitTimeout time.Duration // per git call (30 s)
	// Host is this host's name (config.Host): a report.* another host wrote (spec 0.50.0's host
	// extension) is acked and not rendered: its record is on that host, and a report id is
	// unique only per host and space. __sink is told it (ANFS_HOST), so both agree on what is
	// another host's
	Host string
	// Role is this host's part on the bus (link.env: alone, hub, leaf): on a hub another host's
	// report.* goes to __sink too, which renders it into a docs store only
	Role string

	mu      sync.Mutex
	pending map[string][]Change // per file: changes whose commit was skipped
}

// Config is the consumer's.
func Config() jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:       Consumer,
		Description:   "anfsd's report sink: anfs report __sink renders each report.* into the report file or a docs store's item",
		FilterSubject: Filter,
		DeliverPolicy: jetstream.DeliverNewPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       2 * time.Minute,
		MaxDeliver:    MaxDeliver,
		MaxAckPending: 1, // one at a time
	}
}

func (s *Sink) delay(n int) time.Duration {
	if s.Delay != nil {
		return s.Delay(n)
	}
	return []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 5 * time.Minute, 5 * time.Minute}[min(max(n-1, 0), 4)]
}

// Render runs `anfs report __sink` with the event's line on stdin: what it wrote, if anything.
func (s *Sink) Render(ctx context.Context, line []byte) ([]Change, error) {
	anfs := s.Anfs
	if anfs == "" {
		anfs = "anfs"
	}
	to := s.Timeout
	if to <= 0 {
		to = time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, to)
	defer cancel()
	c := exec.CommandContext(ctx, anfs, "report", "__sink")
	c.Stdin = bytes.NewReader(line)
	c.Env = append(c.Environ(), "ANFS_EVENT_LOG=off")
	if s.Host != "" {
		c.Env = append(c.Env, "ANFS_HOST="+s.Host)
	}
	var out, errb bytes.Buffer
	c.Stdout, c.Stderr = &out, &errb
	if err := c.Run(); err != nil {
		msg := strings.TrimSpace(errb.String())
		if msg == "" {
			msg = err.Error()
		}
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return nil, fmt.Errorf("anfs report __sink: exit %d: %s", ee.ExitCode(), msg)
		}
		return nil, fmt.Errorf("anfs report __sink: %s", msg)
	}
	return ParseRendered(out.Bytes()), nil
}

// Handle is one message: rendered, acked, and what the render wrote committed (commit.go); a
// failure delivered again after a delay, or after the last try logged and dropped.
func (s *Sink) Handle(ctx context.Context, m jetstream.Msg) {
	if ev, perr := cloudevent.Parse(m.Data()); perr == nil && ev.Foreign(s.Host) && s.Role != "hub" {
		m.Ack()
		return
	}
	cs, err := s.Render(ctx, m.Data())
	if err == nil {
		m.Ack()
		if len(cs) > 0 {
			s.commitAll(ctx, cs)
		}
		return
	}
	n := uint64(1)
	if md, merr := m.Metadata(); merr == nil {
		n = md.NumDelivered
	}
	if n >= MaxDeliver {
		s.logf("%s: given up after %d tries: %v", m.Subject(), n, err)
		m.Term()
		return
	}
	d := s.delay(int(n))
	s.logf("%s: %v (try %d of %d; again in %s)", m.Subject(), err, n, MaxDeliver, d)
	m.NakWithDelay(d)
}

func (s *Sink) logf(f string, a ...any) {
	if s.Logf != nil {
		s.Logf(f, a...)
	}
}

// Consuming is what Run needs of the bus.
type Consuming interface {
	Consume(ctx context.Context, cfg jetstream.ConsumerConfig, h func(jetstream.Msg)) error
}

// Run consumes until ctx is done.
func (s *Sink) Run(ctx context.Context, b Consuming) error {
	return b.Consume(ctx, Config(), func(m jetstream.Msg) { s.Handle(ctx, m) })
}
