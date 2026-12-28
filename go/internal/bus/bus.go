// Package bus is anfsd's connection to NATS: connect as the anfsd user with a backoff of 1, 2, 5,
// 10 and 30 s (then every 30 s) and never a tight loop, one log line per change of state, make
// sure of the stream ANFS (subjects anfs.>, file storage, limits retention, discard old, the age,
// size and duplicate window from anfsd.env, the max message size of the events profile), and
// publish with Nats-Msg-Id so the stream drops a line sent twice.
package bus

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Stream is the one stream every event is on.
const Stream = "ANFS"

// Subjects are the stream's.
const Subjects = "anfs.>"

// MaxPending is the most publishes awaiting their acks.
const MaxPending = 256

// HeaderRoom is the bytes the two headers every publish carries take in a message: NATS counts
// headers in a stream's max_msg_size (nats-server's stream.go: len(hdr) + len(msg)), so the
// stream's limit is the body's (SPEC.md §1.1: at most 4095 bytes, the line without its newline)
// plus these: "NATS/1.0\r\n", "Nats-Msg-Id: <36>\r\n", "Content-Type:
// application/cloudevents+json\r\n" and the blank line. A publisher that sends fewer headers can
// get a larger body past the stream; the recorder checks the body.
const HeaderRoom = len("NATS/1.0\r\n") + len("Nats-Msg-Id: \r\n") + 36 + len("Content-Type: application/cloudevents+json\r\n") + len("\r\n")

// MaxMsgSize is the stream's max_msg_size: a body over 4095 bytes with the two headers is refused.
const MaxMsgSize = cloudevent.Max - 1 + HeaderRoom

// ErrForeignStream is another stream already holding anfs.>.
var ErrForeignStream = errors.New("another stream holds anfs.>")

// Backoff is the wait before the attempt after <attempt> failed ones (1, 2, 5, 10, then 30 s).
func Backoff(attempt int) time.Duration {
	steps := []time.Duration{time.Second, 2 * time.Second, 5 * time.Second, 10 * time.Second}
	if attempt >= 1 && attempt <= len(steps) {
		return steps[attempt-1]
	}
	if attempt < 1 {
		return steps[0]
	}
	return 30 * time.Second
}

// StreamSettings are the stream's limits.
type StreamSettings struct {
	MaxAge    time.Duration
	MaxBytes  int64
	DupWindow time.Duration
	Replicas  int // 1 (tests may leave it 0)
	// StagingMaxBytes is the most each staging stream holds (a hub's, one per device; 0:
	// DefaultStagingMaxBytes, never more than MaxBytes). JetStream reserves a stream's max_bytes
	// out of its max_file_store when the stream is made, so ANFS's MaxBytes and every device's
	// staging stream must fit in it together (anfs-ytxbm)
	StagingMaxBytes int64
	// Sources are the JetStream domains (the devices' host names) whose ANFS this host's ANFS
	// sources: a hub's (link.env's ANFS_NATS_SOURCES; spec 0.50.0). Each device's stream reaches
	// it over the leaf node connection, through $JS.<domain>.API; the events keep their subjects
	// and ids, so the hub holds every device's shared events once each.
	Sources []string
	// SourceSpaces are the spaces each source's join shares (link.env's ANFS_NATS_SOURCE_SPACES).
	// A source is sourced for anfs.<id>.> of these only; one with none is not sourced at all.
	SourceSpaces map[string][]string
}

// DeliverPrefix is the deliver subjects' prefix of a device's source ($JS.S.<domain>): the only
// deliveries the device's account on the hub exports to the hub's (anfs-u8krt)
func DeliverPrefix(domain string) string { return "$JS.S." + domain }

// StagingPrefix names the hub's staging streams, one per device (StagingStream).
const StagingPrefix = "ANFS_SRC_"

// DefaultStagingMaxBytes is a staging stream's size when the settings give none (anfsd.env's
// ANFS_ANFSD_STAGING_MAX_BYTES): ANFS takes from it at once, on the same server, so it holds the
// events in flight, never the window. At anfs/nats's 2GiB cap and ANFS's 1GiB, 16MiB each leaves
// room for 64 devices (anfs-ytxbm: one device per hub at 1GiB each)
const DefaultStagingMaxBytes = 16 << 20

// StagingBytes is the size each staging stream is made with under these settings.
func (s StreamSettings) StagingBytes() int64 {
	n := s.StagingMaxBytes
	if n <= 0 {
		n = DefaultStagingMaxBytes
	}
	if s.MaxBytes > 0 && s.MaxBytes < n {
		n = s.MaxBytes
	}
	return n
}

// ErrStorage is JetStream refusing a stream for want of storage it can reserve (its error 10047).
var ErrStorage = errors.New("JetStream's file store cannot reserve the streams' sizes")

// jsStorageExceeded is nats-server's JSStorageResourcesExceededErr ("insufficient storage
// resources available"), which nats.go names no constant for
const jsStorageExceeded jetstream.ErrorCode = 10047

// storageErr wraps JetStream's 10047 with what the streams reserve and the settings that size
// them; any other error as it is.
func storageErr(err error, s StreamSettings, staged int) error {
	var api *jetstream.APIError
	if !errors.As(err, &api) || api.ErrorCode != jsStorageExceeded {
		return err
	}
	return fmt.Errorf("%w: ANFS %s and %d staging stream(s) of %s (one per device) are more than it holds: "+
		"raise ANFS_NATS_MAX_FILE (nats.local.env), or lower ANFS_ANFSD_STREAM_MAX_BYTES or ANFS_ANFSD_STAGING_MAX_BYTES (anfsd.local.env): %v",
		ErrStorage, size(s.MaxBytes), staged, size(s.StagingBytes()), err)
}

func size(b int64) string {
	switch {
	case b >= 1<<30 && b%(1<<30) == 0:
		return fmt.Sprintf("%dGiB", b>>30)
	case b >= 1<<20 && b%(1<<20) == 0:
		return fmt.Sprintf("%dMiB", b>>20)
	case b >= 1<<10 && b%(1<<10) == 0:
		return fmt.Sprintf("%dKiB", b>>10)
	}
	return fmt.Sprintf("%dB", b)
}

// StagingStream is the hub's stream that sources one device's ANFS (anfs-u8krt): it has no
// subjects of its own, and ANFS sources it locally, filtered to the device's spaces. A device
// cannot be trusted to deliver only what its source's filter asks for (a leaf node may say any
// original subject for a delivery), so the filter that counts is the second, local one.
func StagingStream(domain string) string { return StagingPrefix + domain }

// StagingSource is a staging stream's one source: the device's ANFS, through its domain's API,
// delivered under DeliverPrefix, asking for its spaces only (a subject transform each, to itself)
func StagingSource(domain string, spaces []string) *jetstream.StreamSource {
	return &jetstream.StreamSource{Name: Stream, External: &jetstream.ExternalStream{
		APIPrefix: "$JS." + domain + ".API", DeliverPrefix: DeliverPrefix(domain)}, SubjectTransforms: spaceTransforms(spaces)}
}

func spaceTransforms(spaces []string) []jetstream.SubjectTransformConfig {
	var out []jetstream.SubjectTransformConfig
	for _, id := range spaces {
		f := SpaceFilter(id)
		out = append(out, jetstream.SubjectTransformConfig{Source: f, Destination: f})
	}
	return out
}

// SourcesOf is ANFS's sources for these domains: each one's staging stream, on this server,
// filtered to its spaces. A domain without spaces is left out: nothing is sourced whole.
func SourcesOf(domains []string, spaces map[string][]string) []*jetstream.StreamSource {
	var out []*jetstream.StreamSource
	for _, d := range domains {
		if len(spaces[d]) == 0 {
			continue
		}
		out = append(out, &jetstream.StreamSource{Name: StagingStream(d), SubjectTransforms: spaceTransforms(spaces[d])})
	}
	return out
}

// SpaceFilter is a space's subjects: every layer's events in it (anfs.<id>.>).
func SpaceFilter(id string) string { return "anfs." + id + ".>" }

// Options are how to reach NATS.
type Options struct {
	URL      string
	User     string
	Password string
	Name     string // the connection's name (anfsd)
	// InboxPrefix replaces _INBOX for the replies this connection asks for: a host that joined a
	// hub names its inboxes after itself (_INBOX.<host>), so what it asks of a hub is told apart
	// by host in the hub's monitoring
	InboxPrefix string
	// ReconnectDelay replaces Backoff (tests)
	ReconnectDelay func(attempt int) time.Duration
}

// Bus is one connection.
type Bus struct {
	nc   *nats.Conn
	js   jetstream.JetStream
	logf func(string, ...any)

	mu      sync.Mutex
	up      chan struct{} // closed while connected
	gen     int           // bumped at each (re)connect
	ensured int           // the gen the stream was last made sure of
}

// Connect starts connecting and returns at once: while NATS is not there the connection keeps
// trying (the backoff), and WaitConnected blocks until it is.
func Connect(o Options, logf func(string, ...any)) (*Bus, error) {
	b := &Bus{logf: logf, up: make(chan struct{})}
	delay := o.ReconnectDelay
	if delay == nil {
		delay = Backoff
	}
	name := o.Name
	if name == "" {
		name = "anfsd"
	}
	opts := []nats.Option{
		nats.Name(name),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.CustomReconnectDelay(delay),
		// a publish while disconnected fails at once instead of being buffered: the files are the
		// buffer, and the cursor stays where it is
		nats.ReconnectBufSize(-1),
		nats.ConnectHandler(func(*nats.Conn) { b.setUp(true, "connected to NATS") }),
		nats.ReconnectHandler(func(*nats.Conn) { b.setUp(true, "connected to NATS again") }),
		nats.DisconnectErrHandler(func(c *nats.Conn, err error) {
			if c.IsClosed() {
				b.setUp(false, "")
				return
			}
			msg := "disconnected from NATS"
			if err != nil {
				msg += ": " + err.Error()
			}
			b.setUp(false, msg+" (retrying: 1, 2, 5, 10, then every 30 s)")
		}),
		nats.ClosedHandler(func(*nats.Conn) { b.setUp(false, "") }),
	}
	if o.User != "" {
		opts = append(opts, nats.UserInfo(o.User, o.Password))
	}
	if o.InboxPrefix != "" {
		opts = append(opts, nats.CustomInboxPrefix(o.InboxPrefix))
	}
	nc, err := nats.Connect(o.URL, opts...)
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(MaxPending))
	if err != nil {
		nc.Close()
		return nil, err
	}
	b.nc, b.js = nc, js
	if nc.IsConnected() {
		b.setUp(true, "connected to NATS")
	} else {
		logf("NATS is not reachable at %s: retrying (1, 2, 5, 10, then every 30 s)", o.URL)
	}
	return b, nil
}

func (b *Bus) setUp(up bool, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	open := false
	select {
	case <-b.up:
		open = true
	default:
	}
	if up == open {
		return
	}
	if up {
		b.gen++
		close(b.up)
	} else {
		b.up = make(chan struct{})
	}
	if msg != "" {
		b.logf("%s", msg)
	}
}

// Connected says whether the connection is up now.
func (b *Bus) Connected() bool {
	b.mu.Lock()
	ch := b.up
	b.mu.Unlock()
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Generation counts the connections made (each reconnect bumps it): a watcher that started on one
// knows to start again when it moves on (internal/kv).
func (b *Bus) Generation() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.gen
}

// WaitConnected blocks until the connection is up or ctx is done.
func (b *Bus) WaitConnected(ctx context.Context) error {
	b.mu.Lock()
	ch := b.up
	b.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// NeedsEnsure says whether the stream has not been made sure of since the last (re)connect.
func (b *Bus) NeedsEnsure() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ensured != b.gen
}

// EnsureStream creates ANFS, or updates its limits and sources to these (a source no longer listed
// is dropped: the settings are the truth, as for the limits), with a staging stream per source
// (StagingStream; one no longer listed is deleted); ErrForeignStream (wrapped, naming it) when
// another stream already holds anfs.>.
func (b *Bus) EnsureStream(ctx context.Context, s StreamSettings) error {
	b.mu.Lock()
	gen := b.gen
	b.mu.Unlock()
	names := b.js.StreamNames(ctx, jetstream.WithStreamListSubject(Subjects))
	for n := range names.Name() {
		if n != Stream {
			return fmt.Errorf("%w: %s (remove it, or give it other subjects)", ErrForeignStream, n)
		}
	}
	if err := names.Err(); err != nil && !errors.Is(err, jetstream.ErrEndOfData) {
		return fmt.Errorf("listing streams: %w", err)
	}
	// the staging streams first: ANFS's sources name them. Kept for the duplicate window only
	// (ANFS takes from them at once, on this server), so a re-sourced ANFS never gets an event
	// older than its own duplicate window again
	staged := map[string]bool{}
	for _, d := range s.Sources {
		if len(s.SourceSpaces[d]) == 0 {
			continue
		}
		age := s.MaxAge
		if s.DupWindow > 0 && (age == 0 || s.DupWindow < age) {
			age = s.DupWindow
		}
		st := jetstream.StreamConfig{
			Name:        StagingStream(d),
			Description: "anfsd: " + d + "'s ANFS, staged for ANFS's filter by space (anfs-u8krt)",
			Storage:     jetstream.FileStorage,
			Retention:   jetstream.LimitsPolicy,
			Discard:     jetstream.DiscardOld,
			MaxAge:      age,
			MaxBytes:    s.StagingBytes(),
			Duplicates:  age,
			MaxMsgSize:  int32(MaxMsgSize),
			Replicas:    max(s.Replicas, 1),
			Sources:     []*jetstream.StreamSource{StagingSource(d, s.SourceSpaces[d])},
		}
		if _, err := b.js.CreateOrUpdateStream(ctx, st); err != nil {
			return fmt.Errorf("stream %s: %w", st.Name, storageErr(err, s, len(staged)+1))
		}
		staged[st.Name] = true
	}
	cfg := jetstream.StreamConfig{
		Name:       Stream,
		Subjects:   []string{Subjects},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.LimitsPolicy,
		Discard:    jetstream.DiscardOld,
		MaxAge:     s.MaxAge,
		MaxBytes:   s.MaxBytes,
		Duplicates: s.DupWindow,
		MaxMsgSize: int32(MaxMsgSize),
		Replicas:   max(s.Replicas, 1),
		Sources:    SourcesOf(s.Sources, s.SourceSpaces),
	}
	if _, err := b.js.CreateOrUpdateStream(ctx, cfg); err != nil {
		return fmt.Errorf("stream %s: %w", Stream, storageErr(err, s, len(staged)))
	}
	// a staging stream whose device is no longer sourced (its join revoked)
	all := b.js.StreamNames(ctx)
	var gone []string
	for n := range all.Name() {
		if strings.HasPrefix(n, StagingPrefix) && !staged[n] {
			gone = append(gone, n)
		}
	}
	if err := all.Err(); err != nil && !errors.Is(err, jetstream.ErrEndOfData) {
		return fmt.Errorf("listing streams: %w", err)
	}
	for _, n := range gone {
		if err := b.js.DeleteStream(ctx, n); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			return fmt.Errorf("stream %s: %w", n, err)
		}
	}
	b.mu.Lock()
	b.ensured = gen
	b.mu.Unlock()
	return nil
}

// StreamInfo is the stream's current state (tests, status).
func (b *Bus) StreamInfo(ctx context.Context) (*jetstream.StreamInfo, error) {
	st, err := b.js.Stream(ctx, Stream)
	if err != nil {
		return nil, err
	}
	return st.Info(ctx)
}

// Publish sends one event's line on subject with its id as Nats-Msg-Id; the future says whether
// the stream stored it (or dropped it as a duplicate, which is as good).
func (b *Bus) Publish(subject string, data []byte, id string) (jetstream.PubAckFuture, error) {
	m := nats.NewMsg(subject)
	m.Data = data
	m.Header.Set(jetstream.MsgIDHeader, id)
	m.Header.Set("Content-Type", "application/cloudevents+json")
	return b.js.PublishMsgAsync(m)
}

// Consume runs a durable pull consumer on ANFS until ctx is done: it is made (or its config
// updated) once NATS is up and the stream exists, retried with the backoff while it cannot be, and
// each message handed to h in turn (h acks). The client library keeps the subscription across a
// reconnect; a consumer that goes away (deleted by hand) is made again.
func (b *Bus) Consume(ctx context.Context, cfg jetstream.ConsumerConfig, h func(jetstream.Msg)) error {
	return b.consume(ctx, b.js, cfg, h)
}

// ConsumeDomain is Consume on the stream ANFS of another JetStream domain, over this connection:
// a leaf's recorder of its hub's stream (spec 0.50.0). The durable consumer lives on that domain's
// server, so what arrives while the link is down is delivered once it is up again.
func (b *Bus) ConsumeDomain(ctx context.Context, domain string, cfg jetstream.ConsumerConfig, h func(jetstream.Msg)) error {
	js, err := jetstream.NewWithDomain(b.nc, domain)
	if err != nil {
		return err
	}
	return b.consume(ctx, js, cfg, h)
}

func (b *Bus) consume(ctx context.Context, js jetstream.JetStream, cfg jetstream.ConsumerConfig, h func(jetstream.Msg)) error {
	attempt := 0
	for {
		if err := b.WaitConnected(ctx); err != nil {
			return nil
		}
		cons, err := js.CreateOrUpdateConsumer(ctx, Stream, cfg)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			attempt++
			if attempt == 1 || attempt%10 == 0 {
				b.logf("consumer %s: %v (retrying: 1, 2, 5, 10, then every 30 s)", cfg.Durable, err)
			}
			t := time.NewTimer(Backoff(attempt))
			select {
			case <-ctx.Done():
				t.Stop()
				return nil
			case <-t.C:
			}
			continue
		}
		if attempt > 0 {
			b.logf("consumer %s: ready", cfg.Durable)
		}
		attempt = 0
		gone := make(chan struct{}, 1)
		cc, err := cons.Consume(h, jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
			if errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrConsumerNotFound) {
				select {
				case gone <- struct{}{}:
				default:
				}
			}
		}))
		if err != nil {
			attempt++
			t := time.NewTimer(Backoff(attempt))
			select {
			case <-ctx.Done():
				t.Stop()
				return nil
			case <-t.C:
			}
			continue
		}
		select {
		case <-ctx.Done():
			cc.Drain()
			<-cc.Closed()
			return nil
		case <-gone:
			cc.Stop()
			b.logf("consumer %s: gone, making it again", cfg.Durable)
		}
	}
}

// UpdateConsumer changes a durable consumer's config (the dispatcher's filters after a reload).
func (b *Bus) UpdateConsumer(ctx context.Context, cfg jetstream.ConsumerConfig) error {
	_, err := b.js.CreateOrUpdateConsumer(ctx, Stream, cfg)
	return err
}

// JetStream is the context, for consumers (02b) and tests.
func (b *Bus) JetStream() jetstream.JetStream { return b.js }

// Close drains nothing: the shipper has waited for its acks.
func (b *Bus) Close() { b.nc.Close() }
