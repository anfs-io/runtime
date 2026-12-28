// Package kv is anfsd's view of the bus's current state (anfs-1e99h): the KV buckets of NATS's
// JetStream, one per owner (agm's, ppm's, anfsd's own), every one watched. Events stay on the
// stream ANFS, which keeps 90 days and 1 GiB and discards the oldest; what a tool declares and what
// holds until it changes (an agent's declaration, a package's handlers, the pause) is a key in its
// owner's bucket, so it never ages out.
//
// anfsd knows no tool: it names no bucket but its own. It lists the buckets there are (again every
// Rescan, and at each reconnect), watches each, and reads the keys its contract names from any of
// them (PauseKey; the handlers' and agents' declarations). A bucket is the owner's to write: NATS's
// users let each owner write its own bucket only (anfs/nats), and anfsd writes only Own.
//
// Read fails closed: until every bucket listed has given its values, and while NATS is away, the
// view is not Ready, and what depends on it (dispatch) holds.
package kv

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

// Own is anfsd's own bucket (the breaker's pause; what anfsd publishes of its own state).
const Own = "anfsd"

// Bucket settings for an owner's bucket: the last value of each key only, on file, bounded.
const (
	MaxBucketBytes = 8 << 20
	MaxValueBytes  = 64 << 10
	DefaultRescan  = 10 * time.Second
)

// Config is an owner's bucket's configuration (anfs/nats's kv.sh makes the tools' alike).
func Config(name string) jetstream.KeyValueConfig {
	return jetstream.KeyValueConfig{Bucket: name, Description: name + "'s current state (anfs-1e99h)",
		History: 1, Storage: jetstream.FileStorage, MaxBytes: MaxBucketBytes, MaxValueSize: MaxValueBytes}
}

// Entry is one key's current value in one bucket.
type Entry struct {
	Bucket   string
	Key      string
	Value    []byte
	Revision uint64
	Created  time.Time
}

// View is the watched state. Fill Bus, then Run it.
type View struct {
	Bus  *bus.Bus
	Logf func(string, ...any)
	// OnChange is called (outside the view's lock) after a key changed and when the view becomes
	// ready or stops being ready: the dispatcher's wake
	OnChange func()
	// Rescan is how often the bucket list is read again (DefaultRescan)
	Rescan time.Duration
	// Skip, when set, says which of anfsd's own keys the view neither keeps nor wakes on: the state
	// anfsd publishes for the tools (internal/land's State) and never reads back
	Skip func(key string) bool

	mu      sync.Mutex
	buckets map[string]*watched
	listed  bool
	why     string        // why the view is not ready ("" once it is)
	change  chan struct{} // closed at the next change (WaitReady)
}

type watched struct {
	entries map[string]Entry
	ready   bool
	err     string
	stop    context.CancelFunc
}

// Ready says whether every bucket's values are in (and NATS is up); why, when not.
func (v *View) Ready() (bool, string) {
	if v.Bus == nil || !v.Bus.Connected() {
		return false, "NATS is not reachable"
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.listed {
		if v.why != "" {
			return false, v.why
		}
		return false, "the buckets are not read yet"
	}
	for _, n := range v.names() {
		w := v.buckets[n]
		if !w.ready {
			if w.err != "" {
				return false, fmt.Sprintf("bucket %s: %s", n, w.err)
			}
			return false, fmt.Sprintf("bucket %s is not read yet", n)
		}
	}
	return true, ""
}

// Get is key's entry in every bucket that has it, by bucket name.
func (v *View) Get(key string) []Entry {
	v.mu.Lock()
	defer v.mu.Unlock()
	var out []Entry
	for _, n := range v.names() {
		if e, ok := v.buckets[n].entries[key]; ok {
			out = append(out, e)
		}
	}
	return out
}

// Prefix is every entry whose key starts with prefix, in every bucket, by bucket and key.
func (v *View) Prefix(prefix string) []Entry {
	v.mu.Lock()
	defer v.mu.Unlock()
	var out []Entry
	for _, n := range v.names() {
		var keys []string
		for k := range v.buckets[n].entries {
			if strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			out = append(out, v.buckets[n].entries[k])
		}
	}
	return out
}

// Put writes key in anfsd's own bucket (made when it is not there).
func (v *View) Put(ctx context.Context, key string, value []byte) error {
	return Put(ctx, v.Bus.JetStream(), key, value)
}

// Put writes key in anfsd's own bucket over js (made when it is not there): Run's, and the one-shot
// commands' (anfsd migrate).
func Put(ctx context.Context, js jetstream.JetStream, key string, value []byte) error {
	kv, err := js.CreateOrUpdateKeyValue(ctx, Config(Own))
	if err != nil {
		return fmt.Errorf("bucket %s: %w", Own, err)
	}
	if _, err := kv.Put(ctx, key, value); err != nil {
		return fmt.Errorf("bucket %s, %s: %w", Own, key, err)
	}
	return nil
}

// Delete removes key from anfsd's own bucket (none there: no error).
func (v *View) Delete(ctx context.Context, key string) error {
	return Delete(ctx, v.Bus.JetStream(), key)
}

// Delete removes key from anfsd's own bucket over js.
func Delete(ctx context.Context, js jetstream.JetStream, key string) error {
	kv, err := js.CreateOrUpdateKeyValue(ctx, Config(Own))
	if err != nil {
		return fmt.Errorf("bucket %s: %w", Own, err)
	}
	if err := kv.Delete(ctx, key); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return fmt.Errorf("bucket %s, %s: %w", Own, key, err)
	}
	return nil
}

// OwnKeys is the keys of anfsd's own bucket that match filter (a subject's wildcards: run.h.>),
// read from the bus now; none when the bucket is not there.
func OwnKeys(ctx context.Context, js jetstream.JetStream, filter string) ([]string, error) {
	kv, err := js.KeyValue(ctx, Own)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("bucket %s: %w", Own, err)
	}
	l, err := kv.ListKeysFiltered(ctx, filter)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("bucket %s: %w", Own, err)
	}
	defer l.Stop()
	var out []string
	for k := range l.Keys() {
		out = append(out, k)
	}
	return out, nil
}

// names: the buckets' names, sorted (v.mu held)
func (v *View) names() []string {
	out := make([]string, 0, len(v.buckets))
	for n := range v.buckets {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func (v *View) changed() {
	v.mu.Lock()
	if v.change != nil {
		close(v.change)
		v.change = nil
	}
	v.mu.Unlock()
	if v.OnChange != nil {
		v.OnChange()
	}
}

// WaitReady blocks until the view is Ready or ctx is done (each change wakes it): anfsd's start
// reads the rules from the bus once it can (their projections), so the dispatcher's first filters
// are the rules' own
func (v *View) WaitReady(ctx context.Context) bool {
	for {
		v.mu.Lock()
		if v.change == nil {
			v.change = make(chan struct{})
		}
		ch := v.change
		v.mu.Unlock()
		if ok, _ := v.Ready(); ok {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ch:
		}
	}
}

// Run watches until ctx is done: at each connection the buckets are listed and watched afresh, so
// what changed while NATS was away is read again; while it is away the view is not Ready.
func (v *View) Run(ctx context.Context) {
	if v.Rescan <= 0 {
		v.Rescan = DefaultRescan
	}
	if v.Logf == nil {
		v.Logf = func(string, ...any) {}
	}
	for {
		if err := v.Bus.WaitConnected(ctx); err != nil {
			v.reset("")
			return
		}
		sctx, cancel := context.WithCancel(ctx)
		v.session(sctx)
		cancel()
		if ctx.Err() != nil {
			v.reset("")
			return
		}
		v.reset("NATS is not reachable")
		v.changed()
	}
}

// reset forgets every bucket (their watchers stopped)
func (v *View) reset(why string) {
	v.mu.Lock()
	for _, w := range v.buckets {
		w.stop()
	}
	v.buckets, v.listed, v.why = nil, false, why
	v.mu.Unlock()
}

// session lists and watches the buckets while connected; it returns when the connection drops
// (or is made again: a reconnect between two looks) or ctx is done
func (v *View) session(ctx context.Context) {
	step := time.Second
	if v.Rescan < step {
		step = v.Rescan
	}
	tick := time.NewTicker(step / 4)
	defer tick.Stop()
	gen := v.Bus.Generation()
	next := time.Time{}
	for {
		if !v.Bus.Connected() || v.Bus.Generation() != gen {
			return
		}
		if now := time.Now(); !now.Before(next) {
			next = now.Add(v.Rescan)
			v.scan(ctx)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// scan lists the buckets: a new one is watched, one gone is forgotten
func (v *View) scan(ctx context.Context) {
	lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	l := v.Bus.JetStream().KeyValueStoreNames(lctx)
	var names []string
	for n := range l.Name() {
		names = append(names, n)
	}
	if err := l.Error(); err != nil && !errors.Is(err, jetstream.ErrEndOfData) {
		v.mu.Lock()
		first := v.listed || v.why == ""
		if !v.listed {
			v.why = "the buckets could not be listed: " + err.Error()
		}
		v.mu.Unlock()
		if first {
			v.Logf("kv: the buckets could not be listed: %v (again in %s)", err, v.Rescan)
		}
		return
	}
	seen := map[string]bool{}
	var gone bool
	v.mu.Lock()
	if v.buckets == nil {
		v.buckets = map[string]*watched{}
	}
	for _, n := range names {
		seen[n] = true
		if _, ok := v.buckets[n]; ok {
			continue
		}
		wctx, stop := context.WithCancel(ctx)
		w := &watched{entries: map[string]Entry{}, stop: stop}
		v.buckets[n] = w
		go v.watch(wctx, n, w)
	}
	for n, w := range v.buckets {
		if !seen[n] {
			w.stop()
			delete(v.buckets, n)
			gone = true
		}
	}
	wasListed := v.listed
	v.listed, v.why = true, ""
	v.mu.Unlock()
	if gone || !wasListed {
		v.changed()
	}
}

// watch keeps one bucket's entries until ctx is done; a watcher that ends early is made again
func (v *View) watch(ctx context.Context, name string, w *watched) {
	for attempt := 1; ctx.Err() == nil; attempt++ {
		err := v.watchOnce(ctx, name, w)
		if ctx.Err() != nil {
			return
		}
		v.mu.Lock()
		w.ready, w.entries = false, map[string]Entry{}
		if err != nil {
			w.err = err.Error()
		}
		v.mu.Unlock()
		v.changed()
		if attempt == 1 || attempt%10 == 0 {
			v.Logf("kv: bucket %s: %v (watching it again)", name, err)
		}
		t := time.NewTimer(bus.Backoff(attempt))
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

func (v *View) watchOnce(ctx context.Context, name string, w *watched) error {
	kv, err := v.Bus.JetStream().KeyValue(ctx, name)
	if err != nil {
		return err
	}
	kw, err := kv.WatchAll(ctx)
	if err != nil {
		return err
	}
	defer kw.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case e, ok := <-kw.Updates():
			if !ok {
				return errors.New("its watcher ended")
			}
			if e != nil && name == Own && v.Skip != nil && v.Skip(e.Key()) {
				continue
			}
			v.mu.Lock()
			if e == nil {
				w.ready, w.err = true, ""
			} else if e.Operation() == jetstream.KeyValuePut {
				w.entries[e.Key()] = Entry{Bucket: name, Key: e.Key(), Value: e.Value(), Revision: e.Revision(), Created: e.Created()}
			} else {
				delete(w.entries, e.Key())
			}
			ready := w.ready
			v.mu.Unlock()
			if ready {
				v.changed()
			}
		}
	}
}

// Reader is the bus's current state as a reader of keys sees it: a View (watched, anfsd run's) or
// a Snapshot (read once, the one-shot commands': anfsd routes, match).
type Reader interface {
	Get(key string) []Entry
	Prefix(prefix string) []Entry
}

// Lookup is r's value of key in the first bucket (by name) that has it: what a projection's
// reader needs (space.Lookup); ok false when none has it.
func Lookup(r Reader) func(string) ([]byte, bool) {
	return func(key string) ([]byte, bool) {
		es := r.Get(key)
		if len(es) == 0 {
			return nil, false
		}
		return es[0].Value, true
	}
}

// Snapshot is every bucket's keys as they are now, read once.
type Snapshot struct {
	buckets map[string]map[string]Entry
}

// Read is the state of every bucket over js now (each bucket's watcher read to its end, then
// stopped).
func Read(ctx context.Context, js jetstream.JetStream) (*Snapshot, error) {
	s := &Snapshot{buckets: map[string]map[string]Entry{}}
	l := js.KeyValueStoreNames(ctx)
	var names []string
	for n := range l.Name() {
		names = append(names, n)
	}
	if err := l.Error(); err != nil && !errors.Is(err, jetstream.ErrEndOfData) {
		return nil, fmt.Errorf("the buckets could not be listed: %w", err)
	}
	for _, n := range names {
		st, err := js.KeyValue(ctx, n)
		if err != nil {
			return nil, fmt.Errorf("bucket %s: %w", n, err)
		}
		w, err := st.WatchAll(ctx, jetstream.IgnoreDeletes())
		if err != nil {
			return nil, fmt.Errorf("bucket %s: %w", n, err)
		}
		es := map[string]Entry{}
	read:
		for {
			select {
			case <-ctx.Done():
				w.Stop()
				return nil, fmt.Errorf("bucket %s: %w", n, ctx.Err())
			case e, ok := <-w.Updates():
				if !ok || e == nil {
					break read
				}
				if e.Operation() == jetstream.KeyValuePut {
					es[e.Key()] = Entry{Bucket: n, Key: e.Key(), Value: e.Value(), Revision: e.Revision(), Created: e.Created()}
				} else {
					delete(es, e.Key())
				}
			}
		}
		w.Stop()
		s.buckets[n] = es
	}
	return s, nil
}

func (s *Snapshot) names() []string {
	out := make([]string, 0, len(s.buckets))
	for n := range s.buckets {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Get is key's entry in every bucket that has it, by bucket name.
func (s *Snapshot) Get(key string) []Entry {
	var out []Entry
	for _, n := range s.names() {
		if e, ok := s.buckets[n][key]; ok {
			out = append(out, e)
		}
	}
	return out
}

// Prefix is every entry whose key starts with prefix, in every bucket, by bucket and key.
func (s *Snapshot) Prefix(prefix string) []Entry {
	var out []Entry
	for _, n := range s.names() {
		var keys []string
		for k := range s.buckets[n] {
			if strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			out = append(out, s.buckets[n][k])
		}
	}
	return out
}
