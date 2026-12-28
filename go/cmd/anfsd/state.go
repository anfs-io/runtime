package main

import (
	"context"
	"encoding/json"
	"os"
	"sync"
	"time"

	"github.com/anfs-io/runtime/go/internal/dispatch"
	"github.com/anfs-io/runtime/go/internal/kv"
	"github.com/anfs-io/runtime/go/internal/land"
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// anfsd's state and the tools' requests on the bus (anfs-1e99h Q7 a): the records' state is in
// anfsd's own bucket (internal/land's State, published by the summary); a request is a key in the
// asker's bucket (kv's requests), acted on once, answered with the same key in anfsd's.

// ownBucket is anfsd's own bucket as land's Publisher.
type ownBucket struct{ v *kv.View }

func (o ownBucket) Put(ctx context.Context, key string, value []byte) error {
	return o.v.Put(ctx, key, value)
}

func (o ownBucket) Delete(ctx context.Context, key string) error { return o.v.Delete(ctx, key) }

func (o ownBucket) Keys(ctx context.Context, filter string) ([]string, error) {
	return kv.OwnKeys(ctx, o.v.Bus.JetStream(), filter)
}

// answer is a request's answer: when, and what it led to
type answer struct {
	At   string   `json:"at"`
	Said []string `json:"said"`
	Runs []string `json:"runs,omitempty"`
}

// requests is anfsd's side of the tools' requests: create's for the dispatcher, remove's here.
type requests struct {
	view    *kv.View
	host    string
	sup     *supervise.Supervisor
	lander  *land.Lander
	logf    func(string, ...any)
	mu      sync.Mutex
	removed map[string]bool // the removes acted on (their answer may not be read back yet)
	poke    chan struct{}
}

func (q *requests) put(key string, a answer) {
	b, _ := json.Marshal(a)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := q.view.Put(ctx, key, b); err != nil {
		q.logf("request %s: not answered: %v", key, err)
	}
}

// creates: the session.create requests not answered yet; none until the bus's state is read
// (an answer not yet read would make a request look new)
func (q *requests) creates() []dispatch.RawRequest {
	if ok, _ := q.view.Ready(); !ok {
		return nil
	}
	var out []dispatch.RawRequest
	for _, e := range kv.Pending(q.view, kv.RequestPrefix(kv.SessionCreate, q.host)) {
		out = append(out, dispatch.RawRequest{Key: e.Key, Value: e.Value})
	}
	return out
}

func (q *requests) answerCreate(key string, said, runs []string) {
	q.put(key, answer{At: kv.Now(), Said: said, Runs: runs})
}

// changed: a key changed on the bus; the removes are acted on and the answers whose request is
// gone removed, by run's goroutine
func (q *requests) changed() {
	select {
	case q.poke <- struct{}{}:
	default:
	}
}

func (q *requests) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-q.poke:
		}
		if ok, _ := q.view.Ready(); !ok {
			continue
		}
		q.removes()
		q.sweep(ctx)
	}
}

// removes: agm session remove's requests, session.remove.<host>.<run id> = {"by"}
func (q *requests) removes() {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, e := range kv.Pending(q.view, kv.RequestPrefix(kv.SessionRemove, q.host)) {
		if q.removed[e.Key] {
			continue
		}
		q.removed[e.Key] = true
		var r struct {
			By string `json:"by"`
		}
		json.Unmarshal(e.Value, &r)
		if r.By == "" {
			r.By = "unknown"
		}
		id := kv.RequestID(e.Key)
		said, landing := q.sup.Cancel(id, r.By)
		q.logf("session remove %s by %s: %s", id, r.By, said)
		if landing {
			q.lander.Wake()
		}
		q.put(e.Key, answer{At: kv.Now(), Said: []string{said}})
	}
}

// sweep: anfsd's answers whose request the asker removed
func (q *requests) sweep(ctx context.Context) {
	for _, kind := range []string{kv.SessionCreate, kv.SessionRemove} {
		for _, k := range kv.Stale(q.view, kv.RequestPrefix(kind, q.host)) {
			dctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			if err := q.view.Delete(dctx, k); err != nil {
				q.logf("request %s: its answer not removed: %v", k, err)
			}
			cancel()
		}
	}
}

// status is anfsd.<host> while anfsd runs: its pid, when it started and its version (agm's "is
// anfsd running", the upgrade's "was it restarted"); removed at its stop
func publishStatus(ctx context.Context, v *kv.View, host string, logf func(string, ...any)) func() {
	key := land.StatusKeyPrefix + host
	b, _ := json.Marshal(map[string]any{"pid": os.Getpid(), "started": kv.Now(), "version": version, "host": host})
	go func() {
		for attempt := 0; ctx.Err() == nil; attempt++ {
			pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := v.Put(pctx, key, b)
			cancel()
			if err == nil {
				return
			}
			if attempt == 0 {
				logf("state: %s not on the bus: %v (again until it is)", key, err)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
			}
		}
	}()
	return func() {
		dctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		v.Delete(dctx, key)
	}
}
