package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/config"
	"github.com/anfs-io/runtime/go/internal/kv"
	"github.com/nats-io/nats.go/jetstream"
)

// migrateCmd is `anfsd migrate`: what an older anfsd kept in files moved to where this one reads
// it. Today the pause flag ($XDG_STATE_HOME/anfs/tools/anfsd/paused, anfs-1e99h): its line into anfsd's own
// bucket as the bus's dispatch.pause, read back, and what the bus then says of the pause. The flag
// is left where it is, for the person to remove once anfsd says it is paused. Run it with the new
// anfsd stopped or before it starts; a second run moves nothing again.
func migrateCmd(args []string, stdout, stderr io.Writer) int {
	if len(args) != 0 {
		fmt.Fprint(stderr, usage)
		return 64
	}
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: %v\n", err)
		return 1
	}
	flag := filepath.Join(cfg.Paths.State, "paused")
	raw, err := os.ReadFile(flag)
	if errors.Is(err, os.ErrNotExist) {
		fmt.Fprintf(stdout, "the pause flag: none (%s): nothing to move\n", flag)
		return 0
	}
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: migrate: %v\n", err)
		return 1
	}
	p := kv.FromFlag(strings.TrimSpace(strings.SplitN(string(raw), "\n", 2)[0]))
	b, err := bus.Connect(bus.Options{URL: cfg.Nats.URL, User: cfg.Nats.User, Password: cfg.Nats.Password, Name: "anfsd-migrate"},
		func(string, ...any) {})
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: migrate: %v\n", err)
		return 1
	}
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := b.WaitConnected(ctx); err != nil {
		fmt.Fprintf(stderr, "anfsd: migrate: NATS is not reachable at %s: nothing moved\n", cfg.Nats.URL)
		return 1
	}
	js := b.JetStream()
	es, err := pauses(ctx, js)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: migrate: %v: nothing moved\n", err)
		return 1
	}
	moved := true
	for _, e := range es {
		if e.Bucket != kv.Own {
			continue
		}
		if q, _, err := kv.ParsePause(e.Value); err == nil && q == p {
			moved = false
		}
	}
	if moved {
		if err := kv.PutPause(ctx, putJS{js}, p); err != nil {
			fmt.Fprintf(stderr, "anfsd: migrate: %v: nothing moved\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "the pause flag moved to the bus (bucket %s, %s): %s\n", kv.Own, kv.PauseKey, p.Line())
	} else {
		fmt.Fprintf(stdout, "the pause flag is on the bus already (bucket %s, %s): %s\n", kv.Own, kv.PauseKey, p.Line())
	}
	if es, err = pauses(ctx, js); err != nil {
		fmt.Fprintf(stderr, "anfsd: migrate: reading it back: %v\n", err)
		return 1
	}
	now, from, err := kv.Newest(es)
	switch {
	case err != nil:
		fmt.Fprintf(stdout, "the bus: %v: dispatch fails closed (paused)\n", err)
	case now.Paused:
		fmt.Fprintf(stdout, "the bus: paused (%s's): %s\n", from, now.Line())
	default:
		fmt.Fprintf(stderr, "anfsd: migrate: the bus says not paused: %s's newer %s (%s) wins over the flag's; agm dispatch pause to pause\n", from, kv.PauseKey, now.Line())
		return 1
	}
	fmt.Fprintf(stdout, "the flag stays: once anfsd's log says \"dispatch: paused: ...\", rm %s\n", flag)
	return 0
}

// pauses: every bucket's dispatch.pause
func pauses(ctx context.Context, js jetstream.JetStream) ([]kv.Entry, error) {
	l := js.KeyValueStoreNames(ctx)
	var names []string
	for n := range l.Name() {
		names = append(names, n)
	}
	if err := l.Error(); err != nil && !errors.Is(err, jetstream.ErrEndOfData) {
		return nil, fmt.Errorf("the buckets could not be listed: %w", err)
	}
	var out []kv.Entry
	for _, n := range names {
		st, err := js.KeyValue(ctx, n)
		if err != nil {
			return nil, fmt.Errorf("bucket %s: %w", n, err)
		}
		e, err := st.Get(ctx, kv.PauseKey)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("bucket %s, %s: %w", n, kv.PauseKey, err)
		}
		out = append(out, kv.Entry{Bucket: n, Key: kv.PauseKey, Value: e.Value(), Revision: e.Revision(), Created: e.Created()})
	}
	return out, nil
}

type putJS struct{ js jetstream.JetStream }

func (p putJS) Put(ctx context.Context, key string, value []byte) error {
	return kv.Put(ctx, p.js, key, value)
}
