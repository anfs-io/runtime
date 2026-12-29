package rpc

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"
)

// The watch (anfs-a58qo): anfsd learns that a store's version moved as it moves, from the server
// that gives the versions (<namespace>.index.watch beside its <namespace>.index.list: it answers
// when a snapshot is swapped in), not at the next read. Then the reads asked in the last ten
// minutes read their stores' versions again, and those whose stores moved run again in the
// background (rerunAfter), so the first page after a commit finds them kept rather than paying
// the miss. A server that has no watch method, or is down, is asked again after 1, 2, 5, 10, then
// 30 s; nothing else changes (the next read notices a move, as before).

// WatchWait is how long one watch call waits on the server for a move before it is made again.
const WatchWait = 25 * time.Second

var watchBackoff = []time.Duration{time.Second, 2 * time.Second, 5 * time.Second, 10 * time.Second, 30 * time.Second}

type watches struct {
	mu      sync.Mutex
	running map[versionSource]bool
}

// watchSources keeps one watch running for each version source the table declares, read again
// when the table is (every CheckEvery, at most), until ctx ends.
func (s *Server) watchSources(ctx context.Context) {
	select {
	case <-s.loaded:
	case <-ctx.Done():
		return
	}
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	for {
		if t := s.current(ctx); t != nil {
			for _, src := range t.versionSources() {
				s.watch.mu.Lock()
				if s.watch.running == nil {
					s.watch.running = map[versionSource]bool{}
				}
				if !s.watch.running[src] {
					s.watch.running[src] = true
					go s.watchSource(ctx, src)
				}
				s.watch.mu.Unlock()
			}
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
	}
}

// declares is whether the table now has src among its version sources (nil: loading, so yes)
func (s *Server) declares(ctx context.Context, src versionSource) bool {
	t := s.current(ctx)
	if t == nil {
		return true
	}
	for _, v := range t.versionSources() {
		if v == src {
			return true
		}
	}
	return false
}

// watchSource asks src's watch method until ctx ends or the table no longer names src; each
// answer whose count moved reads the recent reads' versions again
func (s *Server) watchSource(ctx context.Context, src versionSource) {
	defer func() {
		s.watch.mu.Lock()
		delete(s.watch.running, src)
		s.watch.mu.Unlock()
	}()
	method := strings.TrimSuffix(src.Method, ".list") + ".watch"
	fails := 0
	var after *uint64
	for ctx.Err() == nil && s.declares(ctx, src) {
		params := []byte(`{}`)
		if after != nil {
			params, _ = json.Marshal(map[string]any{"after": *after, "wait": WatchWait.Seconds()})
		}
		res, ok := call(ctx, src.Socket, method, params, WatchWait+s.ForwardTimeout)
		var w struct {
			Moved *uint64 `json:"moved"`
		}
		if ok && (json.Unmarshal(res, &w) != nil || w.Moved == nil) {
			ok = false
		}
		if !ok {
			d := watchBackoff[min(fails, len(watchBackoff)-1)]
			fails++
			after = nil // the server may be another since: its count starts again
			select {
			case <-time.After(d):
			case <-ctx.Done():
			}
			continue
		}
		fails = 0
		if after != nil && *w.Moved != *after {
			s.refreshRecent(ctx)
		}
		after = w.Moved
	}
}

// refreshRecent reads the versions of the stores the recent reads name again; the reads of a
// store that moved run again in the background (rerunAfter)
func (s *Server) refreshRecent(ctx context.Context) {
	type ask struct {
		t     *Table
		names []string
		up    bool
	}
	c := &s.cache
	c.mu.Lock()
	now := time.Now()
	seen := map[string]bool{}
	var asks []ask
	for _, rr := range c.recent {
		if now.Sub(rr.at) > RecentFor {
			continue
		}
		k := strings.Join(rr.names, "\x00")
		if rr.up {
			k += "\x00up"
		}
		if seen[k] {
			continue
		}
		seen[k] = true
		asks = append(asks, ask{rr.p.t, rr.names, rr.up})
	}
	c.mu.Unlock()
	var moved []string
	for _, a := range asks {
		if _, m, ok := s.versions(ctx, a.t, a.names, a.up); ok {
			moved = append(moved, m...)
		}
	}
	s.mu.Lock()
	s.stats.Watched++
	s.mu.Unlock()
	if len(moved) > 0 {
		s.rerunAfter(moved, "")
	}
}
