package rpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"sync"
	"time"
)

// The cache by store version (keel's contract 3-4, lifeboat Q4): a read whose method is declared
// x-anfs-cache: store (forwarded or the tool's) and that names stores (its store param, one or a
// list; space; up adds the stores above) is kept under the versions of those stores read before
// its run, and answered from there while every one is at that version. Never stale: a moved
// version is a miss. One run per key: the others asking meanwhile wait for it. After a version
// moves, the reads asked in the last ten minutes that named a moved store run again in the
// background (each tool run within the run slots), so the page after a save finds them. The key
// is the method, its params canonical (sorted keys), the table's version, the tool's version
// (an upgrade empties it) and the grant. No store named, a param of another shape, or no
// versions (the server that gives them down, a store it is not sure of): no cache, the read
// runs as before.

// RecentFor is how long a read asked counts as recent: run again in the background after a move.
const RecentFor = 10 * time.Minute

// RerunAtOnce is how many of the recent reads run again at once after a move.
const RerunAtOnce = 4

// planned is a request the table answers: its method, params (streaming taken out), the
// connection's grant and the run's
type planned struct {
	t       *Table
	m       *Method
	params  []field
	grant   string // the connection's
	runRead bool   // the run's grant is read
	// doc: rpc.discover with no params, answered with the table's document (discover); no run
	doc json.RawMessage
}

type keptRead struct {
	versions map[string]string
	res      []byte
}

type flight struct {
	done     chan struct{}
	versions map[string]string
	res      []byte
	ok       bool
}

type recentRead struct {
	at    time.Time
	names []string
	up    bool
	vkeys []string // the stores its versions named, last asked
	r     *run
	p     *planned
}

type readCache struct {
	mu        sync.Mutex
	kept      map[string]*keptRead
	flights   map[string]*flight
	recent    map[string]*recentRead
	seen      map[string]string // each store's version last seen
	rerunning map[string]bool
	pruned    time.Time
}

func (c *readCache) init() {
	c.kept = map[string]*keptRead{}
	c.flights = map[string]*flight{}
	c.recent = map[string]*recentRead{}
	c.seen = map[string]string{}
	c.rerunning = map[string]bool{}
}

// storesOf is the stores a read names: its store param (a string or a list of strings) and its
// space param; up, its up flag. ok false: one of them of another shape (no cache).
func storesOf(params []field) (names []string, up bool, ok bool) {
	for _, f := range params {
		raw := bytes.TrimSpace(f.Raw)
		switch f.Key {
		case "store", "space":
			if isNull(raw) {
				continue
			}
			var one string
			if json.Unmarshal(raw, &one) == nil {
				if one == "" {
					return nil, false, false
				}
				names = append(names, one)
				continue
			}
			var many []string
			if f.Key != "store" || json.Unmarshal(raw, &many) != nil {
				return nil, false, false
			}
			for _, s := range many {
				if s == "" {
					return nil, false, false
				}
			}
			names = append(names, many...)
		case "up":
			switch string(raw) {
			case "true":
				up = true
			case "false", "null":
			default:
				return nil, false, false
			}
		}
	}
	return names, up, true
}

// keyOf is a read's key in the cache
func keyOf(p *planned) string {
	fs := append([]field(nil), p.params...)
	sort.SliceStable(fs, func(i, j int) bool { return fs[i].Key < fs[j].Key })
	h := sha256.New()
	for _, part := range []string{p.m.Name, string(paramsJSON(fs)), p.t.Version, p.m.ToolVersion, p.grant} {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func sameVersions(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// versions is the stores' versions now, from the first version source that gives every store
// named (contract 3); moved, the stores whose version is not the one seen last.
func (s *Server) versions(ctx context.Context, t *Table, names []string, up bool) (map[string]string, []string, bool) {
	ps, _ := json.Marshal(map[string]any{"stores": names, "up": up})
	for _, src := range t.versionSources() {
		res, ok := call(ctx, src.Socket, src.Method, ps, s.ForwardTimeout)
		if !ok {
			continue
		}
		var v struct {
			Versions map[string]string `json:"versions"`
		}
		if json.Unmarshal(res, &v) != nil || v.Versions == nil {
			continue
		}
		for _, n := range names {
			if v.Versions[n] == "" {
				return nil, nil, false // a store not loaded or in doubt: no cache
			}
		}
		var moved []string
		s.cache.mu.Lock()
		for k, ver := range v.Versions {
			if was, ok := s.cache.seen[k]; ok && was != ver {
				moved = append(moved, k)
			}
			s.cache.seen[k] = ver
		}
		s.cache.mu.Unlock()
		return v.Versions, moved, true
	}
	return nil, nil, false
}

// answer is a planned read's result, or its failure's response: from the cache when it may be
// kept, else produced
func (s *Server) answer(ctx context.Context, r *run, p *planned) ([]byte, func([]byte) []byte) {
	if p.m.Cache == "store" && p.runRead {
		if names, up, ok := storesOf(p.params); ok && len(names) > 0 {
			if v, moved, ok := s.versions(ctx, p.t, names, up); ok {
				key := keyOf(p)
				s.remember(key, names, up, v, r, p)
				res, fail := s.kept(ctx, key, v, r, p)
				if len(moved) > 0 {
					s.rerunAfter(moved, key)
				}
				return res, fail
			}
		}
	}
	return s.produce(ctx, r, p)
}

// produce is a read's result made now: the server's that serves it, else the tool's run (in a
// run slot)
func (s *Server) produce(ctx context.Context, r *run, p *planned) ([]byte, func([]byte) []byte) {
	if p.m.ServedBy != "" && p.runRead {
		if res, ok := s.forward(ctx, p.t, p.m, p.params); ok {
			return res, nil
		}
	}
	defer s.slot()()
	return r.exec(ctx)
}

// kept is the result kept for key at versions v, else made by one run (others wait for it)
func (s *Server) kept(ctx context.Context, key string, v map[string]string, r *run, p *planned) ([]byte, func([]byte) []byte) {
	c := &s.cache
	c.mu.Lock()
	if e := c.kept[key]; e != nil && sameVersions(e.versions, v) {
		c.mu.Unlock()
		s.countCache(true)
		return e.res, nil
	}
	if f := c.flights[key]; f != nil && sameVersions(f.versions, v) {
		c.mu.Unlock()
		<-f.done
		if f.ok {
			s.countCache(true)
			return f.res, nil
		}
		return s.produce(ctx, r, p)
	}
	f := &flight{done: make(chan struct{}), versions: v}
	c.flights[key] = f
	c.mu.Unlock()
	s.countCache(false)
	res, fail := s.produce(ctx, r, p)
	c.mu.Lock()
	if fail == nil {
		f.res, f.ok = res, true
		if c.flights[key] == f { // a newer flight's result is never overwritten by an older one's
			c.kept[key] = &keptRead{versions: v, res: res}
		}
	}
	if c.flights[key] == f {
		delete(c.flights, key)
	}
	close(f.done)
	c.mu.Unlock()
	return res, fail
}

func (s *Server) countCache(hit bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if hit {
		s.stats.CacheHits++
	} else {
		s.stats.CacheMisses++
	}
}

// remember keeps the read as asked now (for the background run after a move); what is older
// than RecentFor goes, with its kept result
func (s *Server) remember(key string, names []string, up bool, v map[string]string, r *run, p *planned) {
	c := &s.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	vkeys := make([]string, 0, len(v))
	for k := range v {
		vkeys = append(vkeys, k)
	}
	c.recent[key] = &recentRead{at: now, names: names, up: up, vkeys: vkeys, r: r, p: p}
	if now.Sub(c.pruned) < time.Minute {
		return
	}
	c.pruned = now
	for k, rr := range c.recent {
		if now.Sub(rr.at) > RecentFor {
			delete(c.recent, k)
			delete(c.kept, k)
		}
	}
}

// rerunAfter runs again, in the background, the recent reads (but except) that named a store of
// moved
func (s *Server) rerunAfter(moved []string, except string) {
	c := &s.cache
	c.mu.Lock()
	now := time.Now()
	set := map[string]bool{}
	for _, m := range moved {
		set[m] = true
	}
	var keys []string
	for k, rr := range c.recent {
		if k == except || c.rerunning[k] || now.Sub(rr.at) > RecentFor {
			continue
		}
		for _, vk := range rr.vkeys {
			if set[vk] {
				keys = append(keys, k)
				c.rerunning[k] = true
				break
			}
		}
	}
	c.mu.Unlock()
	if len(keys) == 0 {
		return
	}
	// the most recently asked first, RerunAtOnce at a time: the page open now is the one asked
	// again soonest, and a slow tool's read does not hold up the others behind it
	c.mu.Lock()
	sort.SliceStable(keys, func(i, j int) bool { return c.recent[keys[i]].at.After(c.recent[keys[j]].at) })
	c.mu.Unlock()
	work := make(chan string)
	go func() {
		for _, k := range keys {
			work <- k
		}
		close(work)
	}()
	for range min(RerunAtOnce, len(keys)) {
		go func() {
			ctx := context.Background()
			for k := range work {
				c.mu.Lock()
				rr := c.recent[k]
				c.mu.Unlock()
				if rr != nil && s.current(ctx) == rr.p.t {
					if v, _, ok := s.versions(ctx, rr.p.t, rr.names, rr.up); ok {
						s.mu.Lock()
						s.stats.Reruns++
						s.mu.Unlock()
						s.kept(ctx, k, v, rr.r, rr.p)
					}
				}
				c.mu.Lock()
				delete(c.rerunning, k)
				c.mu.Unlock()
			}
		}()
	}
}
