// Package dsmd is the store engine kept resident (lifeboat, anfs-sujq3; keel, anfs-klmu0): per
// document store a snapshot of dsm's SQLite index in memory (lifeboat Q7: the same schema, the tools'
// views run over it as over the file), loaded from the index dsm keeps (`dsm index`, the one code
// that builds it), swapped whole after a refresh, never half of one. Read only: its writes come
// after zinc (anfs-o3ny7).
//
// It answers only what it answers equal to the tool: every result is what `dsm <command> --json`
// prints, as anfs rpc returns it; a params shape it cannot answer equal, a store it is unsure of,
// is error 69 ("not answered here"), and the caller (anfsd) runs the tool.
package dsmd

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Scope is what a read may see across stores (contract 6, lifeboat Q3: machine.yml's
// dsmd.scope): host, every store of the machine; organisation (the default), only the stores of
// the named store's organisation; space, the store alone. One dsmd per user per host whatever it
// is: a read of one store is answered for any store of the host.
type Scope struct {
	Kind  string `json:"kind"`  // host, organisation or space
	Where string `json:"where"` // where the setting was read
}

// StoreInfo is one store as dsm store list --json gives it.
type StoreInfo struct {
	ID       string                     `json:"id"`
	Label    string                     `json:"store"`
	Space    *string                    `json:"space"`
	SourceID string                     `json:"source_id"`
	Source   string                     `json:"source"`
	Settings string                     `json:"settings"`
	Prefix   string                     `json:"prefix"`
	Up       *string                    `json:"up"`
	Spaces   map[string]json.RawMessage `json:"spaces"`
}

// SpaceID is the store's space ("" none).
func (i StoreInfo) SpaceID() string {
	if i.Space == nil || *i.Space == "-" {
		return ""
	}
	return *i.Space
}

// Org is the store's organisation: its space's first word, else its repository id's.
func (i StoreInfo) Org() string {
	s := i.SpaceID()
	if s == "" {
		s = i.SourceID
	}
	o, _, _ := strings.Cut(s, "/")
	return o
}

// Engine holds the stores, each loaded on its first ask.
type Engine struct {
	Env   []string // the tools' environment (dsm, git)
	Dsm   string   // dsm's executable ("dsm")
	Scope Scope
	Logf  func(string, ...any)
	// Reconcile is how often a loaded store's fingerprint is compared with git's (30 s)
	Reconcile time.Duration
	// Debounce is how long file events gather before a refresh (100 ms)
	Debounce time.Duration
	// NoWatch: no file events (tests of the reconcile alone)
	NoWatch bool

	mu     sync.Mutex
	stores map[string]*Store
	gen    atomic.Uint64
	ctx    context.Context
	cancel context.CancelFunc

	catMu sync.Mutex // one catalog load at a time
	cat   atomic.Pointer[catalog]

	viewMu sync.Mutex
	views  *viewSet

	movedMu sync.Mutex
	movedN  uint64        // the snapshots swapped in so far, every store's (a version moved)
	movedCh chan struct{} // closed, and made again, at each: what WaitMoved waits on
}

// Moved is how many snapshots were swapped in so far (each a store's version moved).
func (e *Engine) Moved() uint64 {
	e.movedMu.Lock()
	defer e.movedMu.Unlock()
	return e.movedN
}

// moved counts a swap and wakes WaitMoved's waiters.
func (e *Engine) moved() {
	e.movedMu.Lock()
	defer e.movedMu.Unlock()
	e.movedN++
	if e.movedCh != nil {
		close(e.movedCh)
		e.movedCh = nil
	}
}

// WaitMoved waits until more than after snapshots were swapped in, at most d (or ctx's end), and
// is the count then (after itself when nothing moved).
func (e *Engine) WaitMoved(ctx context.Context, after uint64, d time.Duration) uint64 {
	t := time.NewTimer(d)
	defer t.Stop()
	for {
		e.movedMu.Lock()
		n := e.movedN
		if n > after {
			e.movedMu.Unlock()
			return n
		}
		if e.movedCh == nil {
			e.movedCh = make(chan struct{})
		}
		ch := e.movedCh
		e.movedMu.Unlock()
		select {
		case <-ch:
		case <-t.C:
			return n
		case <-ctx.Done():
			return n
		}
	}
}

// Start makes the engine ready; Close stops its watchers and frees its snapshots.
func (e *Engine) Start(ctx context.Context) {
	if e.Dsm == "" {
		e.Dsm = e.lookPath("dsm")
	}
	if e.Logf == nil {
		e.Logf = func(string, ...any) {}
	}
	if e.Reconcile <= 0 {
		e.Reconcile = 30 * time.Second
	}
	if e.Debounce <= 0 {
		e.Debounce = 100 * time.Millisecond
	}
	if e.Env == nil {
		e.Env = os.Environ()
	}
	if e.Scope.Kind == "" {
		e.Scope.Kind = "organisation"
	}
	e.stores = map[string]*Store{}
	e.ctx, e.cancel = context.WithCancel(ctx)
}

func (e *Engine) Close() {
	e.cancel()
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, s := range e.stores {
		s.close()
	}
}

func (e *Engine) getenv(k string) string {
	for i := len(e.Env) - 1; i >= 0; i-- {
		if v, ok := strings.CutPrefix(e.Env[i], k+"="); ok {
			return v
		}
	}
	return ""
}

// lookPath is name's first executable on the tools' PATH (Env's: exec's own lookup reads the
// process's), else name as it is (no Env: the process's).
func (e *Engine) lookPath(name string) string {
	if e.Env == nil {
		return name
	}
	for _, d := range filepath.SplitList(e.getenv("PATH")) {
		p := filepath.Join(d, name)
		if fi, err := os.Stat(p); d != "" && err == nil && fi.Mode().IsRegular() && fi.Mode()&0o111 != 0 {
			return p
		}
	}
	return name
}

// anfsHome is $ANFS_<KIND>_HOME, else $XDG_<KIND>_HOME/anfs, else ~/<def>/anfs.
func (e *Engine) anfsHome(kind, def string) string {
	if d := e.getenv("ANFS_" + kind + "_HOME"); d != "" {
		return d
	}
	if d := e.getenv("XDG_" + kind + "_HOME"); d != "" {
		return filepath.Join(d, "anfs")
	}
	home := e.getenv("HOME")
	if home == "" {
		home, _ = os.UserHomeDir()
	}
	return filepath.Join(home, def, "anfs")
}

// run runs dsm args... in the tools' environment, its stdout.
func (e *Engine) run(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, e.Dsm, args...)
	cmd.Env = e.Env
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("dsm %s: %s", strings.Join(args, " "), strings.TrimSpace(firstLine(errb.String())+" "+err.Error()))
	}
	return out.Bytes(), nil
}

// dsm runs dsm args... --json, its result (an action's {"result": ...} unwrapped) parsed into v.
func (e *Engine) dsm(ctx context.Context, v any, args ...string) error {
	b, err := e.run(ctx, append(args, "--json")...)
	if err != nil {
		return err
	}
	var wrap struct {
		Result json.RawMessage `json:"result"`
	}
	if json.Unmarshal(b, &wrap) == nil && len(wrap.Result) > 0 {
		b = wrap.Result
	}
	return json.Unmarshal(b, v)
}

func firstLine(s string) string { l, _, _ := strings.Cut(strings.TrimSpace(s), "\n"); return l }

// --- the stores dsm lists -----------------------------------------------------------------

// catalog is dsm store list --json as of one run: its rows as printed (dsm.store.list answers
// them), the stores, the ui's address as dsm reads it (its records' links), and the files whose
// change makes it stale: dsm's own store cache's watched paths (stores.tsv's #w and #a lines),
// dsm's settings files and machine.yml.
type catalog struct {
	out    []byte // dsm store list --json's output, compacted
	rows   []json.RawMessage
	infos  []StoreInfo
	url    string
	stamps map[string]stamp
	at     time.Time
}

type stamp struct {
	mod  time.Time
	size int64
	ok   bool
}

func stampOf(p string) stamp {
	fi, err := os.Stat(p)
	if err != nil {
		return stamp{}
	}
	return stamp{mod: fi.ModTime(), size: fi.Size(), ok: true}
}

func (c *catalog) stale() bool {
	for p, s := range c.stamps {
		if stampOf(p) != s {
			return true
		}
	}
	return false
}

// Catalog is the stores dsm lists; check: read again first when one of its files changed.
func (e *Engine) Catalog(ctx context.Context, check bool) (*catalog, error) {
	if c := e.cat.Load(); c != nil && (!check || !c.stale()) {
		return c, nil
	}
	e.catMu.Lock()
	defer e.catMu.Unlock()
	if c := e.cat.Load(); c != nil && (!check || !c.stale()) {
		return c, nil
	}
	c, err := e.loadCatalog(ctx)
	if err != nil {
		return nil, err
	}
	e.cat.Store(c)
	e.mu.Lock()
	for _, s := range e.stores {
		for i := range c.infos {
			if c.infos[i].ID == s.ID {
				info := c.infos[i]
				s.info.Store(&info)
			}
		}
	}
	e.mu.Unlock()
	return c, nil
}

func (e *Engine) loadCatalog(ctx context.Context) (*catalog, error) {
	c := &catalog{stamps: map[string]stamp{}, at: time.Now()}
	cfg := e.anfsHome("CONFIG", ".config")
	watch := []string{filepath.Join(cfg, "machine.yml"), filepath.Join(cfg, "tools", "dsm", "dsm.env"),
		filepath.Join(cfg, "tools", "dsm", "dsm.local.env")}
	// the paths dsm's own store cache is stale by, as of before the run (a change during it is
	// a change after it)
	cache := filepath.Join(e.anfsHome("CACHE", ".cache"), "tools", "dsm", "stores.tsv")
	pre := map[string]stamp{}
	for _, p := range watch {
		pre[p] = stampOf(p)
	}
	out, err := e.run(ctx, "store", "list", "--json")
	if err != nil {
		return nil, err
	}
	if f, err := os.Open(cache); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 64<<10), 4<<20)
		for sc.Scan() {
			l := sc.Text()
			if !strings.HasPrefix(l, "#") {
				break
			}
			if p, ok := strings.CutPrefix(l, "#w "); ok {
				watch = append(watch, p)
			} else if p, ok := strings.CutPrefix(l, "#a "); ok {
				watch = append(watch, p)
			}
		}
		f.Close()
		watch = append(watch, cache)
	}
	for _, p := range watch {
		if s, ok := pre[p]; ok {
			c.stamps[p] = s
		} else {
			c.stamps[p] = stampOf(p)
		}
	}
	if err := json.Unmarshal(out, &c.rows); err != nil {
		return nil, fmt.Errorf("dsm store list --json: %w", err)
	}
	for _, r := range c.rows {
		var i StoreInfo
		if err := json.Unmarshal(r, &i); err != nil {
			return nil, fmt.Errorf("dsm store list --json: %w", err)
		}
		c.infos = append(c.infos, i)
	}
	if v, ok := compact(out); ok {
		c.out = v
	}
	// the ui's address as dsm reads it (its settings files, the environment over them): its
	// records' url; exit 1 when it has none
	if b, err := e.run(ctx, "config", "show", "ANFS_DSM_UI_URL"); err == nil {
		c.url = strings.TrimRight(string(b), "\n")
	}
	return c, nil
}

func compact(b []byte) ([]byte, bool) {
	var buf bytes.Buffer
	if json.Compact(&buf, b) != nil {
		return nil, false
	}
	return buf.Bytes(), true
}

// ErrNoStore: no store on the host has that name.
var ErrNoStore = errors.New("no such store here")

// Resolve is the store a read names as the tools take it: store (its id, wsm repository id or
// label) or space (the store the space reads as its docs). Neither, both, or a name two stores
// answer to: not answered here.
func (e *Engine) Resolve(ctx context.Context, store, space string) (StoreInfo, error) {
	if (store == "") == (space == "") {
		return StoreInfo{}, unequal("a store or a space, one of them")
	}
	for again := false; ; again = true {
		c, err := e.Catalog(ctx, again)
		if err != nil {
			return StoreInfo{}, err
		}
		var hit []StoreInfo
		for _, i := range c.infos {
			if store != "" && (store == i.ID || store == i.SourceID || store == i.Label) {
				hit = append(hit, i)
			}
			if space != "" {
				if _, ok := i.Spaces[space]; ok {
					hit = append(hit, i)
				}
			}
		}
		switch {
		case len(hit) == 1:
			return hit[0], nil
		case len(hit) > 1:
			return StoreInfo{}, unequal(store + space + ": more than one store answers to it")
		case again:
			return StoreInfo{}, fmt.Errorf("%s: %w", store+space, ErrNoStore)
		}
	}
}

// Store is the store's snapshots, loaded on its first ask; ready when it is loaded and sure.
func (e *Engine) Store(ctx context.Context, info StoreInfo) (*Store, error) {
	s := e.store(info)
	return s, s.ready(ctx)
}

// store is the store's, made (and its first load started) if it is not yet.
func (e *Engine) store(info StoreInfo) *Store {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.stores[info.ID]
	if s == nil {
		s = &Store{ID: info.ID, eng: e, kick: make(chan struct{}, 1), loaded: make(chan struct{})}
		s.info.Store(&info)
		e.stores[info.ID] = s
		go s.run(e.ctx)
	}
	return s
}

// Loaded is the stores asked for so far.
func (e *Engine) Loaded() []*Store {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]*Store, 0, len(e.stores))
	for _, s := range e.stores {
		out = append(out, s)
	}
	return out
}

// --- a snapshot ---------------------------------------------------------------------------

// Snapshot is a store's index as of one moment: an image of its bytes that readers' connections
// share read-only; immutable, retired when a newer one is swapped in and freed when its last
// reader is done.
type Snapshot struct {
	Gen     uint64
	Version string
	Finger  string
	Built   time.Time
	Records int      // its records, the documents apart (dsm index's count)
	Types   []string // the record types dsm keeps (dsm index's rules: their kinds, dsm's order)

	rules   rules // dsm index's rules of the record types: their nouns, roles, schema types
	spec    *spec // the records' tables' spec the index was built from (nil: none to read)
	img     *Image
	mu      sync.Mutex
	refs    int
	retired bool
	pool    []*Conn
	cache   sync.Map // a read's key: its answer (the snapshot never changes)
}

const poolMax = 4

// newSnapshot is a snapshot of img, dsm index's db and rules beside it; an index of a schema
// other than the one dsmd's SQL is written for (IndexSchema) is refused: its reads are the tool's.
func newSnapshot(e *Engine, img *Image, db string, r rules) (*Snapshot, error) {
	s := &Snapshot{Gen: e.gen.Add(1), img: img, Built: time.Now(), rules: r}
	c, err := OpenImage(img)
	if err != nil {
		return nil, err
	}
	if v, _ := c.Value("SELECT coalesce((SELECT value FROM internal_metadata WHERE key = 'schema_version'), '')"); v != IndexSchema {
		c.Close()
		return nil, fmt.Errorf("the index is of schema %s, dsmd's reads are written for %s (dsmd is behind dsm: its reads are the tool's)", cmp.Or(v, "none"), IndexSchema)
	}
	if s.Version, err = versionOf(c); err != nil {
		c.Close()
		return nil, err
	}
	n, _ := c.Value("SELECT count(*) FROM records WHERE type <> 'docs'")
	fmt.Sscan(n, &s.Records)
	for _, k := range r.Kinds {
		s.Types = append(s.Types, k.Kind)
	}
	types, _ := c.Value("SELECT coalesce((SELECT value FROM internal_metadata WHERE key = 'types'), '')")
	s.spec = loadSpec(db, schemaKey(types))
	s.pool = append(s.pool, c)
	return s, nil
}

func (s *Snapshot) acquire() {
	s.mu.Lock()
	s.refs++
	s.mu.Unlock()
}

func (s *Snapshot) release() {
	s.mu.Lock()
	s.refs--
	free := s.retired && s.refs == 0
	s.mu.Unlock()
	if free {
		s.free()
	}
}

func (s *Snapshot) retire() {
	s.mu.Lock()
	s.retired = true
	free := s.refs == 0
	s.mu.Unlock()
	if free {
		s.free()
	}
}

func (s *Snapshot) free() {
	s.mu.Lock()
	pool := s.pool
	s.pool = nil
	img := s.img
	s.img = nil
	s.mu.Unlock()
	for _, c := range pool {
		c.Close()
	}
	if img != nil {
		img.Free()
	}
}

// With runs fn on a connection of the snapshot (its TEMP schema cleared after).
func (s *Snapshot) With(fn func(*Conn) error) error {
	s.mu.Lock()
	var c *Conn
	if n := len(s.pool); n > 0 {
		c = s.pool[n-1]
		s.pool = s.pool[:n-1]
	}
	img := s.img
	s.mu.Unlock()
	if c == nil {
		if img == nil {
			return errors.New("snapshot freed")
		}
		var err error
		if c, err = OpenImage(img); err != nil {
			return err
		}
	}
	err := fn(c)
	if c.ResetTemp() != nil {
		c.Close()
		return err
	}
	s.mu.Lock()
	if len(s.pool) < poolMax && s.img != nil {
		s.pool = append(s.pool, c)
		c = nil
	}
	s.mu.Unlock()
	if c != nil {
		c.Close()
	}
	return err
}

// Cached is the answer kept for key on this snapshot, else make's (kept when it did not fail):
// the snapshot never changes, so an answer once made is the answer (never stale).
func (s *Snapshot) Cached(key string, make func() (string, error)) (string, error) {
	if v, ok := s.cache.Load(key); ok {
		return v.(string), nil
	}
	v, err := make()
	if err == nil {
		s.cache.Store(key, v)
	}
	return v, err
}

func cacheKey(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// --- a store ------------------------------------------------------------------------------

// Store is one store's snapshots and its refreshes.
type Store struct {
	ID   string
	info atomic.Pointer[StoreInfo]
	eng  *Engine

	cur     atomic.Pointer[Snapshot]
	lmu     sync.Mutex    // loads, one at a time
	kick    chan struct{} // a refresh asked for (coalesced)
	loaded  chan struct{} // closed after the first load (ok or not)
	loadErr atomic.Pointer[error]
	unknown atomic.Bool // a lost event, a failed refresh, a fault: "not loaded" until reloaded
	force   atomic.Bool // a refresh asked for whatever the content (Refresh), not only on a change

	statMu     sync.Mutex
	repos      []string // the counted repos' directories (from the index)
	LastRescan time.Time
	Refreshes  int
	Unchanged  int       // file events that changed no content: no refresh
	LoadBegan  time.Time // when the last load began
	LastReason string
}

// Info is the store as dsm lists it now.
func (s *Store) Info() StoreInfo { return *s.info.Load() }

// ErrNotLoaded: the store is not one dsmd is sure of now (the caller takes the tool's path).
var ErrNotLoaded = errors.New("not loaded")

func (s *Store) ready(ctx context.Context) error {
	select {
	case <-s.loaded:
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.unknown.Load() || s.cur.Load() == nil {
		if p := s.loadErr.Load(); p != nil {
			return fmt.Errorf("%s: %w (%v)", s.ID, ErrNotLoaded, *p)
		}
		return fmt.Errorf("%s: %w", s.ID, ErrNotLoaded)
	}
	return nil
}

// Sure is whether the store is loaded and sure now (no wait).
func (s *Store) Sure() bool {
	select {
	case <-s.loaded:
	default:
		return false
	}
	return !s.unknown.Load() && s.cur.Load() != nil
}

// Snap is the current snapshot, held until release.
func (s *Store) Snap() (*Snapshot, func(), error) {
	if s.unknown.Load() {
		return nil, nil, fmt.Errorf("%s: %w", s.ID, ErrNotLoaded)
	}
	for {
		sn := s.cur.Load()
		if sn == nil {
			return nil, nil, fmt.Errorf("%s: %w", s.ID, ErrNotLoaded)
		}
		sn.acquire()
		if s.cur.Load() == sn {
			return sn, sn.release, nil
		}
		sn.release() // swapped meanwhile: take the newer
	}
}

func (s *Store) swap(n *Snapshot) {
	if old := s.cur.Swap(n); old != nil {
		old.retire()
	}
	s.unknown.Store(false)
	s.eng.moved()
}

func (s *Store) close() {
	if old := s.cur.Swap(nil); old != nil {
		old.retire()
	}
}

// Refresh asks for a refresh (dsm index, then the snapshot loaded again from its file), coalesced.
func (s *Store) Refresh(reason string) {
	s.force.Store(true)
	s.ask(reason)
}

// Changed asks for a refresh if the store's content differs from its snapshot's (file events:
// the fingerprint compared first, so an event that changed nothing reloads nothing), coalesced.
func (s *Store) Changed(reason string) { s.ask(reason) }

func (s *Store) ask(reason string) {
	s.statMu.Lock()
	s.LastReason = reason
	s.statMu.Unlock()
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

// Rescan marks the store unknown (a lost event) and refreshes it.
func (s *Store) Rescan(reason string) {
	s.unknown.Store(true)
	s.statMu.Lock()
	s.LastRescan = time.Now()
	s.statMu.Unlock()
	s.Refresh(reason)
}

// run is the store's: the first load, then a refresh on each kick and the reconcile's check
// every Reconcile. Every wait blocks (the kick, the ticker).
func (s *Store) run(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			s.eng.Logf("dsmd: %s: a fault: %v (marked unknown)", s.ID, r)
			s.unknown.Store(true)
		}
	}()
	err := s.load(ctx, "first ask", "")
	if err != nil {
		s.loadErr.Store(&err)
		s.unknown.Store(true)
		s.eng.Logf("dsmd: %s: not loaded: %v", s.ID, err)
	}
	close(s.loaded)
	var w *watcher
	if !s.eng.NoWatch {
		w = startWatch(ctx, s)
		if w != nil {
			defer w.close()
		}
	}
	tick := time.NewTicker(s.eng.Reconcile)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.kick:
			pre := ""
			if !s.force.Swap(false) && s.Sure() {
				f, changed, err := s.check(ctx)
				if err == nil && !changed {
					s.statMu.Lock()
					s.Unchanged++
					s.statMu.Unlock()
					continue
				}
				pre = f
			}
			s.refreshNow(ctx, pre)
		case <-tick.C:
			if f, changed, _ := s.check(ctx); changed || s.unknown.Load() {
				s.statMu.Lock()
				s.LastReason = "the reconcile"
				s.statMu.Unlock()
				s.refreshNow(ctx, f)
			}
		}
	}
}

func (s *Store) refreshNow(ctx context.Context, pre string) {
	defer func() {
		if r := recover(); r != nil {
			s.eng.Logf("dsmd: %s: a fault while refreshing: %v (marked unknown)", s.ID, r)
			s.unknown.Store(true)
		}
	}()
	s.statMu.Lock()
	reason := s.LastReason
	s.statMu.Unlock()
	if err := s.load(ctx, reason, pre); err != nil {
		s.eng.Logf("dsmd: %s: refresh failed: %v (marked unknown)", s.ID, err)
		s.loadErr.Store(&err)
		s.unknown.Store(true)
	}
}

// load brings dsm's index current (dsm index) and loads it into a new snapshot, swapped in
// unless its version is the current one's (then the warm answers stay). pre is the store's
// fingerprint taken just before (the check's), "" none.
func (s *Store) load(ctx context.Context, reason, pre string) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	t0 := time.Now()
	s.statMu.Lock()
	s.LoadBegan = t0
	s.statMu.Unlock()
	// the fingerprint as of before dsm index (a change during it is a change after it: the next
	// check sees it); the counted repos are the last load's, so a first load, or one that
	// changed them, takes it after
	prev := s.Repos()
	if pre == "" && s.cur.Load() != nil {
		pre, _ = s.fingerprint(ctx, prev)
	}
	var idx struct {
		DB      string `json:"db"`
		Version string `json:"version"`
		Rules   rules  `json:"rules"`
	}
	if err := s.eng.dsm(ctx, &idx, "index", "--store", s.ID); err != nil {
		return err
	}
	ti := time.Since(t0)
	img, err := LoadFile(idx.DB)
	if err != nil {
		return err
	}
	n, err := newSnapshot(s.eng, img, idx.DB, idx.Rules)
	if err != nil {
		img.Free()
		return err
	}
	if n.Version != idx.Version {
		s.eng.Logf("dsmd: %s: the index's version %s, dsm said %s (written again since)", s.ID, n.Version, idx.Version)
	}
	var repos []string
	_ = n.With(func(c *Conn) error {
		rows, _ := c.Rows("SELECT path FROM repos WHERE counted = 1 ORDER BY position")
		for _, r := range rows {
			repos = append(repos, r[0])
		}
		return nil
	})
	s.statMu.Lock()
	s.repos = repos
	s.statMu.Unlock()
	if pre != "" && slices.Equal(prev, repos) {
		n.Finger = pre
	} else {
		n.Finger, _ = s.fingerprint(ctx, repos)
	}
	if cur := s.cur.Load(); cur != nil && cur.Version == n.Version && !s.unknown.Load() {
		cur.Finger = n.Finger
		n.retire()
	} else {
		s.swap(n)
	}
	s.unknown.Store(false)
	s.statMu.Lock()
	s.Refreshes++
	s.statMu.Unlock()
	s.eng.Logf("dsmd: %s: loaded (%s): %s, %d records, dsm index %s, total %s", s.ID, reason, n.Version,
		n.Records, ti.Round(time.Millisecond), time.Since(t0).Round(time.Millisecond))
	// the store's settings are in its tree: the catalog (its label, its prefix) read again if
	// they changed
	_, _ = s.eng.Catalog(ctx, true)
	return nil
}

// Check is the reconcile's check: whether git says the store differs from what its snapshot was
// built from (its fingerprint).
func (s *Store) Check(ctx context.Context) (bool, error) {
	_, changed, err := s.check(ctx)
	return changed, err
}

// check is Check's, with the fingerprint now ("" when there is no snapshot or git failed).
func (s *Store) check(ctx context.Context) (string, bool, error) {
	cur := s.cur.Load()
	if cur == nil {
		return "", true, nil
	}
	f, err := s.fingerprint(ctx, s.Repos())
	if err != nil {
		return "", false, err
	}
	return f, f != cur.Finger, nil
}

// fingerprint is what a snapshot is built from: git's (Fingerprint) and the kinds register's,
// by its blob (the record types dsm keeps are the register's, and in the store's version: a
// register read while it was being built kept none, and only its next change undoes that).
func (s *Store) fingerprint(ctx context.Context, repos []string) (string, error) {
	f, err := Fingerprint(ctx, s.eng.Env, s.Info().Source, repos)
	if err != nil {
		return "", err
	}
	k := "-"
	if b, err := os.ReadFile(s.eng.kindsFile()); err == nil {
		k = BlobOf(b)[:12]
	}
	return f + ":" + k, nil
}

// kindsFile is the kinds register's cache, as core's kinds.sh finds it ($ANFS_STATE_HOME/kinds/declared).
func (e *Engine) kindsFile() string {
	return filepath.Join(e.anfsHome("STATE", ".local/state"), "kinds", "declared")
}

// Fresh makes sure (fresh: true): the reconcile's check now, and a refresh before answering
// when it differs.
func (s *Store) Fresh(ctx context.Context) error {
	f, changed, err := s.check(ctx)
	if err != nil || !changed {
		return err
	}
	return s.load(ctx, "fresh: true", f)
}

// Repos is the counted repos' directories now.
func (s *Store) Repos() []string {
	s.statMu.Lock()
	defer s.statMu.Unlock()
	return append([]string(nil), s.repos...)
}
