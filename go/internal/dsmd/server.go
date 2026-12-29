package dsmd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// dsmd's socket (keel's contract 1-2, lifeboat Q4): one, the reads', mode 0600 in a 0700
// directory, speaking the toolkit API's wire (anfs rpc's, anfsd's internal/rpc): JSON-RPC 2.0, a
// request per line, a response per line, several in flight on one connection, each answered
// when ready. A {"token":...} first line is read and skipped: the socket's mode is the grant.
// Never TCP: a container or another host reaches it only through anfsd. No write method: a
// write is the tool's until dsmd's writes (after zinc).

// Error codes: JSON-RPC's and the tools' exit codes; 69 (unavailable) is "not answered here":
// the caller runs the tool, whose answer (and error) is the one.
const (
	CodeParse       = -32700
	CodeInvalid     = -32600
	CodeNoMethod    = -32601
	CodeInternal    = -32603
	CodeUnavailable = 69
)

// RPCError is an error answered.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string { return fmt.Sprintf("%s (%d)", e.Message, e.Code) }

// unequal is a read dsmd does not answer equal to the tool: 69, the tool's run answers it.
type unequal string

func (u unequal) Error() string { return "not answered here: " + string(u) }

// Method is one of dsmd's.
type Method struct {
	Summary string
	Run     func(ctx context.Context, p Params) (json.RawMessage, error)
}

// Params is a request's params, by name.
type Params map[string]json.RawMessage

func isNull(raw json.RawMessage) bool { return len(raw) == 0 || string(bytes.TrimSpace(raw)) == "null" }

// only: a param not named is not answered here (a null one is as none, as the API maps it).
func (p Params) only(names ...string) error {
	for k, v := range p {
		if isNull(v) {
			continue
		}
		ok := false
		for _, n := range names {
			ok = ok || n == k
		}
		if !ok {
			return unequal("param " + k + ": the tool's")
		}
	}
	return nil
}

// str is a string param ("" absent); anything else is not answered here.
func (p Params) str(k string) (string, error) {
	raw, ok := p[k]
	if !ok || isNull(raw) {
		return "", nil
	}
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return "", unequal("param " + k + ": not a string")
	}
	if s == "" {
		return "", unequal("param " + k + ": empty")
	}
	return s, nil
}

// strs is a param that is a string or a list of strings.
func (p Params) strs(k string) ([]string, error) {
	raw, ok := p[k]
	if !ok || isNull(raw) {
		return nil, nil
	}
	var list []string
	if json.Unmarshal(raw, &list) == nil {
		for _, s := range list {
			if s == "" {
				return nil, unequal("param " + k + ": an empty value")
			}
		}
		return list, nil
	}
	s, err := p.str(k)
	if err != nil {
		return nil, err
	}
	return []string{s}, nil
}

func (p Params) flag(k string) (bool, error) {
	raw, ok := p[k]
	if !ok || isNull(raw) {
		return false, nil
	}
	var b bool
	if json.Unmarshal(raw, &b) != nil {
		return false, unequal("param " + k + ": not a boolean")
	}
	return b, nil
}

// Server answers the socket.
type Server struct {
	Eng     *Engine
	Logf    func(string, ...any)
	Version string // dsmd's, for rpc.discover
	methods map[string]Method
	once    sync.Once
}

func (s *Server) init() {
	s.once.Do(func() {
		if s.Logf == nil {
			s.Logf = func(string, ...any) {}
		}
		s.methods = s.table()
	})
}

// Methods is the method table (rpc.discover's).
func (s *Server) Methods() map[string]Method { s.init(); return s.methods }

// DefaultSocket is dsmd's socket, the paths register's entry (the kernel's distro/lib/anfs/paths:
// socket, base runtime, sockets/<name>): the runtime base is ANFS_RUNTIME_HOME, else
// $XDG_RUNTIME_DIR/anfs, else the state base (ANFS_STATE_HOME, else $XDG_STATE_HOME/anfs, else
// ~/.local/state/anfs: macOS, which has no runtime directory); then sockets/dsmd.sock.
func DefaultSocket(getenv func(string) string) string {
	base := getenv("ANFS_RUNTIME_HOME")
	if base == "" {
		if d := getenv("XDG_RUNTIME_DIR"); d != "" {
			base = filepath.Join(d, "anfs")
		}
	}
	if base == "" {
		base = getenv("ANFS_STATE_HOME")
	}
	if base == "" {
		st := getenv("XDG_STATE_HOME")
		if st == "" {
			home := getenv("HOME")
			if home == "" {
				home, _ = os.UserHomeDir()
			}
			st = filepath.Join(home, ".local", "state")
		}
		base = filepath.Join(st, "anfs")
	}
	return filepath.Join(base, "sockets", "dsmd.sock")
}

// Listen opens the socket at path (its directory made 0700, the socket 0600) and answers it
// until ctx ends. A path another dsmd answers on is never taken; a stale one is replaced.
func (s *Server) Listen(ctx context.Context, path string) (func(), error) {
	s.init()
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	_ = os.Chmod(dir, 0o700)
	if c, err := net.DialTimeout("unix", path, 200*time.Millisecond); err == nil {
		_ = c.Close()
		return nil, fmt.Errorf("%s: another dsmd answers there", path)
	}
	_ = os.Remove(path)
	l, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	_ = os.Chmod(path, 0o600)
	go s.accept(ctx, l)
	return func() { _ = l.Close() }, nil
}

func (s *Server) accept(ctx context.Context, l net.Listener) {
	go func() { <-ctx.Done(); l.Close() }()
	for {
		c, err := l.Accept()
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			s.Serve(ctx, c, c)
		}()
	}
}

type lineWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lineWriter) send(b []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = l.w.Write(b)
}

// Serve answers r's lines on w until r ends.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) {
	s.init()
	out := &lineWriter{w: w}
	rd := bufio.NewReaderSize(r, 64<<10)
	var wg sync.WaitGroup
	defer wg.Wait()
	first := true
	for {
		line, err := rd.ReadBytes('\n')
		line = bytes.TrimSpace(line)
		if len(line) > 0 {
			skip := false
			if first {
				first = false
				var tok map[string]json.RawMessage
				if json.Unmarshal(line, &tok) == nil && len(tok) == 1 && tok["token"] != nil {
					skip = true
				}
			}
			if !skip {
				req := append([]byte(nil), line...)
				wg.Add(1)
				go func() {
					defer wg.Done()
					if resp := s.Handle(ctx, req); resp != nil {
						out.send(resp)
					}
				}()
			}
		}
		if err != nil {
			return
		}
	}
}

// Handle is one request line's response line (nil for a notification).
func (s *Server) Handle(ctx context.Context, line []byte) []byte {
	s.init()
	var req struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(line, &req); err != nil {
		return respond(json.RawMessage("null"), nil, &RPCError{Code: CodeParse, Message: "parse error: " + err.Error()})
	}
	id := req.ID
	if len(id) == 0 {
		return nil // a notification: nothing run, nothing answered
	}
	if req.JSONRPC != "2.0" || req.Method == "" {
		return respond(id, nil, &RPCError{Code: CodeInvalid, Message: `invalid request: jsonrpc "2.0" and a method`})
	}
	var p Params
	if len(req.Params) > 0 && string(req.Params) != "null" {
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return respond(id, nil, &RPCError{Code: CodeInvalid, Message: "invalid request: params is an object"})
		}
	}
	m, ok := s.methods[req.Method]
	if !ok {
		return respond(id, nil, &RPCError{Code: CodeNoMethod, Message: "no method " + req.Method + " (rpc.discover lists dsmd's)"})
	}
	res, err := s.run(ctx, m, p)
	return respond(id, res, err)
}

func (s *Server) run(ctx context.Context, m Method, p Params) (res json.RawMessage, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &RPCError{Code: CodeInternal, Message: fmt.Sprintf("a fault: %v", r)}
		}
	}()
	return m.Run(ctx, p)
}

func respond(id json.RawMessage, res json.RawMessage, err error) []byte {
	var b bytes.Buffer
	b.WriteString(`{"jsonrpc":"2.0","id":`)
	b.Write(id)
	if err != nil {
		enc, _ := json.Marshal(toRPC(err))
		b.WriteString(`,"error":`)
		b.Write(enc)
	} else {
		b.WriteString(`,"result":`)
		b.Write(res)
	}
	b.WriteString("}\n")
	return b.Bytes()
}

func toRPC(err error) *RPCError {
	var re *RPCError
	var ue unequal
	switch {
	case errors.As(err, &re):
		return re
	case errors.As(err, &ue):
		return &RPCError{Code: CodeUnavailable, Message: err.Error(), Data: json.RawMessage(`{"state":"not answered here"}`)}
	}
	// not loaded, no such store, dsm failed, a store in doubt: the tool's path (a fault is the
	// one internal error: run's)
	return &RPCError{Code: CodeUnavailable, Message: err.Error(), Data: json.RawMessage(`{"state":"not loaded"}`)}
}

func marshal(v any) (json.RawMessage, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

// snap is the snapshot of the store a read names (store, else space), made fresh first with
// fresh: true (dsmd's own param), held until release.
func (s *Server) snap(ctx context.Context, p Params) (*Store, *Snapshot, func(), error) {
	store, err := p.str("store")
	if err != nil {
		return nil, nil, nil, err
	}
	space, err := p.str("space")
	if err != nil {
		return nil, nil, nil, err
	}
	fresh, err := p.flag("fresh")
	if err != nil {
		return nil, nil, nil, err
	}
	info, err := s.Eng.Resolve(ctx, store, space)
	if err != nil {
		return nil, nil, nil, err
	}
	st, err := s.Eng.Store(ctx, info)
	if err != nil {
		return nil, nil, nil, err
	}
	if fresh {
		if err := st.Fresh(ctx); err != nil {
			return nil, nil, nil, err
		}
	}
	sn, release, err := st.Snap()
	if err != nil {
		return nil, nil, nil, err
	}
	return st, sn, release, nil
}

// notHere is a method a package declares served by dsmd that dsmd does not answer equal yet:
// always 69, the tool's run answers it.
func notHere(name string) Method {
	return Method{Summary: name + ": the tool's (not answered equal here yet)", Run: func(context.Context, Params) (json.RawMessage, error) {
		return nil, unequal(name)
	}}
}

func (s *Server) table() map[string]Method {
	m := map[string]Method{}
	m["rpc.discover"] = Method{Summary: "dsmd's methods", Run: func(context.Context, Params) (json.RawMessage, error) {
		names := make([]string, 0, len(s.methods))
		for n := range s.methods {
			names = append(names, n)
		}
		sort.Strings(names)
		var ms []map[string]string
		for _, n := range names {
			ms = append(ms, map[string]string{"name": n, "summary": s.methods[n].Summary, "x-anfs-grant": "read"})
		}
		return marshal(map[string]any{"openrpc": "1.3.2", "info": map[string]string{"title": "dsmd", "version": s.Version}, "methods": ms})
	}}
	m["dsm.store.list"] = Method{Summary: "dsm store list --json: every store (scope host), or --store's", Run: s.storeList}
	m["dsm.index.list"] = Method{Summary: "the versions of the stores named, loaded and sure (contract 3)", Run: s.indexList}
	m["dsm.index.watch"] = Method{Summary: "answers when a store's version moves: the snapshots swapped in so far (anfsd's)", Run: s.indexWatch}
	m["dsm.record.list"] = Method{Summary: "dsm record list --json: --type, --where, --keys, or a tool's view (view)", Run: s.recordList}
	m["dsm.question.list"] = Method{Summary: "dsm question list --json: a store's questions, a record's, --state's", Run: s.questionList}
	for _, n := range []string{"dsm.record.show", "dsm.record.resolve", "dsm.store.show", "dsm.index"} {
		m[n] = notHere(n)
	}
	return m
}

// dsm.store.list: dsm store list --json as of its last run, read again when one of the files dsm
// reads it from changed. Every store only in scope host (no store named otherwise); --store: its
// row, the one store it names.
func (s *Server) storeList(ctx context.Context, p Params) (json.RawMessage, error) {
	if err := p.only("store"); err != nil {
		return nil, err
	}
	name, err := p.str("store")
	if err != nil {
		return nil, err
	}
	c, err := s.Eng.Catalog(ctx, true)
	if err != nil {
		return nil, err
	}
	if name == "" {
		if s.Eng.Scope.Kind != "host" || c.out == nil {
			return nil, unequal("every store: scope host only")
		}
		return c.out, nil
	}
	info, err := s.Eng.Resolve(ctx, name, "")
	if err != nil {
		return nil, err
	}
	for k, i := range c.infos {
		if i.ID == info.ID {
			row, ok := compact(c.rows[k])
			if !ok {
				return nil, unequal("its row")
			}
			return append(append([]byte{'['}, row...), ']'), nil
		}
	}
	return nil, fmt.Errorf("%s: %w", name, ErrNoStore)
}

// dsm.index.list {stores, up}: {versions: {<name as asked>: <version>}}, with up the stores above
// each too, keyed by store id. A store not loaded or not sure is absent (its load started: never
// waited for here); with up, so is a store a store above which is not (or is out of scope): the
// caller keeps nothing it cannot check.
func (s *Server) indexList(ctx context.Context, p Params) (json.RawMessage, error) {
	if err := p.only("stores", "up"); err != nil {
		return nil, err
	}
	names, err := p.strs("stores")
	if err != nil {
		return nil, err
	}
	up, err := p.flag("up")
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	if len(names) == 0 {
		return marshal(map[string]any{"versions": out})
	}
	version := func(info StoreInfo) (string, bool) {
		st := s.Eng.store(info)
		if !st.Sure() {
			return "", false
		}
		sn, release, err := st.Snap()
		if err != nil {
			return "", false
		}
		defer release()
		return sn.Version, true
	}
	c, err := s.Eng.Catalog(ctx, false)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		info, err := s.Eng.Resolve(ctx, name, "")
		if err != nil {
			if info, err = s.Eng.Resolve(ctx, "", name); err != nil {
				continue
			}
		}
		v, ok := version(info)
		above := map[string]string{}
		seen := map[string]bool{info.ID: true}
		for cur := info; ok && up && cur.Up != nil && *cur.Up != ""; {
			var next *StoreInfo
			for k := range c.infos {
				if c.infos[k].SourceID == *cur.Up || c.infos[k].ID == *cur.Up {
					next = &c.infos[k]
				}
			}
			if next == nil {
				break // not here: the tool's --up ends there too
			}
			if seen[next.ID] {
				break
			}
			if !s.visible(info, *next) {
				ok = false
				break
			}
			seen[next.ID] = true
			var av string
			if av, ok = version(*next); ok {
				above[next.ID] = av
			}
			cur = *next
		}
		if !ok {
			continue
		}
		out[name] = v
		for k, av := range above {
			out[k] = av
		}
	}
	return marshal(map[string]any{"versions": out})
}

// WatchMost is the longest dsm.index.watch waits (its wait param's ceiling).
const WatchMost = 60 * time.Second

// dsm.index.watch {after, wait}: {moved: N}, the snapshots swapped in so far, every store's
// (each a version moved). With after, answered once more than after were (a store's version
// moved since the caller's last), or after wait seconds (default and at most 60) as it is;
// without, at once. anfsd's, not a tool's: it learns of a moved version as it moves and reads
// the versions again (dsm.index.list), rather than at the next read (anfs-a58qo).
func (s *Server) indexWatch(ctx context.Context, p Params) (json.RawMessage, error) {
	if err := p.only("after", "wait"); err != nil {
		return nil, err
	}
	var after, wait *float64
	for k, v := range map[string]**float64{"after": &after, "wait": &wait} {
		raw, ok := p[k]
		if !ok || isNull(raw) {
			continue
		}
		var n float64
		if json.Unmarshal(raw, &n) != nil || n < 0 {
			return nil, &RPCError{Code: -32602, Message: "invalid params: " + k + " is a number, 0 or more"}
		}
		*v = &n
	}
	if after == nil {
		return marshal(map[string]any{"moved": s.Eng.Moved()})
	}
	d := WatchMost
	if wait != nil && time.Duration(*wait*float64(time.Second)) < d {
		d = time.Duration(*wait * float64(time.Second))
	}
	return marshal(map[string]any{"moved": s.Eng.WaitMoved(ctx, uint64(*after), d)})
}

// visible is whether a read of store from may see store other (the scope, contract 6).
func (s *Server) visible(from, other StoreInfo) bool {
	switch s.Eng.Scope.Kind {
	case "host":
		return true
	case "space":
		return from.ID == other.ID
	}
	return from.Org() == other.Org()
}

// dsm.record.list: dsm record list --json's --type, --where, --keys (front matter keys, body),
// or a tool's declared view (view: --where and --keys over its rows' JSON). --up, --at, --sql, a
// table filter, a page, a directory: the tool's.
func (s *Server) recordList(ctx context.Context, p Params) (json.RawMessage, error) {
	if err := p.only("store", "space", "type", "where", "keys", "view", "fresh"); err != nil {
		return nil, err
	}
	types, err := p.strs("type")
	if err != nil {
		return nil, err
	}
	lines, err := p.strs("where")
	if err != nil {
		return nil, err
	}
	var where []Where
	for _, l := range lines {
		w, err := ParseWhere(l)
		if err != nil {
			return nil, err
		}
		where = append(where, w)
	}
	keysv, err := p.str("keys")
	if err != nil {
		return nil, err
	}
	view, err := p.str("view")
	if err != nil {
		return nil, err
	}
	if view != "" && len(types) > 0 {
		return nil, unequal("view with type: the tool's")
	}
	var keys []string
	var body bool
	if view != "" {
		keys, err = ParseViewKeys(keysv)
	} else {
		keys, body, err = ParseKeys(keysv)
	}
	if err != nil {
		return nil, err
	}
	st, sn, release, err := s.snap(ctx, p)
	if err != nil {
		return nil, err
	}
	defer release()
	var out string
	if view != "" {
		out, err = st.ViewList(ctx, sn, ViewQuery{Tool: view, Where: where, Keys: keys, Project: keysv != ""})
	} else {
		var ts []string
		if ts, err = sn.TypesOf(types); err != nil {
			return nil, err
		}
		out, err = st.List(sn, ListQuery{Types: ts, Where: where, Keys: keys, Body: body})
	}
	if err != nil {
		return nil, err
	}
	return json.RawMessage(out), nil
}

// dsm.question.list: dsm question list --json, a store's, a record's (id: a record's id, as it
// is), --state's.
func (s *Server) questionList(ctx context.Context, p Params) (json.RawMessage, error) {
	if err := p.only("store", "space", "id", "state", "fresh"); err != nil {
		return nil, err
	}
	id, err := p.str("id")
	if err != nil {
		return nil, err
	}
	sv, err := p.str("state")
	if err != nil {
		return nil, err
	}
	var states []string
	for _, w := range strings.Fields(strings.ReplaceAll(sv, ",", " ")) {
		ok := false
		for _, q := range QuestionStates {
			ok = ok || q == w
		}
		if !ok {
			return nil, unequal("state " + w + ": dsm's usage error")
		}
		states = append(states, w)
	}
	if strings.ContainsAny(id, ":#/") {
		return nil, unequal("id " + id + ": the tool resolves it")
	}
	st, sn, release, err := s.snap(ctx, p)
	if err != nil {
		return nil, err
	}
	defer release()
	if id != "" && !sn.HasID(id) {
		return nil, unequal("id " + id + ": no record has it as its id (the tool resolves it)")
	}
	out, err := st.Questions(sn, id, states)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(out), nil
}
