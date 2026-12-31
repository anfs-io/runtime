package rpc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Server answers connections. The zero values are anfsd's: 16 runs at once, the table's time limit.
type Server struct {
	Anfs     string // the anfs executable: anfs __rpctable, and anfs rpc for what the table does not answer
	TokenDir string // $ANFS_STATE_HOME/rpc: token.read, token.write (a TCP connection's first line)
	Env      []string
	Max      int // runs at once over every connection (ANFS_ANFSD_RPC_MAX)
	// Timeout, when set, is a run's default limit over the table's (info.x-anfs-timeout, the CLI's
	// ANFS_RPC_TIMEOUT): a test's. A call asks for more up to its method's; a streaming call has none
	Timeout time.Duration
	Tmp     string // where a run's output is kept until it ends (os.TempDir), unnamed
	// Sweep is where Start removes what gone `anfs rpc` processes left (anfsd: TMPDIR and /tmp;
	// none: nothing is swept): rpc.Sweep
	Sweep []string
	Logf  func(string, ...any)
	// LoadTimeout bounds anfs __rpctable (2 min)
	LoadTimeout time.Duration
	// CheckEvery is how often, at most, a request stats the table's files (5 s)
	CheckEvery time.Duration
	// ForwardTimeout bounds a forward to a resident server and a versions call (2 s)
	ForwardTimeout time.Duration

	once    sync.Once
	slots   chan struct{}
	mu      sync.Mutex
	table   *Table
	loading bool
	// again: a reload asked for while one was running (a source pulled mid-load): read once more
	// after it, since the one running may have read the files before they moved
	again   bool
	loadEnd chan struct{} // closed when the load running now ends (begin makes it)
	failed  time.Time     // the last load that failed: the next is tried 30 s later
	checked time.Time
	loaded  chan struct{} // closed when the first load ends
	stats   Stats
	cache   readCache
	watch   watches
}

// Stats is what the server counts, for its log line and tests: the requests the table answered
// (Fast; Discovered of them rpc.discover's, from the table's document) and the CLI's (Fallback); the reads forwarded to the server that serves them and
// answered there (Forwarded), or refused there and run by the tool (ForwardRefused); the kept
// reads answered from the cache (CacheHits) or run (CacheMisses), and run again in the background
// after a move (Reruns); the moves a version source's watch told of (Watched).
type Stats struct {
	Fast, Fallback, Connections    int64
	Discovered                     int64
	Forwarded, ForwardRefused      int64
	CacheHits, CacheMisses, Reruns int64
	Watched                        int64
}

func (s *Server) init() {
	s.once.Do(func() {
		if s.Max <= 0 {
			s.Max = 16
		}
		if s.LoadTimeout <= 0 {
			s.LoadTimeout = 2 * time.Minute
		}
		if s.CheckEvery <= 0 {
			s.CheckEvery = 5 * time.Second
		}
		if s.ForwardTimeout <= 0 {
			s.ForwardTimeout = ForwardTimeout
		}
		if s.Logf == nil {
			s.Logf = func(string, ...any) {}
		}
		if s.Env == nil {
			s.Env = os.Environ()
		}
		s.Env = runEnv(s.Env)
		s.slots = make(chan struct{}, s.Max)
		s.loaded = make(chan struct{})
		s.cache.init()
	})
}

// runEnv is the environment of every run: anfsd's, less what systemd gave anfsd alone
// (LISTEN_*), with ANFS_RPC=1 (no terminal: a confirm or sudo exits 77) and ANFS_SCOPE_RUN set
// to anfsd's pid (a tool anfsd runs is not the run's first: it lists everything, as under anfs rpc)
func runEnv(env []string) []string {
	out := make([]string, 0, len(env)+2)
	for _, e := range env {
		k, _, _ := strings.Cut(e, "=")
		switch k {
		case "LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES", "ANFS_RPC", "ANFS_SCOPE_RUN", "ANFS_LOG":
			if k == "ANFS_LOG" {
				out = append(out, e) // a read sets its own after it
			}
			continue
		}
		out = append(out, e)
	}
	return append(out, "ANFS_RPC=1", "ANFS_SCOPE_RUN="+strconv.Itoa(os.Getpid()))
}

// Stats says what was served so far.
func (s *Server) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// Load reads the method table now, waiting for it; Start's background load is the same.
func (s *Server) Load(ctx context.Context) error {
	s.init()
	s.mu.Lock()
	if !s.loading {
		s.begin()
	}
	end := s.loadEnd
	s.mu.Unlock()
	t, err := LoadTable(ctx, s.Anfs, s.Env, s.LoadTimeout)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.loading = false
	defer closed(end)
	if err != nil {
		s.failed = time.Now()
		s.closeLoaded()
		return err
	}
	s.table, s.checked, s.failed = t, time.Now(), time.Time{}
	s.closeLoaded()
	return nil
}

// begin marks a load as running (s.mu held): the requests the table answers go to the CLI until
// it ends, but rpc.discover's, which waits for it (discover)
func (s *Server) begin() {
	s.loading = true
	s.loadEnd = make(chan struct{})
}

// closed closes c unless it is (two loads at once share one)
func closed(c chan struct{}) {
	select {
	case <-c:
	default:
		close(c)
	}
}

func (s *Server) closeLoaded() {
	select {
	case <-s.loaded:
	default:
		close(s.loaded)
	}
}

// Start loads the table in the background (the first requests go to the CLI meanwhile), first
// sweeping what gone `anfs rpc` processes left (Sweep).
func (s *Server) Start(ctx context.Context) {
	s.init()
	if len(s.Sweep) > 0 {
		s.sweep()
		go s.sweepEvery(ctx, SweepEvery)
	}
	s.mu.Lock()
	s.begin()
	s.mu.Unlock()
	go s.reload(ctx, "loaded")
	go s.watchSources(ctx)
}

// SweepEvery is how often a running anfsd sweeps again: an anfs rpc KILLed while it runs (its
// own anfsd's restart, a client's) leaves its directory after the start's sweep
const SweepEvery = 10 * time.Minute

func (s *Server) sweep() {
	n, err := Sweep(s.Sweep, time.Now())
	if n > 0 {
		s.Logf("rpc: removed %d directories that gone anfs rpc processes left", n)
	}
	if err != nil {
		s.Logf("rpc: the sweep: %v", err)
	}
}

func (s *Server) sweepEvery(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.sweep()
		}
	}
}

func (s *Server) reload(ctx context.Context, what string) {
	for {
		start := time.Now()
		if err := s.Load(ctx); err != nil {
			s.Logf("rpc: the method table: %v (anfs rpc answers every request until it loads)", err)
		} else {
			s.mu.Lock()
			n := len(s.table.Methods)
			s.mu.Unlock()
			s.Logf("rpc: the method table %s: %d methods (%s)", what, n, time.Since(start).Round(time.Millisecond))
		}
		s.mu.Lock()
		if !s.again || ctx.Err() != nil {
			s.again = false
			s.mu.Unlock()
			return
		}
		s.again = false
		s.begin()
		s.mu.Unlock()
		what = "read again (asked while it was read)"
	}
}

// Reload reads the table again in the background (SIGHUP, a source pulled: a tool's files may
// have moved where no stamp of the table's shows it, its libraries); asked while one is read, it
// is read once more after. The CLI answers meanwhile (rpc.discover waits for it).
func (s *Server) Reload(ctx context.Context) {
	s.init()
	s.mu.Lock()
	if s.loading {
		s.again = true
		s.mu.Unlock()
		return
	}
	s.begin()
	s.mu.Unlock()
	go s.reload(ctx, "read again")
}

// current is the table a request may use: none while a changed one is read again (the CLI
// answers until it is), or after a failed load (tried again 30 s later)
func (s *Server) current(ctx context.Context) *Table {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loading {
		return nil
	}
	if s.table == nil {
		if !s.failed.IsZero() && time.Since(s.failed) > 30*time.Second {
			s.begin()
			go s.reload(ctx, "loaded")
		}
		return nil
	}
	if time.Since(s.checked) >= s.CheckEvery {
		s.checked = time.Now()
		if s.table.Stale() {
			s.begin()
			go s.reload(ctx, "read again (a tool or its library changed)")
			return nil
		}
	}
	return s.table
}

// Wait waits for the first load to end (tests, anfsd rpc serve --stdio).
func (s *Server) Wait(ctx context.Context) {
	s.init()
	select {
	case <-s.loaded:
	case <-ctx.Done():
	}
}

// conn is one connection's writer: whole lines, one at a time
type conn struct {
	mu sync.Mutex
	w  io.Writer
}

func (c *conn) send(line []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, _ = c.w.Write(line)
}

const maxLine = 16 << 20

// Serve answers rw's lines until it ends, then waits for what it started. token: its first line
// must be {"token":"..."} and the token is the grant; else grant is the connection's.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer, grant string, token bool) {
	s.init()
	s.mu.Lock()
	s.stats.Connections++
	s.mu.Unlock()
	c := &conn{w: w}
	var wg sync.WaitGroup
	defer wg.Wait()
	rd := bufio.NewReaderSize(r, 64<<10)
	first := true
	for {
		line, err := readLine(rd)
		if len(bytes.TrimSpace(line)) > 0 {
			if first {
				first = false
				tok, isTok := tokenOf(line)
				if token {
					g := s.grantOf(tok)
					if !isTok || g == "" {
						c.send(rpcError([]byte("null"), codeUnauthorized, `unauthorized: the first line is {"token":"..."}`, nil))
						return
					}
					grant = g
					goto next
				}
				if isTok {
					goto next
				}
			}
			{
				req := append([]byte(nil), line...)
				wg.Add(1)
				go func() {
					defer wg.Done()
					s.request(ctx, req, grant, c)
				}()
			}
		}
	next:
		if err != nil {
			return
		}
	}
}

// readLine is the next line without its newline; a line over 16 MiB is cut there (the request
// it was is malformed, and the CLI says so)
func readLine(rd *bufio.Reader) ([]byte, error) {
	var buf []byte
	for {
		part, err := rd.ReadSlice('\n')
		if len(buf)+len(part) <= maxLine {
			buf = append(buf, part...)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return bytes.TrimSuffix(buf, []byte{'\n'}), err
	}
}

// tokenOf is a {"token":"..."} line's token (that key only, a string)
func tokenOf(line []byte) (string, bool) {
	fs, ok := object(line)
	if !ok || len(fs) != 1 || fs[0].Key != "token" {
		return "", false
	}
	raw := bytes.TrimSpace(fs[0].Raw)
	if len(raw) == 0 || raw[0] != '"' {
		return "", false
	}
	var t string
	if json.Unmarshal(raw, &t) != nil {
		return "", false
	}
	return t, true
}

// grantOf is the grant the token opens (token.read, token.write; read at each connection, so a
// new token is picked up), or ""
func (s *Server) grantOf(token string) string {
	if token == "" || s.TokenDir == "" {
		return ""
	}
	for _, g := range []string{"read", "write"} {
		b, err := os.ReadFile(filepath.Join(s.TokenDir, "token."+g))
		if err != nil {
			continue
		}
		want := strings.TrimRight(string(b), "\n")
		if want != "" && subtle.ConstantTimeCompare([]byte(want), []byte(token)) == 1 {
			return g
		}
	}
	return ""
}

func (s *Server) slot() func() {
	s.slots <- struct{}{}
	return func() { <-s.slots }
}

// request answers one line: the fast path when the table answers it (a read kept by store
// version, forwarded to the server that serves it, else the tool's run), else the CLI
func (s *Server) request(ctx context.Context, line []byte, grant string, c *conn) {
	if r, p, id, streaming, drop := s.plan(ctx, line, grant); drop {
		return
	} else if p != nil && p.doc != nil {
		s.mu.Lock()
		s.stats.Fast++
		s.stats.Discovered++
		s.mu.Unlock()
		c.send(result(id, p.doc))
		return
	} else if r != nil {
		s.count(true)
		if streaming {
			defer s.slot()()
			r.streaming(id, c.send)
			return
		}
		res, fail := s.answer(ctx, r, p)
		if fail != nil {
			c.send(fail(id))
		} else {
			c.send(result(id, res))
		}
		return
	}
	s.count(false)
	defer s.slot()()
	s.fallback(line, grant, c)
}

func (s *Server) count(fast bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fast {
		s.stats.Fast++
	} else {
		s.stats.Fallback++
	}
}

// plan is the run a request stands for, when the server may run it itself: a request as
// _rpc_request checks one (an object, jsonrpc "2.0", an id that is a string, a number or null, a
// method, params an object or none, streaming a boolean), a method of the table whose params map,
// under a grant that allows it; or rpc.discover with no params, the table's document (p.doc: no
// run). drop: a well-formed JSON-RPC notification (no id), which anfs rpc neither runs nor
// answers.
func (s *Server) plan(ctx context.Context, line []byte, grant string) (r *run, p *planned, id []byte, streaming bool, drop bool) {
	top, ok := object(line)
	if !ok {
		return nil, nil, nil, false, false
	}
	var rpcv, idRaw, method, params json.RawMessage
	hasID := false
	for _, f := range top {
		switch f.Key {
		case "jsonrpc":
			rpcv = f.Raw
		case "id":
			idRaw, hasID = f.Raw, true
		case "method":
			method = f.Raw
		case "params":
			params = f.Raw
		}
	}
	if string(bytes.TrimSpace(rpcv)) != `"2.0"` {
		return nil, nil, nil, false, false
	}
	var name string
	if m := bytes.TrimSpace(method); len(m) == 0 || m[0] != '"' || json.Unmarshal(m, &name) != nil || name == "" {
		return nil, nil, nil, false, false
	}
	var ps []field
	if p := bytes.TrimSpace(params); len(p) > 0 && string(p) != "null" {
		if ps, ok = object(p); !ok {
			return nil, nil, nil, false, false
		}
	}
	if hasID {
		idv := bytes.TrimSpace(idRaw)
		if len(idv) == 0 {
			return nil, nil, nil, false, false
		}
		switch c := idv[0]; {
		case c == '"', c == '-', c >= '0' && c <= '9', string(idv) == "null":
		default:
			return nil, nil, nil, false, false
		}
		if v, ok := compact(idv); ok {
			id = v
		} else {
			return nil, nil, nil, false, false
		}
	} else {
		// a notification: anfs rpc checks it as a request (an error is answered) and then runs
		// nothing, answers nothing
		return nil, nil, nil, false, true
	}
	if name == "rpc.discover" && len(ps) == 0 {
		if doc := s.discover(ctx); doc != nil {
			return nil, &planned{doc: doc}, id, false, false
		}
		return nil, nil, nil, false, false
	}
	t := s.current(ctx)
	if t == nil {
		return nil, nil, nil, false, false
	}
	m := t.Methods[name]
	if m == nil {
		return nil, nil, nil, false, false
	}
	rest := ps[:0:0]
	var asked time.Duration
	for _, f := range ps {
		if f.Key == "rpc_timeout" {
			// the API's (a command's own param is never so named: cli.sh refuses it): seconds, a whole number above 0; anything else is the CLI's to refuse
			v := string(bytes.TrimSpace(f.Raw))
			if v == "null" {
				continue
			}
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || len(v) > 9 || v[0] == '0' {
				return nil, nil, nil, false, false
			}
			asked = time.Duration(n) * time.Second
			continue
		}
		if f.Key == "streaming" {
			switch string(bytes.TrimSpace(f.Raw)) {
			case "true":
				streaming = true
			case "false", "null":
			default:
				return nil, nil, nil, false, false
			}
			continue
		}
		rest = append(rest, f)
	}
	argv, g, ok := m.Argv(rest)
	if !ok {
		return nil, nil, nil, false, false
	}
	switch {
	case g == "read":
	case g == "write" && grant == "write":
	default:
		return nil, nil, nil, false, false // terminal, or a write under the read grant: the CLI refuses it
	}
	if fi, err := os.Stat(m.Bin); err != nil || fi.IsDir() || fi.Mode()&0o111 == 0 {
		return nil, nil, nil, false, false
	}
	r = &run{bin: m.Bin, args: argv, tool: m.Tool, read: g == "read", env: s.Env, timeout: s.limit(t, m, asked), tmp: s.Tmp}
	return r.masked(m.Sensitive),
		&planned{t: t, m: m, params: rest, grant: grant, runRead: g == "read"}, id, streaming, false
}

// discover is rpc.discover's document with no params: the CLI's own, from the table (`anfs
// __rpctable` composes every tool's __schema once a load, the answer `anfs rpc` would give
// byte for byte), so a read runs no tool. It is kept by what would change it: the table's stamps
// (each tool's executable, anfs's commands from packages, ppm's tracker, the libraries that
// build __schema: current's check), and a reload on a source pulled or SIGHUP. While a load runs
// (anfsd's start, a tool changed) it waits for that load rather than have the CLI compose it a
// second time beside it; nil (the CLI's) when no load runs and there is no table, or when the
// load fails.
func (s *Server) discover(ctx context.Context) json.RawMessage {
	for range 3 {
		if t := s.current(ctx); t != nil {
			return t.Discover
		}
		s.mu.Lock()
		loading, end := s.loading, s.loadEnd
		s.mu.Unlock()
		if !loading || end == nil {
			return nil
		}
		select {
		case <-end:
		case <-ctx.Done():
			return nil
		}
	}
	return nil
}

// limit is a call's time limit: what it asked for, else the default (Timeout, else the table's),
// and never more than its method's most (else the default): anfs rpc's _rpc_call
func (s *Server) limit(t *Table, m *Method, asked time.Duration) time.Duration {
	def := s.Timeout
	if def <= 0 {
		def = t.Timeout
	}
	most := m.Timeout
	if most <= 0 {
		most = def
	}
	if asked <= 0 {
		asked = def
	}
	return min(asked, most)
}

// fallback hands the line to `anfs rpc --grant <grant>` and relays every line it answers with
func (s *Server) fallback(line []byte, grant string, c *conn) {
	id := []byte("null")
	cmd := exec.Command(s.Anfs, "rpc", "--grant", grant)
	cmd.Env = s.Env
	cmd.Stdin = bytes.NewReader(append(append([]byte(nil), line...), '\n'))
	setGroup(cmd)
	out, err := cmd.StdoutPipe()
	if err != nil {
		c.send(rpcError(id, -32603, "anfsd: "+err.Error(), nil))
		return
	}
	var errb bytes.Buffer
	cmd.Stderr = &errb
	if err := cmd.Start(); err != nil {
		c.send(rpcError(id, -32603, "anfsd: anfs rpc: "+err.Error(), nil))
		return
	}
	rd := bufio.NewReaderSize(out, 64<<10)
	said := false
	for {
		l, err := readLine(rd)
		if len(bytes.TrimSpace(l)) > 0 {
			c.send(append(append([]byte(nil), l...), '\n'))
			said = true
		}
		if err != nil {
			break
		}
	}
	werr := cmd.Wait()
	if !said && werr != nil {
		msg := "anfsd: anfs rpc: " + werr.Error()
		if l := lastLine(errb.Bytes()); l != "" {
			msg += ": " + l
		}
		s.Logf("rpc: %s", msg)
	}
}

// Listener is one place the server answers, and the grant (or the token) a connection there has.
type Listener struct {
	net.Listener
	Grant string // read or write (a unix socket: the file's permissions are the check)
	Token bool   // TCP: the first line's token is the grant
}

// Accept answers l's connections until ctx ends.
func (s *Server) Accept(ctx context.Context, l Listener) {
	s.init()
	go func() { <-ctx.Done(); l.Close() }()
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		nc, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			s.Logf("rpc: accept on %s: %v", l.Addr(), err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer nc.Close()
			// at the end no new request is read; what is running is answered
			stop := context.AfterFunc(ctx, func() {
				if cr, ok := nc.(interface{ CloseRead() error }); ok {
					_ = cr.CloseRead()
				} else {
					_ = nc.Close()
				}
			})
			defer stop()
			s.Serve(ctx, nc, nc, l.Grant, l.Token)
			if cw, ok := nc.(interface{ CloseWrite() error }); ok {
				_ = cw.CloseWrite()
			}
		}()
	}
}
