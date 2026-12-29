package rpc

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// The forward (keel's contract 2, lifeboat Q4): a read a package declares served by a resident
// server (x-anfs-served-by) is sent to that server's unix socket, the request as the client sent
// it (its params, streaming taken out) under an id of anfsd's own, after the grant is checked as
// for the tool's method. The server answers only with a result equal to what the tool's run
// would give; anything else (an error, 69 "not answered here", a refused connection, no answer
// within Server.ForwardTimeout, a line that is no response) runs the tool, as before: every error a
// client sees is the tool's. anfsd knows no server by name: the table's servers and the
// methods' x-anfs-served-by are the packages' declarations.

// ForwardTimeout is how long a forwarded read (or a versions call) waits for the server's answer
// before the tool runs: Server.ForwardTimeout's default.
const ForwardTimeout = 2 * time.Second

var forwardID atomic.Int64

// paramsJSON is params as one JSON object, its members in the order given
func paramsJSON(params []field) []byte {
	b := []byte{'{'}
	for i, f := range params {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, str(f.Key)...)
		b = append(b, ':')
		v, ok := compact(f.Raw)
		if !ok {
			v = bytes.TrimSpace(f.Raw)
		}
		b = append(b, v...)
	}
	return append(b, '}')
}

// call sends one request to the socket and reads its response: the result, or ok false for
// anything that is not a result (the caller runs the tool)
func call(ctx context.Context, socket, method string, params []byte, timeout time.Duration) ([]byte, bool) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var d net.Dialer
	nc, err := d.DialContext(ctx, "unix", socket)
	if err != nil {
		return nil, false
	}
	defer nc.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = nc.SetDeadline(dl)
	}
	id := strconv.FormatInt(forwardID.Add(1), 10)
	req := make([]byte, 0, len(params)+len(method)+64)
	req = append(req, `{"jsonrpc":"2.0","id":`...)
	req = append(req, id...)
	req = append(req, `,"method":`...)
	req = append(req, str(method)...)
	req = append(req, `,"params":`...)
	req = append(req, params...)
	req = append(req, "}\n"...)
	if _, err := nc.Write(req); err != nil {
		return nil, false
	}
	rd := bufio.NewReaderSize(nc, 64<<10)
	for {
		line, err := readLine(rd)
		if len(bytes.TrimSpace(line)) > 0 {
			fs, ok := object(line)
			if !ok {
				return nil, false
			}
			var rid, res json.RawMessage
			hasRes, hasErr := false, false
			for _, f := range fs {
				switch f.Key {
				case "id":
					rid = f.Raw
				case "result":
					res, hasRes = f.Raw, true
				case "error":
					hasErr = true
				}
			}
			if string(bytes.TrimSpace(rid)) != id {
				continue // not ours (a notification)
			}
			if !hasRes || hasErr {
				return nil, false
			}
			v, ok := compact(res)
			return v, ok
		}
		if err != nil {
			return nil, false
		}
	}
}

// forward is the read's result from the server that serves it, or ok false
func (s *Server) forward(ctx context.Context, t *Table, m *Method, params []field) ([]byte, bool) {
	srv, ok := t.Servers[m.ServedBy]
	if !ok {
		return nil, false
	}
	res, ok := call(ctx, srv.Socket, m.Name, paramsJSON(params), s.ForwardTimeout)
	s.mu.Lock()
	if ok {
		s.stats.Forwarded++
	} else {
		s.stats.ForwardRefused++
	}
	s.mu.Unlock()
	return res, ok
}

// versionSource is where the versions of the stores are asked: a resident server and its
// method, <namespace>.index.list, the namespace being the one the methods it serves share (a
// store engine serving a tool's methods answers <tool>.index.list: keel's contract 3). A server
// whose methods share none answers no versions.
type versionSource struct {
	Socket, Method string
}

func (t *Table) versionSources() []versionSource {
	ns := map[string]string{}
	for _, m := range t.Methods {
		if m.ServedBy == "" {
			continue
		}
		n, _, _ := strings.Cut(m.Name, ".")
		if have, ok := ns[m.ServedBy]; ok && have != n {
			ns[m.ServedBy] = "" // more than one: none
			continue
		}
		ns[m.ServedBy] = n
	}
	var names []string
	for s, n := range ns {
		if n != "" {
			names = append(names, s)
		}
	}
	sort.Strings(names)
	var out []versionSource
	for _, s := range names {
		out = append(out, versionSource{Socket: t.Servers[s].Socket, Method: ns[s] + ".index.list"})
	}
	return out
}
