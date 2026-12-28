package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anfs-io/runtime/go/internal/config"
	"github.com/anfs-io/runtime/go/internal/rpc"
)

// rpcTimeout is anfs rpc's ANFS_RPC_TIMEOUT (seconds, 60)
func rpcTimeout() time.Duration {
	if v, err := strconv.Atoi(os.Getenv("ANFS_RPC_TIMEOUT")); err == nil && v > 0 {
		return time.Duration(v) * time.Second
	}
	return 60 * time.Second
}

// rpcServer is the toolkit API's server for these paths and settings; anfs from PATH
func rpcServer(p config.Paths, s config.Settings, logf func(string, ...any)) (*rpc.Server, error) {
	anfs, err := exec.LookPath("anfs")
	if err != nil {
		return nil, fmt.Errorf("no anfs on PATH: %w", err)
	}
	return &rpc.Server{Anfs: anfs, TokenDir: p.AnfsRPC, Max: s.RPCMax, Timeout: rpcTimeout(), Logf: logf}, nil
}

// rpcPlaces is where anfsd listens: macOS TCP 127.0.0.1:<port> (ANFS_ANFSD_RPC_PORT, the port anfs/anfs
// wrote, 47100); Linux the two unix sockets, unless systemd passed them (rpc.Systemd)
func rpcPlaces(p config.Paths, s config.Settings) []rpc.Place {
	if runtime.GOOS == "darwin" {
		port := s.RPCPort
		if port == 0 {
			if b, err := os.ReadFile(filepath.Join(p.AnfsRPC, "port")); err == nil {
				port, _ = strconv.Atoi(strings.TrimSpace(string(b)))
			}
		}
		if port <= 0 || port > 65535 {
			port = 47100
		}
		return []rpc.Place{{Network: "tcp", Addr: "127.0.0.1:" + strconv.Itoa(port)}}
	}
	return []rpc.Place{
		{Network: "unix", Addr: filepath.Join(p.RPCSockets, "rpc.sock"), Grant: "read"},
		{Network: "unix", Addr: filepath.Join(p.RPCSockets, "rpc-write.sock"), Grant: "write"},
	}
}

// serveRPC answers on the listeners systemd gave, else on places (each opened when free), until
// ctx ends
func serveRPC(ctx context.Context, srv *rpc.Server, places []rpc.Place, logf func(string, ...any)) {
	srv.Start(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	ls, err := rpc.Systemd()
	if err != nil {
		logf("rpc: %v", err)
	}
	if len(ls) > 0 {
		for _, l := range ls {
			logf("rpc: listening on %s (%s, from systemd)", l.Addr(), l.Grant)
			wg.Add(1)
			go func() { defer wg.Done(); srv.Accept(ctx, l) }()
		}
		return
	}
	for _, p := range places {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l, err := rpc.Listen(ctx, p, logf, nil)
			if err != nil {
				return
			}
			grant := l.Grant
			if l.Token {
				grant = "the token's grant"
			}
			logf("rpc: listening on %s (%s)", p, grant)
			srv.Accept(ctx, l)
		}()
	}
}

const rpcUsage = `Usage:
  anfsd rpc check    "anfsd rpc: on" (exit 0) when this anfsd serves the toolkit API, else
                     why not (exit 1): anfs/anfsd's install asks
  anfsd rpc serve [--port N | --socket PATH [--grant read|write] | --stdio [--grant G]]
                     the toolkit API alone, in the foreground, until SIGTERM: what anfsd run
                     serves (ANFS_ANFSD_RPC), for a trial beside a running one (another port or
                     socket); --stdio answers stdin as anfs rpc does (the method table loaded
                     first)
`

// rpcCmd is `anfsd rpc check|serve`
func rpcCmd(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	logf := func(format string, a ...any) {
		fmt.Fprintf(stderr, "%s anfsd: %s\n", time.Now().UTC().Format("2006-01-02T15:04:05Z"), fmt.Sprintf(format, a...))
	}
	if len(args) == 0 {
		fmt.Fprint(stderr, rpcUsage)
		return 64
	}
	p, err := config.PathsFrom(os.Getenv)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: %v\n", err)
		return 1
	}
	vals, err := config.ReadSettings(p, os.LookupEnv)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: %v\n", err)
		return 1
	}
	s, err := config.ParseSettings(vals)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: %v\n", err)
		return 1
	}
	switch args[0] {
	case "check":
		if len(args) != 1 {
			fmt.Fprint(stderr, rpcUsage)
			return 64
		}
		if !s.RPC {
			fmt.Fprintln(stdout, "anfsd rpc: off (ANFS_ANFSD_RPC=off)")
			return 1
		}
		fmt.Fprintln(stdout, "anfsd rpc: on")
		return 0
	case "serve":
	default:
		fmt.Fprint(stderr, rpcUsage)
		return 64
	}
	places := rpcPlaces(p, s)
	stdio, grant := false, ""
	for i := 1; i < len(args); i++ {
		next := func() (string, bool) {
			if i+1 >= len(args) {
				return "", false
			}
			i++
			return args[i], true
		}
		switch args[i] {
		case "--port":
			v, ok := next()
			n, err := strconv.Atoi(v)
			if !ok || err != nil || n < 1 || n > 65535 {
				fmt.Fprint(stderr, rpcUsage)
				return 64
			}
			places = []rpc.Place{{Network: "tcp", Addr: "127.0.0.1:" + v}}
		case "--socket":
			v, ok := next()
			if !ok || v == "" {
				fmt.Fprint(stderr, rpcUsage)
				return 64
			}
			places = []rpc.Place{{Network: "unix", Addr: v, Grant: "read"}}
		case "--grant":
			v, ok := next()
			if !ok || (v != "read" && v != "write") {
				fmt.Fprint(stderr, rpcUsage)
				return 64
			}
			grant = v
		case "--stdio":
			stdio = true
		default:
			fmt.Fprint(stderr, rpcUsage)
			return 64
		}
	}
	if grant != "" {
		for i := range places {
			if places[i].Network == "unix" {
				places[i].Grant = grant
			}
		}
	}
	srv, err := rpcServer(p, s, logf)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: %v\n", err)
		return 69
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if stdio {
		if grant == "" {
			grant = "read"
		}
		if err := srv.Load(ctx); err != nil {
			logf("rpc: the method table: %v (anfs rpc answers every request)", err)
		}
		srv.Serve(ctx, stdin, stdout, grant, false)
		st := srv.Stats()
		logf("rpc: stopped (%d requests run here, %d by anfs rpc)", st.Fast, st.Fallback)
		return 0
	}
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-hup:
				srv.Reload(ctx)
			}
		}
	}()
	serveRPC(ctx, srv, places, logf)
	st := srv.Stats()
	logf("rpc: stopped (%d connections, %d requests run here, %d by anfs rpc)", st.Connections, st.Fast, st.Fallback)
	return 0
}
