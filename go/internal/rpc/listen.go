package rpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Place is where the server listens: TCP (127.0.0.1:port, the token line first) or a unix
// socket (a path, the grant fixed; mode 0600 in a 0700 directory).
type Place struct {
	Network string // tcp or unix
	Addr    string
	Grant   string // unix: read or write
}

func (p Place) String() string { return p.Network + ":" + p.Addr }

// Backoff is the wait before the attempt after n failed ones: 1, 2, then every 5 s. A bind is
// cheap, and a port the old per-connection service let go is taken within 5 s.
func Backoff(n int) time.Duration {
	switch n {
	case 1:
		return time.Second
	case 2:
		return 2 * time.Second
	}
	return 5 * time.Second
}

// SayEvery is how often a failure that goes on is logged again (with how many tries so far)
const SayEvery = time.Minute

// Listen opens p: a port or a path in use (anfs rpc's own socket service, before the cutover) is
// tried again on wait (Backoff) until it is free or ctx ends. A failure is logged when it starts,
// when its error changes and at least every SayEvery while it goes on; the listening when it
// succeeds after one. A unix path something answers on is never taken; one nothing answers on is
// replaced.
func Listen(ctx context.Context, p Place, logf func(string, ...any), wait func(int) time.Duration) (Listener, error) {
	return listen(ctx, p, logf, wait, SayEvery)
}

func listen(ctx context.Context, p Place, logf func(string, ...any), wait func(int) time.Duration, every time.Duration) (Listener, error) {
	if wait == nil {
		wait = Backoff
	}
	said, at := "", time.Time{}
	for n := 1; ; n++ {
		l, err := listenOnce(p)
		if err == nil {
			if n > 1 {
				logf("rpc: %s is free now: listening (after %d tries)", p, n)
			}
			return l, nil
		}
		switch msg := err.Error(); {
		case n == 1:
			logf("rpc: %s: %v (trying again every %s until it is free)", p, err, wait(3))
			said, at = msg, time.Now()
		case msg != said || time.Since(at) >= every:
			logf("rpc: %s: still %v (%d tries)", p, err, n)
			said, at = msg, time.Now()
		}
		t := time.NewTimer(wait(n))
		select {
		case <-ctx.Done():
			t.Stop()
			logf("rpc: %s: not listening (stopping)", p)
			return Listener{}, ctx.Err()
		case <-t.C:
		}
	}
}

// reuse sets SO_REUSEADDR on a TCP listener, as Go does by itself on Unix, said here: a
// connection the old service still holds on the port (TIME_WAIT, or one still open) never keeps
// the port from anfsd; only another listener does (EADDRINUSE).
var reuse = net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) error {
	var serr error
	if err := c.Control(func(fd uintptr) {
		serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
	}); err != nil {
		return err
	}
	return serr
}}

func listenOnce(p Place) (Listener, error) {
	switch p.Network {
	case "tcp":
		l, err := reuse.Listen(context.Background(), "tcp", p.Addr)
		if err != nil {
			return Listener{}, err
		}
		return Listener{Listener: l, Token: true}, nil
	case "unix":
		if err := os.MkdirAll(filepath.Dir(p.Addr), 0o700); err != nil {
			return Listener{}, err
		}
		if _, err := os.Lstat(p.Addr); err == nil {
			if c, err := net.DialTimeout("unix", p.Addr, time.Second); err == nil {
				c.Close()
				return Listener{}, errors.New("something answers there already")
			}
			if err := os.Remove(p.Addr); err != nil {
				return Listener{}, err
			}
		}
		// 0600 by chmod, never a umask: the umask is the process's, and a child started meanwhile
		// (the method table's anfs __rpctable, at the same start) inherited 0177, its tools' new
		// directories 0600, unusable: no method loaded (tspkdu43yn). Until the chmod, the
		// directory (0700) and the mode's missing write bit for others keep anyone else out.
		l, err := net.Listen("unix", p.Addr)
		if err != nil {
			return Listener{}, err
		}
		if err := os.Chmod(p.Addr, 0o600); err != nil {
			l.Close()
			return Listener{}, err
		}
		l.(*net.UnixListener).SetUnlinkOnClose(true)
		return Listener{Listener: l, Grant: p.Grant}, nil
	}
	return Listener{}, fmt.Errorf("no such network %q", p.Network)
}

var systemdOnce sync.Once
var systemdListeners []Listener
var systemdErr error

// Systemd is the sockets systemd passed (LISTEN_PID, LISTEN_FDS, LISTEN_FDNAMES: the toolkit
// API's anfs-rpc.socket, FileDescriptorName=rpc-read, and anfs-rpc-write.socket, rpc-write), each
// with the grant its name says; none outside systemd. Read once; the variables are unset.
func Systemd() ([]Listener, error) {
	systemdOnce.Do(func() {
		pid, _ := strconv.Atoi(os.Getenv("LISTEN_PID"))
		n, _ := strconv.Atoi(os.Getenv("LISTEN_FDS"))
		names := strings.Split(os.Getenv("LISTEN_FDNAMES"), ":")
		os.Unsetenv("LISTEN_PID")
		os.Unsetenv("LISTEN_FDS")
		os.Unsetenv("LISTEN_FDNAMES")
		if pid != os.Getpid() || n <= 0 {
			return
		}
		for i := 0; i < n; i++ {
			fd := 3 + i
			name := ""
			if i < len(names) {
				name = names[i]
			}
			syscall.CloseOnExec(fd)
			grant := ""
			switch name {
			case "rpc-read":
				grant = "read"
			case "rpc-write":
				grant = "write"
			default:
				continue // not the toolkit API's
			}
			f := os.NewFile(uintptr(fd), name)
			l, err := net.FileListener(f)
			f.Close()
			if err != nil {
				systemdErr = fmt.Errorf("the socket %s from systemd: %w", name, err)
				continue
			}
			systemdListeners = append(systemdListeners, Listener{Listener: l, Grant: grant})
		}
	})
	return systemdListeners, systemdErr
}
