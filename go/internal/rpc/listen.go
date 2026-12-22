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

// Backoff is the wait before the attempt after n failed ones: 1, 2, 5, 10, then 30 s (the bus's).
func Backoff(n int) time.Duration {
	switch n {
	case 1:
		return time.Second
	case 2:
		return 2 * time.Second
	case 3:
		return 5 * time.Second
	case 4:
		return 10 * time.Second
	}
	return 30 * time.Second
}

// Listen opens p: a port or a path in use (anfs rpc's own socket service, before the cutover) is
// tried again on Backoff until it is free or ctx ends; one log line when it fails, one when it
// listens. A unix path something answers on is never taken; one nothing answers on is replaced.
func Listen(ctx context.Context, p Place, logf func(string, ...any), wait func(int) time.Duration) (Listener, error) {
	if wait == nil {
		wait = Backoff
	}
	said := ""
	for n := 1; ; n++ {
		l, err := listenOnce(p)
		if err == nil {
			if said != "" {
				logf("rpc: %s is free now: listening", p)
			}
			return l, nil
		}
		if msg := err.Error(); msg != said {
			logf("rpc: %s: %v (tried again: 1, 2, 5, 10, then every 30 s)", p, err)
			said = msg
		}
		select {
		case <-ctx.Done():
			return Listener{}, ctx.Err()
		case <-time.After(wait(n)):
		}
	}
}

func listenOnce(p Place) (Listener, error) {
	switch p.Network {
	case "tcp":
		l, err := net.Listen("tcp", p.Addr)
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
		old := syscall.Umask(0o177)
		l, err := net.Listen("unix", p.Addr)
		syscall.Umask(old)
		if err != nil {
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
