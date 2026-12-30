package rpc

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// SweepAge is how old a directory of anfs rpc's older form (anfs-rpc.XXXXXX, no pid in its name)
// must be to be taken as stale: no call that is not streaming runs that long
const SweepAge = time.Hour

// Sweep removes what `anfs rpc` processes that are gone left in dirs (a KILL skips their EXIT
// trap): each anfs-rpc.<pid>.* directory this user owns whose pid is not running, and one of the
// older form (anfs-rpc.XXXXXX) older than SweepAge. A link, another user's or a running
// process's is left; nothing in them is opened. It returns how many it removed. anfsd runs it at
// its start (Server.Start, Server.Sweep: TMPDIR and /tmp).
func Sweep(dirs []string, now time.Time) (int, error) {
	seen := map[string]bool{}
	n := 0
	var errs []error
	for _, d := range dirs {
		real, err := filepath.EvalSymlinks(d)
		if err != nil || seen[real] {
			continue
		}
		seen[real] = true
		ents, err := os.ReadDir(real)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, e := range ents {
			name := e.Name()
			if !strings.HasPrefix(name, "anfs-rpc.") {
				continue
			}
			p := filepath.Join(real, name)
			fi, err := os.Lstat(p)
			if err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
				continue
			}
			if st, ok := fi.Sys().(*syscall.Stat_t); !ok || int(st.Uid) != os.Getuid() {
				continue
			}
			if !stale(strings.TrimPrefix(name, "anfs-rpc."), fi.ModTime(), now) {
				continue
			}
			if err := os.RemoveAll(p); err != nil {
				errs = append(errs, err)
				continue
			}
			n++
		}
	}
	return n, errors.Join(errs...)
}

// stale says whether a directory named anfs-rpc.<rest> is left over: <pid>.<random> and that
// pid is not running; <random> alone (the older form) and older than SweepAge
func stale(rest string, mod, now time.Time) bool {
	if pid, _, ok := strings.Cut(rest, "."); ok {
		n, err := strconv.Atoi(pid)
		if err != nil || n <= 0 {
			return false
		}
		return !running(n)
	}
	return now.Sub(mod) > SweepAge
}

// running says whether a process of that pid exists (one of another user's counts: EPERM)
func running(pid int) bool {
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
