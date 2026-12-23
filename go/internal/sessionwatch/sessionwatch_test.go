package sessionwatch

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// fakeAgm writes an agm that records each start (its args and whether ANFSD_* reached it) and
// then runs body
func fakeAgm(t *testing.T, body string) (string, string) {
	t.Helper()
	d := t.TempDir()
	starts := filepath.Join(d, "starts")
	bin := filepath.Join(d, "agm")
	script := "#!/bin/sh\necho \"$* ANFSD_SECRET=${ANFSD_SECRET:-none} pid=$$\" >> " + starts + "\n" + body + "\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin, starts
}

func readState(t *testing.T, f string) State {
	t.Helper()
	var s State
	b, err := os.ReadFile(f)
	if err != nil {
		return s
	}
	_ = json.Unmarshal(b, &s)
	return s
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for i := 0; i < 100; i++ {
		if ok() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// gone: p ends within 2 s; a zombie counts, as the orphaned child is reaped by init when it gets
// to it (or never, as a container's sh)
func gone(p int) bool {
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if syscall.Kill(p, 0) != nil {
			return true
		}
		if b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p)); err == nil {
			if i := strings.LastIndexByte(string(b), ')'); i >= 0 && i+2 < len(b) && b[i+2] == 'Z' {
				return true
			}
		}
		if time.Now().After(deadline) {
			return false
		}
	}
}

func lines(f string) []string {
	b, _ := os.ReadFile(f)
	return strings.Fields(strings.ReplaceAll(strings.TrimSpace(string(b)), " ", "_"))
}

func run(t *testing.T, w *Watcher) (context.CancelFunc, *sync.WaitGroup) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); w.Run(ctx) }()
	return cancel, &wg
}

// A watch that ends is started again, after the backoff; its state says running, then backoff
// with why; it never gets anfsd's own ANFSD_* variables
func TestRestartsTheWatch(t *testing.T) {
	bin, starts := fakeAgm(t, "sleep 0.2; exit 1")
	sf := filepath.Join(t.TempDir(), "session-watch.json")
	w := &Watcher{Agm: bin, StateFile: sf, Log: filepath.Join(t.TempDir(), "w.log"), Env: append(os.Environ(), "ANFSD_SECRET=x"),
		Backoff: func(int) time.Duration { return 100 * time.Millisecond }}
	cancel, wg := run(t, w)
	waitFor(t, "three starts", func() bool { return len(lines(starts)) >= 3 })
	cancel()
	wg.Wait()
	for _, l := range lines(starts) {
		if !strings.HasPrefix(l, "session_watch_ANFSD_SECRET=none") {
			t.Errorf("start %q", l)
		}
	}
	if s := readState(t, sf); s.State != "stopped" || s.Restarts < 2 {
		t.Errorf("state %+v", s)
	}
}

// running while it runs (its pid); anfsd stopping ends it and what its group holds
func TestRunningAndStopped(t *testing.T) {
	d := t.TempDir()
	child := filepath.Join(d, "child")
	bin, _ := fakeAgm(t, "sleep 300 & echo $! > "+child+"; wait")
	sf := filepath.Join(d, "session-watch.json")
	w := &Watcher{Agm: bin, StateFile: sf, Grace: time.Second}
	cancel, wg := run(t, w)
	waitFor(t, "running", func() bool { return readState(t, sf).State == "running" && fileHas(child) })
	pid := readState(t, sf).Pid
	b, _ := os.ReadFile(child)
	var cpid int
	if _, err := fmt.Sscan(strings.TrimSpace(string(b)), &cpid); err != nil {
		t.Fatal(err)
	}
	cancel()
	wg.Wait()
	for _, p := range []int{pid, cpid} {
		if !gone(p) {
			t.Errorf("pid %d still runs", p)
			_ = syscall.Kill(p, syscall.SIGKILL)
		}
	}
	if s := readState(t, sf); s.State != "stopped" {
		t.Errorf("state %+v", s)
	}
}

// 75 is agm's another watch runs: backoff, said so
func TestAnotherWatch(t *testing.T) {
	bin, starts := fakeAgm(t, "exit 75")
	sf := filepath.Join(t.TempDir(), "session-watch.json")
	w := &Watcher{Agm: bin, StateFile: sf, Backoff: func(int) time.Duration { return time.Hour }}
	cancel, wg := run(t, w)
	waitFor(t, "backoff", func() bool { return readState(t, sf).State == "backoff" })
	s := readState(t, sf)
	cancel()
	wg.Wait()
	if n := len(lines(starts)); n != 1 {
		t.Errorf("%d starts in an hour's backoff", n)
	}
	if !strings.Contains(s.Error, "another agm session watch") {
		t.Errorf("state %+v", s)
	}
}

// no agm: missing, tried again later; off: nothing runs
func TestMissingAndOff(t *testing.T) {
	sf := filepath.Join(t.TempDir(), "session-watch.json")
	w := &Watcher{Agm: filepath.Join(t.TempDir(), "no-agm"), StateFile: sf, Backoff: func(int) time.Duration { return time.Hour }}
	cancel, wg := run(t, w)
	waitFor(t, "missing", func() bool { return readState(t, sf).State == "missing" })
	cancel()
	wg.Wait()
	(&Watcher{StateFile: sf}).Off("ANFSD_WATCH=off")
	if s := readState(t, sf); s.State != "off" || s.Error != "ANFSD_WATCH=off" {
		t.Errorf("state %+v", s)
	}
}

func TestBackoff(t *testing.T) {
	for i, want := range []time.Duration{0, 5 * time.Second, 10 * time.Second, 30 * time.Second, time.Minute, time.Minute} {
		if got := Backoff(i); got != want {
			t.Errorf("Backoff(%d) = %s, want %s", i, got, want)
		}
	}
}

func fileHas(f string) bool {
	b, err := os.ReadFile(f)
	return err == nil && len(strings.TrimSpace(string(b))) > 0
}
