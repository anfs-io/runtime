package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/recorder"
	"github.com/anfs-io/runtime/go/internal/sessionwatch"
	"github.com/anfs-io/runtime/go/internal/testfake"
	"github.com/anfs-io/runtime/go/internal/testnats"
)

func TestCommandLine(t *testing.T) {
	var out, errb bytes.Buffer
	if run([]string{"version"}, &out, &errb) != 0 || out.String() != "dev\n" {
		t.Errorf("version: %q", out.String())
	}
	out.Reset()
	if run([]string{"help"}, &out, &errb) != 0 || !strings.Contains(out.String(), "anfsd run") {
		t.Errorf("help: %q", out.String())
	}
	for _, args := range [][]string{nil, {"bogus"}, {"ship"}, {"run", "x"}} {
		if c := run(args, &out, &errb); c != 64 {
			t.Errorf("%v: exit %d", args, c)
		}
	}
}

// A temp HOME as anfs/nats leaves it: the port and the anfsd user's password in STATE
func home(t *testing.T, srv *testnats.Server, pw string) string {
	h := t.TempDir()
	ns := filepath.Join(h, ".local/state/nats")
	os.MkdirAll(filepath.Join(ns, "users"), 0o700)
	os.WriteFile(filepath.Join(ns, "port"), []byte(strconv.Itoa(srv.Port)+"\n"), 0o600)
	os.WriteFile(filepath.Join(ns, "users/anfsd"), []byte(pw+"\n"), 0o600)
	return h
}

func build(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "anfsd")
	c := exec.Command("go", "build", "-o", bin, ".")
	if out, err := c.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

// the daemon's environment: a temp HOME and the fakes' PATH (a fake wsm, anfs and harnesses:
// no real one can be found)
func env(t *testing.T, h string) (*testfake.Fakes, []string) {
	f := testfake.New(t)
	// a run's environment is an allow-list (02d): the fakes find their directories beside HOME
	for name, d := range map[string]string{"log": f.Log, "ctl": f.Ctl, "work": f.Work} {
		os.Symlink(d, filepath.Join(filepath.Dir(h), name))
	}
	// the toolkit API is TestRunServesTheToolkitAPI's: never this machine's port or sockets
	e := []string{"HOME=" + h, "ANFSD_RPC=off"}
	for _, kv := range f.Env() {
		if !strings.HasPrefix(kv, "HOME=") {
			e = append(e, kv)
		}
	}
	return f, e
}

// anfsd run: ships the backlog, writes its pid; idle, it uses almost no CPU (no loop: the
// 2026-10-23 incident), with podman away the whole time (the fake podman cannot connect, as when
// the podman machine is stopped): started again after 5 s, then 10 s, one log line, no event;
// SIGTERM ends it with exit 0, the cursors written and the pid file gone
func TestRunIdleAndStop(t *testing.T) {
	if testing.Short() {
		t.Skip("10 s idle")
	}
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	h := home(t, srv, "pw")
	events := filepath.Join(h, ".local/state/anfs/events")
	for i := 0; i < 10; i++ {
		if _, err := cloudevent.Append(events, cloudevent.New{Scope: "machine", Type: "x.y", Actor: "t"}); err != nil {
			t.Fatal(err)
		}
	}
	bin := build(t)
	cmd := exec.Command(bin, "run")
	f, e := env(t, h)
	cmd.Env = e
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pidf := filepath.Join(h, ".local/state/anfsd/anfsd.pid")
	b, err := bus.Connect(bus.Options{URL: srv.URL(), User: "anfsd", Password: "pw"}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	deadline := time.Now().Add(10 * time.Second)
	for {
		info, err := b.StreamInfo(context.Background())
		if err == nil && info.State.Msgs == 10 {
			break
		}
		if time.Now().After(deadline) {
			cmd.Process.Kill()
			t.Fatalf("not shipped; stderr:\n%s", stderr.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	if p, _ := os.ReadFile(pidf); strings.TrimSpace(string(p)) != strconv.Itoa(cmd.Process.Pid) {
		t.Errorf("pid file %q", p)
	}
	// a line appended now is shipped without waiting for the 30 s reconcile
	cloudevent.Append(events, cloudevent.New{Scope: "machine", Type: "x.y", Actor: "t"})
	deadline = time.Now().Add(3 * time.Second)
	for {
		info, _ := b.StreamInfo(context.Background())
		if info != nil && info.State.Msgs == 11 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("an append was not shipped within 3 s; stderr:\n%s", stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(10 * time.Second)
	// the recorder read all 11 and found each in the spool: nothing recorded
	rc, err := b.JetStream().Consumer(context.Background(), bus.Stream, recorder.Consumer)
	if err != nil {
		t.Fatalf("no recorder: %v\n%s", err, stderr.String())
	}
	if ci, _ := rc.Info(context.Background()); ci == nil || ci.AckFloor.Stream != 11 || ci.NumAckPending != 0 {
		t.Errorf("recorder %+v", ci)
	}
	if m, _ := filepath.Glob(filepath.Join(events, "*", "*.bus.jsonl")); len(m) != 0 {
		t.Errorf("recorded the spool's lines: %v", m)
	}
	// agm session watch (ANFSD_WATCH, on): the fake's, running all along, started once
	var sw sessionwatch.State
	if b, _ := os.ReadFile(filepath.Join(h, ".local/state/anfsd/session-watch.json")); json.Unmarshal(b, &sw) != nil || sw.State != "running" || sw.Restarts != 0 {
		t.Errorf("session-watch.json %s", b)
	}
	cmd.Process.Signal(syscall.SIGTERM)
	err = cmd.Wait()
	if err != nil {
		t.Fatalf("exit: %v\n%s", err, stderr.String())
	}
	// anfsd's stop ended it
	if sw.Pid > 0 && syscall.Kill(sw.Pid, 0) == nil {
		t.Errorf("session watch %d still runs", sw.Pid)
		syscall.Kill(sw.Pid, syscall.SIGKILL)
	}
	cpu := cmd.ProcessState.UserTime() + cmd.ProcessState.SystemTime()
	t.Logf("CPU over ~11 s: %v", cpu)
	if cpu > 200*time.Millisecond {
		t.Errorf("CPU %v over 10 s idle: a loop?", cpu)
	}
	if _, err := os.Stat(pidf); !os.IsNotExist(err) {
		t.Error("pid file left")
	}
	// podman away: tried at 0 and 5 s (the next at 15 s), never connected, logged once
	if n := f.PodmanStarts(); n < 1 || n > 3 {
		t.Errorf("podman started %d times in ~11 s (backoff 5, 10, 30, 60 s)", n)
	}
	if n := strings.Count(stderr.String(), "podman away: "); n != 1 {
		t.Errorf("%d podman away lines:\n%s", n, stderr.String())
	}
	if st, _ := os.ReadFile(filepath.Join(h, ".local/state/anfsd/podman.json")); !strings.Contains(string(st), `"state":"away"`) {
		t.Errorf("podman.json %s", st)
	}
	c, _ := os.ReadFile(filepath.Join(h, ".local/state/anfsd/cursors.json"))
	if !strings.Contains(string(c), "machine/") {
		t.Errorf("cursors %s", c)
	}
	if !strings.Contains(stderr.String(), "anfsd: dev started") || !strings.Contains(stderr.String(), "stopped (11 shipped since start)") {
		t.Errorf("log:\n%s", stderr.String())
	}
}

// ship --once: what is pending, then exit; NATS down is exit 1 within its 10 s
func TestShipOnce(t *testing.T) {
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	h := home(t, srv, "pw")
	cloudevent.Append(filepath.Join(h, ".local/state/anfs/events"), cloudevent.New{Scope: "machine", Type: "x.y", Actor: "t"})
	t.Setenv("HOME", h)
	t.Setenv("XDG_STATE_HOME", "")
	t.Setenv("XDG_CONFIG_HOME", "")
	var out, errb bytes.Buffer
	if c := run([]string{"ship", "--once"}, &out, &errb); c != 0 || out.String() != "1 shipped\n" {
		t.Fatalf("exit %d out %q err %q", c, out.String(), errb.String())
	}
	out.Reset()
	if c := run([]string{"ship", "--once"}, &out, &errb); c != 0 || out.String() != "0 shipped\n" {
		t.Fatalf("again: exit %d out %q", c, out.String())
	}
	// no port file: says what to install
	os.Remove(filepath.Join(h, ".local/state/nats/port"))
	errb.Reset()
	if c := run([]string{"ship", "--once"}, &out, &errb); c != 1 || !strings.Contains(errb.String(), "ppm install anfs/nats") {
		t.Fatalf("exit %d err %q", c, errb.String())
	}
}

// ANFSD_PODMAN=off and ANFSD_WATCH=off (anfsd.local.env): podman and agm session watch are never
// started, podman.json and session-watch.json say off
func TestPodmanOff(t *testing.T) {
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	h := home(t, srv, "pw")
	os.MkdirAll(filepath.Join(h, ".config/anfsd"), 0o755)
	os.WriteFile(filepath.Join(h, ".config/anfsd/anfsd.local.env"), []byte("ANFSD_PODMAN=off\nANFSD_WATCH=off\n"), 0o644)
	bin := build(t)
	cmd := exec.Command(bin, "run")
	f, e := env(t, h)
	cmd.Env = e
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	st := filepath.Join(h, ".local/state/anfsd/podman.json")
	deadline := time.Now().Add(10 * time.Second)
	for {
		b, _ := os.ReadFile(st)
		if strings.Contains(string(b), `"state":"off"`) {
			break
		}
		if time.Now().After(deadline) {
			cmd.Process.Kill()
			t.Fatalf("podman.json %s; stderr:\n%s", b, stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(2500 * time.Millisecond)
	cmd.Process.Signal(syscall.SIGTERM)
	cmd.Wait()
	if n := f.PodmanStarts(); n != 0 {
		t.Errorf("podman started %d times", n)
	}
	if b, _ := os.ReadFile(filepath.Join(h, ".local/state/anfsd/session-watch.json")); !strings.Contains(string(b), `"state":"off"`) {
		t.Errorf("session-watch.json %s", b)
	}
	if _, err := os.Stat(filepath.Join(f.Log, "watch.started")); err == nil {
		t.Error("agm session watch started with ANFSD_WATCH=off")
	}
	if !strings.Contains(stderr.String(), "podman: off (ANFSD_PODMAN=off)") {
		t.Errorf("log:\n%s", stderr.String())
	}
}

// the notify sink: on, its consumer anfsd-notify (notify.test alone: no space turns anything on)
// and notify.json ok with the notifier anfs notify -n names (the fake anfs's, never the OS's);
// the old ANFSD_NOTIFY=off, no consumer and off, said
func TestNotifyOnAndOff(t *testing.T) {
	for _, on := range []bool{true, false} {
		srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
		h := home(t, srv, "pw")
		os.MkdirAll(filepath.Join(h, ".config/anfsd"), 0o755)
		local := "ANFSD_PODMAN=off\n"
		if !on {
			local += "ANFSD_NOTIFY=off\n"
		}
		os.WriteFile(filepath.Join(h, ".config/anfsd/anfsd.local.env"), []byte(local), 0o644)
		cmd := exec.Command(build(t), "run")
		_, e := env(t, h)
		cmd.Env = e
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		b, err := bus.Connect(bus.Options{URL: srv.URL(), User: "anfsd", Password: "pw"}, t.Logf)
		if err != nil {
			t.Fatal(err)
		}
		want := `"state":"ok","via":"terminal-notifier"`
		if !on {
			want = `"state":"off"`
		}
		st := filepath.Join(h, ".local/state/anfsd/notify.json")
		deadline := time.Now().Add(10 * time.Second)
		for {
			s, _ := os.ReadFile(st)
			_, rerr := b.JetStream().Consumer(context.Background(), bus.Stream, "anfsd-sink-report")
			if strings.Contains(string(s), want) && rerr == nil {
				break
			}
			if time.Now().After(deadline) {
				cmd.Process.Kill()
				t.Fatalf("notify.json %s; stderr:\n%s", s, stderr.String())
			}
			time.Sleep(50 * time.Millisecond)
		}
		time.Sleep(500 * time.Millisecond)
		c, cerr := b.JetStream().Consumer(context.Background(), bus.Stream, "anfsd-notify")
		switch {
		case on && cerr != nil:
			t.Errorf("no consumer anfsd-notify: %v", cerr)
		case on && strings.Join(c.CachedInfo().Config.FilterSubjects, " ") != "anfs.*.anfs.notify.test":
			t.Errorf("filters %v", c.CachedInfo().Config.FilterSubjects)
		case !on && cerr == nil:
			t.Error("ANFSD_NOTIFY=off, and a consumer anfsd-notify")
		}
		cmd.Process.Signal(syscall.SIGTERM)
		cmd.Wait()
		b.Close()
		if !on && (!strings.Contains(stderr.String(), "notify: off (ANFSD_NOTIFY=off") || !strings.Contains(stderr.String(), "ANFSD_NOTIFY=off is read for a while")) {
			t.Errorf("log:\n%s", stderr.String())
		}
	}
}

// anfsd run supervises a space's long-running agents (anfs-1msga): agm status --json lists them,
// agm up's marker starts one (agm __exec <space>/<role>), agm down's and a SIGHUP stop it, and
// anfsd stopping leaves it running (its next start adopts it)
func TestRunSupervisesAgents(t *testing.T) {
	if testing.Short() {
		t.Skip("a daemon")
	}
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	h := home(t, srv, "pw")
	os.MkdirAll(filepath.Join(h, ".config/anfsd"), 0o755)
	os.WriteFile(filepath.Join(h, ".config/anfsd/anfsd.local.env"), []byte("ANFSD_PODMAN=off\nANFSD_AGENTS_TICK=1s\n"), 0o644)
	f, e := env(t, h)
	ctl := filepath.Join(filepath.Dir(h), "ctl")
	os.WriteFile(filepath.Join(f.Ctl, "agm.json"), []byte(`[{"space":"anfs","space_id":"abcde23456","role":"coordinator","harness":"claude","session":"interactive","budget_usd":""}]`), 0o644)
	os.WriteFile(filepath.Join(f.Bin, "agm"), []byte(`#!/bin/sh
c="$(dirname "$HOME")/ctl"
case "$1" in
status) cat "$c/agm.json"; exit 0 ;;
__exec) echo "$$ $2 $ANFS_ACTOR" >> "$c/agm-starts"; trap 'exit 0' TERM; t="$(cat "$c/testpid")"; while kill -0 "$t" 2>/dev/null; do sleep 0.1; done ;;
esac
exit 64
`), 0o755)
	d := filepath.Join(h, ".local/state/anfsd/agents/abcde23456/coordinator")
	os.MkdirAll(d, 0o700)
	os.WriteFile(filepath.Join(d, "up"), []byte("up 2026-12-23T00:00:00Z by shell:t\n"), 0o600)
	// the fake ends when the test process is gone; every agent started is killed with its session
	// at the end, and one still there fails the test
	os.WriteFile(filepath.Join(f.Ctl, "testpid"), []byte(strconv.Itoa(os.Getpid())), 0o600)
	t.Cleanup(func() {
		b, _ := os.ReadFile(filepath.Join(ctl, "agm-starts"))
		var pids []int
		for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			var p int
			if fmt.Sscan(l, &p); p > 1 {
				pids = append(pids, p)
				syscall.Kill(-p, syscall.SIGKILL)
			}
		}
		deadline := time.Now().Add(3 * time.Second)
		for _, p := range pids {
			for syscall.Kill(-p, 0) == nil && time.Now().Before(deadline) {
				time.Sleep(20 * time.Millisecond)
			}
			if syscall.Kill(-p, 0) == nil {
				t.Errorf("the agent's session %d still runs after the test", p)
			}
		}
	})
	state := func() string { b, _ := os.ReadFile(filepath.Join(d, "state.json")); return string(b) }
	wait := func(cmd *exec.Cmd, stderr *syncBuf, want string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for !strings.Contains(state(), want) {
			if time.Now().After(deadline) {
				cmd.Process.Kill()
				t.Fatalf("state.json %s, want %s; stderr:\n%s", state(), want, stderr.String())
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	bin := build(t)
	daemon := func() (*exec.Cmd, *syncBuf) {
		cmd := exec.Command(bin, "run")
		cmd.Env = e
		stderr := &syncBuf{}
		cmd.Stderr = stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd, stderr
	}
	// state.json says running as the process starts: its line in agm-starts may come after
	starts := func(n int) []byte {
		deadline := time.Now().Add(5 * time.Second)
		b, _ := os.ReadFile(filepath.Join(ctl, "agm-starts"))
		for strings.Count(string(b), "\n") < n && time.Now().Before(deadline) {
			time.Sleep(50 * time.Millisecond)
			b, _ = os.ReadFile(filepath.Join(ctl, "agm-starts"))
		}
		return b
	}
	cmd, stderr := daemon()
	wait(cmd, stderr, `"state": "running"`)
	b := starts(1)
	var pid int
	var spec, actor string
	fmt.Sscan(string(b), &pid, &spec, &actor)
	if spec != "anfs/coordinator" || actor != "agent:coordinator" || syscall.Kill(pid, 0) != nil {
		t.Fatalf("started %q", b)
	}
	// agm down: the marker and a SIGHUP
	os.Remove(filepath.Join(d, "up"))
	os.WriteFile(filepath.Join(d, "down"), []byte("down 2026-12-23T00:00:01Z by shell:t\n"), 0o600)
	cmd.Process.Signal(syscall.SIGHUP)
	wait(cmd, stderr, `"state": "down"`)
	deadline := time.Now().Add(5 * time.Second)
	for syscall.Kill(pid, 0) == nil && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if syscall.Kill(pid, 0) == nil {
		t.Error("down: still running")
	}
	// agm up again; anfsd stops and leaves it, the next anfsd adopts it
	os.Remove(filepath.Join(d, "down"))
	os.WriteFile(filepath.Join(d, "up"), []byte("up 2026-12-23T00:00:02Z by shell:t\n"), 0o600)
	cmd.Process.Signal(syscall.SIGHUP)
	wait(cmd, stderr, `"state": "running"`)
	b = starts(2)
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	fmt.Sscan(lines[len(lines)-1], &pid)
	cmd.Process.Signal(syscall.SIGTERM)
	cmd.Wait()
	if syscall.Kill(pid, 0) != nil {
		t.Fatalf("anfsd stopped its agent; stderr:\n%s", stderr.String())
	}
	cmd, stderr = daemon()
	deadline = time.Now().Add(15 * time.Second)
	for !strings.Contains(stderr.String(), "adopted (pid "+strconv.Itoa(pid)+")") {
		if time.Now().After(deadline) {
			cmd.Process.Kill()
			t.Fatalf("not adopted; stderr:\n%s", stderr.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	time.Sleep(1500 * time.Millisecond)
	if b, _ := os.ReadFile(filepath.Join(ctl, "agm-starts")); strings.Count(string(b), "\n") != 2 {
		t.Errorf("starts %q", b)
	}
	cmd.Process.Signal(syscall.SIGTERM)
	cmd.Wait()
}

// syncBuf is a daemon's stderr, read while it writes
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
