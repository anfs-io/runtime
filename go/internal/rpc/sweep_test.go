package rpc

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// a pid that ran and is gone
func deadPid(t *testing.T) int {
	t.Helper()
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	return cmd.Process.Pid
}

func TestSweep(t *testing.T) {
	dir := t.TempDir()
	dead := strconv.Itoa(deadPid(t))
	mine := strconv.Itoa(os.Getpid())
	mk := func(name string) string {
		p := filepath.Join(dir, name)
		os.MkdirAll(filepath.Join(p, "run"), 0o700)
		os.WriteFile(filepath.Join(p, "run", "out"), []byte("password=x\n"), 0o600)
		return p
	}
	gone := []string{mk("anfs-rpc." + dead + ".aB3dE9"), mk("anfs-rpc.Old123")}
	old := time.Now().Add(-2 * time.Hour)
	os.Chtimes(gone[1], old, old)
	kept := []string{mk("anfs-rpc." + mine + ".xY7zQ2"), mk("anfs-rpc.New456"), mk("other." + dead + ".x")}
	// a link of that name and a file of that name are not swept, nor what the link names
	target := mk("target")
	os.Symlink(target, filepath.Join(dir, "anfs-rpc."+dead+".link"))
	os.WriteFile(filepath.Join(dir, "anfs-rpc."+dead+".file"), nil, 0o600)
	kept = append(kept, target, filepath.Join(dir, "anfs-rpc."+dead+".link"), filepath.Join(dir, "anfs-rpc."+dead+".file"))

	// the same directory twice (TMPDIR and /tmp may be one) is swept once
	n, err := Sweep([]string{dir, dir, filepath.Join(dir, "missing")}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Errorf("removed %d, want 2", n)
	}
	for _, p := range gone {
		if _, err := os.Lstat(p); !os.IsNotExist(err) {
			t.Errorf("%s is left", p)
		}
	}
	for _, p := range kept {
		if _, err := os.Lstat(p); err != nil {
			t.Errorf("%s is gone", p)
		}
	}
	if _, err := os.Stat(filepath.Join(target, "run", "out")); err != nil {
		t.Error("the link's target was swept")
	}
}

// Start sweeps Server.Sweep, and nothing when it names none
func TestStartSweeps(t *testing.T) {
	f := newFixture(t)
	dead := strconv.Itoa(deadPid(t))
	left := filepath.Join(f.dir, "anfs-rpc."+dead+".zz")
	os.MkdirAll(left, 0o700)
	srv := &Server{Anfs: filepath.Join(f.dir, "anfs"), Env: f.srv.Env, Tmp: f.dir, Logf: t.Logf, Sweep: []string{f.dir}}
	srv.Start(t.Context())
	srv.Wait(t.Context())
	if _, err := os.Lstat(left); !os.IsNotExist(err) {
		t.Error("Start did not sweep")
	}
}

// A running server sweeps again: what an anfs rpc KILLed after the start's sweep left
func TestSweepEvery(t *testing.T) {
	dir := t.TempDir()
	srv := &Server{Logf: t.Logf, Sweep: []string{dir}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go srv.sweepEvery(ctx, 50*time.Millisecond)
	left := filepath.Join(dir, "anfs-rpc."+strconv.Itoa(deadPid(t))+".zz")
	os.MkdirAll(left, 0o700)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Lstat(left); os.IsNotExist(err) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Error("the server did not sweep again")
}

// A run's output is never on disk by name: during the run and after it
func TestRunOutputUnnamed(t *testing.T) {
	f := newFixture(t)
	named := func() []string {
		var out []string
		ents, _ := os.ReadDir(f.dir)
		for _, e := range ents {
			if strings.HasPrefix(e.Name(), "anfsd-rpc-") {
				out = append(out, e.Name())
			}
		}
		return out
	}
	done := make(chan []string)
	go func() { done <- f.serve(t, "read", req(1, "t.slow", `{"secs":"1"}`)) }()
	time.Sleep(400 * time.Millisecond)
	if n := named(); len(n) > 0 {
		t.Errorf("during the run: %v", n)
	}
	if got := <-done; len(got) != 1 || got[0] != `{"jsonrpc":"2.0","id":1,"result":["slow"]}` {
		t.Errorf("got %q", got)
	}
	got := f.serve(t, "read", req(2, "t.fail", ""))
	if len(got) != 1 || !strings.Contains(got[0], `"the last line"`) {
		t.Errorf("a failure's stderr: %q", got)
	}
	if n := named(); len(n) > 0 {
		t.Errorf("after: %v", n)
	}
}
