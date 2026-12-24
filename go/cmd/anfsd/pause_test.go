package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/kv"
	"github.com/anfs-io/runtime/go/internal/supervise"
	"github.com/anfs-io/runtime/go/internal/testnats"
)

// runningd: anfsd run in h until stop; its log
type runningd struct {
	t      *testing.T
	cmd    *exec.Cmd
	stderr *syncBuf
}

func startDaemon(t *testing.T, bin string, e []string) *runningd {
	t.Helper()
	d := &runningd{t: t, cmd: exec.Command(bin, "run"), stderr: &syncBuf{}}
	d.cmd.Env = e
	d.cmd.Stderr = d.stderr
	if err := d.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.cmd.Process.Kill() })
	return d
}

func (d *runningd) waitLog(s string, within time.Duration) {
	d.t.Helper()
	deadline := time.Now().Add(within)
	for !strings.Contains(d.stderr.String(), s) {
		if time.Now().After(deadline) {
			d.t.Fatalf("log lacks %q:\n%s", s, d.stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (d *runningd) stop() {
	d.t.Helper()
	d.cmd.Process.Signal(syscall.SIGTERM)
	if err := d.cmd.Wait(); err != nil {
		d.t.Fatalf("exit: %v\n%s", err, d.stderr.String())
	}
}

// The pause is the bus's alone (anfs-1e99h Q3), proved before the flag file went: a pause written
// while anfsd is stopped (agm pause, anfsd down) holds after its start, a run of a matching event
// waiting, never started; agm resume (a newer key) starts it. No flag file is read or written.
func TestPauseWhileStoppedHoldsAfterStart(t *testing.T) {
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	resumed(t, srv, "pw")
	h := home(t, srv, "pw")
	f, e := env(t, h)
	writeSpace(t, f, filepath.Join(h, "spaces", "anfs-dev"), `id: abcde23456
agm:
  coordinator: {harness: claude}
anfsd:
  rules:
    - {name: look, on: {type: report.created}, wake: coordinator, job: none, prompt: "look at {{subject}}"}
`)
	events := filepath.Join(h, ".local/state/anfs/events")
	os.MkdirAll(filepath.Join(events, "abcde23456"), 0o755)
	bin := build(t)

	// a first start: not paused (agm's key an hour old says so), the consumer made; then stopped
	d := startDaemon(t, bin, e)
	d.waitLog("consumer anfsd-dispatch: ready", 20*time.Second)
	d.waitLog("dispatch: not paused (the bus's dispatch.pause)", 10*time.Second)
	d.stop()

	// anfsd down: the person pauses (agm pause writes agm's bucket)
	since := time.Now().UTC().Format(time.RFC3339)
	setPause(t, srv, "pw", "agm", kv.Pause{Paused: true, Since: since, By: "shell:person", Reason: "held across a restart"})

	d = startDaemon(t, bin, e)
	d.waitLog("dispatch: paused: since "+since+" by shell:person: held across a restart", 20*time.Second)
	// the durable consumer is the first start's
	d.waitLog("shipping", 10*time.Second)
	filed, err := cloudevent.Append(events, cloudevent.New{Scope: "abcde23456", Type: "report.created", Subject: "r-held",
		Actor: "shell:t", SpacePath: "anfs-dev"})
	if err != nil {
		t.Fatal(err)
	}
	runs := supervise.Store{Dir: filepath.Join(h, ".local/state/anfsd/runs")}
	state := func() string {
		recs, _ := runs.All()
		for _, r := range recs {
			if r.Subject == "r-held" {
				return r.State
			}
		}
		return ""
	}
	deadline := time.Now().Add(20 * time.Second)
	for state() == "" {
		if time.Now().After(deadline) {
			t.Fatalf("no run for %s:\n%s", filed.ID, d.stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(2 * time.Second)
	if st := state(); st != supervise.Submitted || len(f.Starts()) != 0 {
		t.Fatalf("paused, the run is %s with %d starts:\n%s", st, len(f.Starts()), d.stderr.String())
	}
	d.waitLog("dispatch paused (since "+since+" by shell:person: held across a restart): 1 runs wait", time.Second)
	if _, err := os.Stat(filepath.Join(h, ".local/state/anfsd/paused")); !os.IsNotExist(err) {
		t.Errorf("a pause flag file: %v", err)
	}
	// dispatch.json says it (anfs bus status's pause row)
	dj := filepath.Join(h, ".local/state/anfsd/dispatch.json")
	paused := func() string {
		var st supervise.SpendState
		b, _ := os.ReadFile(dj)
		json.Unmarshal(b, &st)
		return st.Paused
	}
	if p := paused(); p != "since "+since+" by shell:person: held across a restart" {
		t.Errorf("dispatch.json's paused: %q", p)
	}

	// agm resume (newer): the run starts
	setPause(t, srv, "pw", "agm", kv.Pause{Paused: false, Since: time.Now().UTC().Add(time.Second).Format(time.RFC3339), By: "shell:person"})
	deadline = time.Now().Add(20 * time.Second)
	for st := state(); st != supervise.Completed; st = state() {
		if time.Now().After(deadline) {
			t.Fatalf("resumed, the run is %s:\n%s", st, d.stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(f.Starts()) != 1 {
		t.Errorf("starts %d", len(f.Starts()))
	}
	d.waitLog("dispatch resumed", time.Second)
	if p := paused(); p != "" {
		t.Errorf("resumed, dispatch.json's paused: %q", p)
	}
	d.stop()
}

// anfsd migrate: an older anfsd's flag moved into anfsd's bucket, read back, the flag left; again,
// nothing moved; a newer resume elsewhere wins over it, said with exit 1
func TestMigrateMovesThePauseFlag(t *testing.T) {
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	h := home(t, srv, "pw")
	_, e := env(t, h)
	bin := build(t)
	migrate := func() (string, string, int) {
		c := exec.Command(bin, "migrate")
		c.Env = e
		var out, errb bytes.Buffer
		c.Stdout, c.Stderr = &out, &errb
		err := c.Run()
		code := 0
		if x, ok := err.(*exec.ExitError); ok {
			code = x.ExitCode()
		} else if err != nil {
			t.Fatal(err)
		}
		return out.String(), errb.String(), code
	}
	out, _, code := migrate()
	if code != 0 || !strings.Contains(out, "the pause flag: none") {
		t.Fatalf("no flag: %d %q", code, out)
	}
	flag := filepath.Join(h, ".local/state/anfsd/paused")
	os.MkdirAll(filepath.Dir(flag), 0o700)
	line := "since 2026-12-23T16:49:54Z by shell:person: the person's pause, restored"
	os.WriteFile(flag, []byte(line+"\n"), 0o600)
	out, errs, code := migrate()
	if code != 0 || !strings.Contains(out, "the pause flag moved to the bus (bucket anfsd, dispatch.pause): "+line) ||
		!strings.Contains(out, "the bus: paused (anfsd's): "+line) || !strings.Contains(out, "rm "+flag) {
		t.Fatalf("migrate: %d %q %q", code, out, errs)
	}
	if _, err := os.Stat(flag); err != nil {
		t.Errorf("the flag went: %v", err)
	}
	b, _ := bus.Connect(bus.Options{URL: srv.URL(), User: "anfsd", Password: "pw"}, t.Logf)
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b.WaitConnected(ctx)
	st, err := b.JetStream().KeyValue(ctx, kv.Own)
	if err != nil {
		t.Fatal(err)
	}
	en, err := st.Get(ctx, kv.PauseKey)
	if err != nil {
		t.Fatal(err)
	}
	if p, _, err := kv.ParsePause(en.Value()); err != nil || p.Line() != line || !p.Paused {
		t.Errorf("on the bus: %+v %v", p, err)
	}
	out, _, code = migrate()
	if code != 0 || !strings.Contains(out, "the pause flag is on the bus already") {
		t.Errorf("again: %d %q", code, out)
	}
	setPause(t, srv, "pw", "agm", kv.Pause{Paused: false, Since: "2026-12-24T00:00:00Z", By: "shell:person"})
	_, errs, code = migrate()
	if code != 1 || !strings.Contains(errs, "the bus says not paused: agm's newer dispatch.pause") {
		t.Errorf("a newer resume: %d %q", code, errs)
	}
}
