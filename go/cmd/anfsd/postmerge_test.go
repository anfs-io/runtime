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
	"github.com/anfs-io/runtime/go/internal/postmerge"
	"github.com/anfs-io/runtime/go/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

// post_merge: end to end: anfsd run with a space naming anfs/kernel's suite; a source.updated for anfs/kernel's
// main in the machine scope's spool is a run of the suite (a script committed in the temp source) in a
// scratch checkout, then tests.passed in the space on the bus and the result in
// ~/.local/state/anfsd/post-merge/anfs/kernel/<commit>/. anfsd rules --json shows the space's post_merge:.
func TestRunPostMerge(t *testing.T) {
	bin := build(t)
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	h := home(t, srv, "pw")
	f, e := env(t, h)
	dir := installSpace(t, f, h)
	os.WriteFile(filepath.Join(dir, "space.yml"), []byte(spaceYML+"post_merge: {anfs/kernel: [packages/anfs/tests/all, --rerun]}\n"), 0o644)
	src := filepath.Join(h, ".local/share/anfs/sources/anfs/kernel")
	os.MkdirAll(filepath.Join(src, "packages/anfs/tests"), 0o755)
	os.WriteFile(filepath.Join(src, "packages/anfs/tests/all"), []byte("#!/bin/sh\necho '2 passed, 0 failed, 1 files, 8 at a time, 0s'\n"), 0o755)
	git := func(args ...string) string {
		c := exec.Command("git", append([]string{"-C", src, "-c", "user.name=t", "-c", "user.email=t@t"}, args...)...)
		c.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
		out, err := c.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q", "-b", "main")
	git("add", "-A")
	git("commit", "-q", "-m", "first")
	head := git("rev-parse", "HEAD")

	var out, errb bytes.Buffer
	cmdEnv(t, e)
	if c := run([]string{"rules", "--json"}, &out, &errb); c != 0 {
		t.Fatalf("exit %d: %s", c, errb.String())
	}
	var rows []ruleRow
	json.Unmarshal(out.Bytes(), &rows)
	if len(rows) == 0 || strings.Join(rows[0].PostMerge["anfs/kernel"], " ") != "packages/anfs/tests/all --rerun" || rows[0].PostMergeError != "" {
		t.Errorf("rules: %s", out.String())
	}

	os.MkdirAll(filepath.Join(h, ".local/state/anfs/events/abcde23456"), 0o755)
	cmd := exec.Command(bin, "run")
	cmd.Env = e
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()
	b, err := bus.Connect(bus.Options{URL: srv.URL(), User: "anfsd", Password: "pw"}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	ctx := context.Background()
	deadline := time.Now().Add(15 * time.Second)
	for {
		if _, err := b.JetStream().Consumer(ctx, bus.Stream, "anfsd-dispatch"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no consumer; stderr:\n%s", stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	events := filepath.Join(h, ".local/state/anfs/events")
	up, err := cloudevent.Append(events, cloudevent.New{Scope: "machine", Type: "source.updated", Subject: "anfs/kernel", Actor: "shell:t",
		Data: map[string]string{"from": strings.Repeat("0", 40), "to": head}})
	if err != nil {
		t.Fatal(err)
	}
	var passed cloudevent.Event
	deadline = time.Now().Add(20 * time.Second)
	for passed.ID == "" {
		s, _ := b.JetStream().Stream(ctx, bus.Stream)
		if c, _ := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{FilterSubjects: []string{"anfs.abcde23456.anfs.tests.>"}}); c != nil {
			if m, err := c.Next(jetstream.FetchMaxWait(200 * time.Millisecond)); err == nil {
				passed, _ = cloudevent.Parse(m.Data())
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no tests.* on the bus\nstderr:\n%s", stderr.String())
		}
	}
	if passed.Short() != "tests.passed" || passed.Subject != "anfs/kernel" || passed.Data["commit"] != head || passed.Data["trigger"] != up.ID ||
		passed.Data["summary"] != "2 passed, 0 failed, 1 files, 8 at a time, 0s" || passed.Actor != "anfsd" {
		t.Errorf("%+v", passed)
	}
	var res postmerge.Result
	rb, _ := os.ReadFile(filepath.Join(h, ".local/state/anfsd/post-merge/anfs/kernel", head, "result.json"))
	if json.Unmarshal(rb, &res) != nil || res.Result != postmerge.Passed || res.Space != "anfs-dev" {
		t.Errorf("result.json: %s", rb)
	}
	cmd.Process.Signal(syscall.SIGTERM)
	if err := cmd.Wait(); err != nil {
		t.Fatalf("exit: %v\n%s", err, stderr.String())
	}
	for _, w := range []string{"post-merge anfs/kernel: " + head[:7] + ": packages/anfs/tests/all --rerun", "post-merge anfs/kernel: " + head[:7] + " passed: 2 passed, 0 failed"} {
		if !strings.Contains(stderr.String(), w) {
			t.Errorf("log lacks %q:\n%s", w, stderr.String())
		}
	}
}

// cmdEnv puts e into the test process (run() reads os.Getenv)
func cmdEnv(t *testing.T, e []string) {
	for _, kv := range e {
		k, v, _ := strings.Cut(kv, "=")
		t.Setenv(k, v)
	}
}
