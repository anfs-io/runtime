package schedule

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// decls reads declarations as the bus holds them (key, value), as internal/kv's view gives them
func decls(t *testing.T, kv map[string]string) []Declaration {
	t.Helper()
	var ds []Declaration
	for k, v := range kv {
		d, err := ParseEntry(k, []byte(v))
		if err != nil {
			t.Fatalf("%s: %v", k, err)
		}
		ds = append(ds, d)
	}
	return ds
}

func TestParseDeclared(t *testing.T) {
	ds := decls(t, map[string]string{
		"handler.anfs.cxm":   `{"package":"anfs/cxm","schedule":{"name":"context","every":"15m","run":["cxm","gather","--due","-a","--commit"],"timeout":"10m"}}`,
		"handler.anfs.rsm":   `{"package":"anfs/rsm","schedule":[{"every":"1h","run":["rsm","run","--due"]},{"name":"x","every":"1d","run":["rsm"]}]}`,
		"handler.anfs.bad":   `{"package":"anfs/bad","schedule":{"every":"30s","run":["bad"]}}`,
		"handler.anfs.path":  `{"package":"anfs/path","schedule":{"every":"5m","run":["/bin/sh","-c","x"]}}`,
		"handler.anfs.long":  `{"package":"anfs/long","schedule":{"every":"5m","run":["long"],"timeout":"3h"}}`,
		"handler.anfs.twice": `{"package":"anfs/twice","schedule":[{"every":"5m","run":["a"]},{"every":"5m","run":["b"]}]}`,
		"handler.anfs.none":  `{"package":"anfs/none"}`,
	})
	jobs, errs := ParseDeclared(ds)
	var keys []string
	for _, j := range jobs {
		keys = append(keys, j.Key()+" "+j.Every.String()+" "+j.Timeout.String())
	}
	want := "anfs/cxm/context 15m0s 10m0s|anfs/rsm/default 1h0m0s 10m0s|anfs/rsm/x 24h0m0s 10m0s|anfs/twice/default 5m0s 10m0s"
	if got := strings.Join(keys, "|"); got != want {
		t.Fatalf("jobs %q, want %q", got, want)
	}
	if len(errs) != 4 {
		t.Fatalf("errors %v, want 4 (30s, a path, 3h, a name twice)", errs)
	}
	joined := ""
	for _, e := range errs {
		joined += e.Error() + "\n"
	}
	for _, w := range []string{"anfs/bad/default: meta.schedule.every", "anfs/path/default: meta.schedule.run", "anfs/long/default: meta.schedule.timeout", "anfs/twice: meta.schedule: the name default twice"} {
		if !strings.Contains(joined, w) {
			t.Errorf("no error %q in %s", w, joined)
		}
	}
	// a value that is not one, or a key that is not its package's
	if _, err := ParseEntry("handler.anfs.x", []byte("nope")); err == nil {
		t.Error("not JSON: no error")
	}
	if _, err := ParseEntry("handler.anfs.x", []byte(`{"package":"anfs/y"}`)); err == nil || !strings.Contains(err.Error(), "its key would be handler.anfs.y") {
		t.Errorf("another's key: %v", err)
	}
	if Key("acme-ops/web-app") != "handler.acme-ops.web-app" {
		t.Error(Key("acme-ops/web-app"))
	}
}

// a fake tool in <dir>/bin, and the declarations from <dir>/decl.json (a key: value map, as the
// bus holds them): the tool appends its args and ANFS_ACTOR to calls, and exits with the code in
// <dir>/exit (0 when none)
func fakes(t *testing.T, decl string) (string, []string) {
	t.Helper()
	d := t.TempDir()
	bin := filepath.Join(d, "bin")
	os.MkdirAll(bin, 0o755)
	os.WriteFile(filepath.Join(d, "decl.json"), []byte(decl), 0o644)
	os.WriteFile(filepath.Join(bin, "faketool"), []byte("#!/bin/sh\necho \"$* actor=$ANFS_ACTOR pwd=$(pwd -P) secret=${GH_TOKEN:-none}\" >> \""+d+"/calls\"\necho out-line\n"+
		"[ -f \""+d+"/sleep\" ] && sleep 30\nexit $(cat \""+d+"/exit\" 2>/dev/null || echo 0)\n"), 0o755)
	home := filepath.Join(d, "home")
	os.MkdirAll(home, 0o755)
	env := []string{"PATH=" + bin + ":/usr/bin:/bin", "HOME=" + home, "GH_TOKEN=s3cret", "ANFSD_X=1"}
	return d, env
}

const oneDecl = `{"handler.anfs.fake":{"package":"anfs/fake","schedule":{"name":"tick","every":"15m","run":["faketool","gather","--due"],"timeout":"2s"}}}`

// declared: Runner.Declared from <d>/decl.json (unreadable: not ok, as the bus away)
func declared(d string) func() ([]Declaration, []error, bool) {
	return func() ([]Declaration, []error, bool) {
		b, err := os.ReadFile(filepath.Join(d, "decl.json"))
		if err != nil {
			return nil, nil, false
		}
		var m map[string]json.RawMessage
		if json.Unmarshal(b, &m) != nil {
			return nil, nil, false
		}
		var ds []Declaration
		var errs []error
		for k, v := range m {
			x, err := ParseEntry(k, v)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			ds = append(ds, x)
		}
		return ds, errs, true
	}
}

func TestRunnerRunsWhenDueOnly(t *testing.T) {
	d, env := fakes(t, oneDecl)
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	r := &Runner{Declared: declared(d), Dir: filepath.Join(d, "state"), Events: filepath.Join(d, "events"), Env: env, Now: clock}
	ctx := context.Background()
	r.Step(ctx)
	r.Wait()
	calls, _ := os.ReadFile(filepath.Join(d, "calls"))
	home, _ := filepath.EvalSymlinks(filepath.Join(d, "home"))
	if got := string(calls); got != "gather --due actor=anfsd pwd="+home+" secret=none\n" {
		t.Fatalf("calls %q", got)
	}
	st := r.ReadStatus(r.Jobs()[0])
	if st.State != "ok" || st.Exit == nil || *st.Exit != 0 || st.LastStart != "2026-12-23T09:00:00Z" {
		t.Fatalf("status %+v", st)
	}
	if b, _ := os.ReadFile(filepath.Join(d, "state", "anfs", "fake", "tick", "out.log")); string(b) != "out-line\n" {
		t.Fatalf("out.log %q", b)
	}
	// not again before every; a new Runner (anfsd restarted) reads status.json
	mu.Lock()
	now = now.Add(14 * time.Minute)
	mu.Unlock()
	r2 := &Runner{Declared: declared(d), Dir: r.Dir, Events: r.Events, Env: env, Now: clock}
	r2.Step(ctx)
	r2.Wait()
	if calls, _ := os.ReadFile(filepath.Join(d, "calls")); strings.Count(string(calls), "\n") != 1 {
		t.Fatalf("ran again early: %q", calls)
	}
	mu.Lock()
	now = now.Add(time.Minute)
	mu.Unlock()
	r2.Step(ctx)
	r2.Wait()
	if calls, _ := os.ReadFile(filepath.Join(d, "calls")); strings.Count(string(calls), "\n") != 2 {
		t.Fatalf("did not run when due: %q", calls)
	}
	if _, err := os.Stat(filepath.Join(d, "events")); err == nil {
		t.Fatal("an event for a run that passed")
	}
}

func TestRunnerFailureIsAnEvent(t *testing.T) {
	d, env := fakes(t, oneDecl)
	os.WriteFile(filepath.Join(d, "exit"), []byte("3"), 0o644)
	r := &Runner{Declared: declared(d), Dir: filepath.Join(d, "state"), Events: filepath.Join(d, "events"), Env: env}
	r.Step(context.Background())
	r.Wait()
	st := r.ReadStatus(r.Jobs()[0])
	if st.State != "failed" || *st.Exit != 3 || st.Reason != "exit" {
		t.Fatalf("status %+v", st)
	}
	files, _ := filepath.Glob(filepath.Join(d, "events", "machine", "*.jsonl"))
	if len(files) != 1 {
		t.Fatalf("event files %v", files)
	}
	b, _ := os.ReadFile(files[0])
	var ev struct {
		Type    string            `json:"type"`
		Subject string            `json:"subject"`
		Data    map[string]string `json:"data"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(b))), &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Type != "io.anfs.schedule.failed" || ev.Subject != "anfs/fake/tick" || ev.Data["exit"] != "3" || ev.Data["reason"] != "exit" {
		t.Fatalf("event %+v", ev)
	}
}

func TestRunnerTimeoutKillsTheGroup(t *testing.T) {
	d, env := fakes(t, oneDecl)
	os.WriteFile(filepath.Join(d, "sleep"), nil, 0o644)
	r := &Runner{Declared: declared(d), Dir: filepath.Join(d, "state"), Env: env}
	began := time.Now()
	r.Step(context.Background())
	r.Wait()
	if time.Since(began) > 15*time.Second {
		t.Fatalf("took %s", time.Since(began))
	}
	if st := r.ReadStatus(r.Jobs()[0]); st.State != "failed" || st.Reason != "timeout" {
		t.Fatalf("status %+v", st)
	}
}

func TestRunnerOffAndReload(t *testing.T) {
	d, env := fakes(t, `{}`)
	r := &Runner{Declared: declared(d), Dir: filepath.Join(d, "state"), Env: env, Off: "ANFS_ANFSD_SCHEDULE=off"}
	r.Start(context.Background())
	r.Wait()
	if len(r.Jobs()) != 0 {
		t.Fatal("jobs while off")
	}
	r.Off = ""
	r.Step(context.Background())
	if len(r.Jobs()) != 0 {
		t.Fatalf("jobs %v", r.Jobs())
	}
	os.WriteFile(filepath.Join(d, "decl.json"), []byte(oneDecl), 0o644)
	r.Step(context.Background()) // not read again before RediscoverEvery
	if len(r.Jobs()) != 0 {
		t.Fatal("read again early")
	}
	r.Reload()
	r.Step(context.Background())
	r.Wait()
	if len(r.Jobs()) != 1 {
		t.Fatalf("after Reload: %v", r.Jobs())
	}
	// the bus away: the jobs known are kept
	os.Remove(filepath.Join(d, "decl.json"))
	r.Reload()
	r.Step(context.Background())
	r.Wait()
	if len(r.Jobs()) != 1 {
		t.Fatalf("the bus away: %v", r.Jobs())
	}
}
