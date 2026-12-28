package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/config"
	"github.com/anfs-io/runtime/go/internal/kv"
	"github.com/anfs-io/runtime/go/internal/land"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
	"github.com/anfs-io/runtime/go/internal/testfake"
	"github.com/anfs-io/runtime/go/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

const spaceYML = `id: abcde23456
---
# 06b: a space's coordinator; its runs still load no settings file (match's command keeps
# --setting-sources=); its wake, window and arm are agm's, accepted and ignored
agm:
  coordinator: {harness: claude, budget_usd: 2, wake: [report.created, approval.requested], window: 5s, arm: hooks}
  hooks: {start: {read: [CONTEXT.md]}}
  routes:
    - name: fix-core-report
      on: {type: report.created, data: {to: file, package: "core/*"}}
      wake: coordinator
      job: {name: "fix-{{subject}}", repos: [core]}
      prompt_file: prompts/report-created.md
      timeout: 2h
      land: [merge, install]
      verify: [agm, job, run, "{{job}}", core, --, packages/anfs/tests/all]
    - name: off
      enabled: false
      on: {type: report.created}
      wake: coordinator
      job: none
      tools: [Read, "Bash(anfs bug show:*)"]
      prompt: "look at {{subject}}"
    - name: loop
      on: {type: "run.*"}
      wake: coordinator
      prompt: x
anfsd:
  access:
    - {path: ~/notes, mode: write}
`

// spaceWith: spaceYML with a key more in its anfsd: block (dispatcher: none)
func spaceWith(key string) string {
	return strings.Replace(spaceYML, "anfsd:\n", "anfsd:\n  "+key+"\n", 1)
}

// a space installed in the temp HOME, and wsm's and agm's projections of it on the test's bus
func installSpace(t *testing.T, f *testfake.Fakes, home string) string {
	dir := filepath.Join(home, "spaces", "anfs-dev")
	os.MkdirAll(filepath.Join(dir, "prompts"), 0o755)
	os.WriteFile(filepath.Join(dir, "prompts/report-created.md"), []byte("Fix {{subject}}: {{data.title}}.\n"), 0o644)
	writeSpace(t, f, dir, spaceYML)
	return dir
}

// writeSpace writes the space's space.yml and publishes on the test's bus (useBus) wsm's projection
// of it as wsm projection apply does (anfs-1e99h Q6) and agm's as agm route apply does (Q5)
func writeSpace(t *testing.T, f *testfake.Fakes, dir, yml string) {
	os.MkdirAll(dir, 0o755)
	os.WriteFile(filepath.Join(dir, "space.yml"), []byte(yml), 0o644)
	if testBus.srv != nil {
		keys, values := testfake.SpacesProjection(t, testHost, testfake.WsmRow(t, filepath.Base(dir), dir), `{"space":"other","status":"ok","dir":null,"id":null}`)
		for i, k := range keys {
			putKV(t, testBus.srv, testBus.pw, "wsm", k, values[i])
		}
		k, v := testfake.AgmProjection(t, filepath.Base(dir), dir, testHost)
		putKV(t, testBus.srv, testBus.pw, "agm", k, v)
	}
}

// testHost is the host the tests' anfsd runs as (no ANFS_HOST in its environment: this machine's
// name, as config.Host makes it): the projections' keys carry it
var testHost = config.Host(func(string) string { return "" }, config.Link{}, os.Hostname)

// the test's bus (useBus; home calls it): writeSpace publishes there
var testBus struct {
	srv *testnats.Server
	pw  string
}

func useBus(t *testing.T, srv *testnats.Server, pw string) {
	testBus.srv, testBus.pw = srv, pw
	t.Cleanup(func() { testBus.srv = nil })
}

// oneShot: a test that runs a one-shot command in this process (anfsd routes, match) reads the bus
// as anfsd's user: a server of its own, the fakes' HOME holding its port and password, the XDG
// homes there (never this machine's NATS), this host testHost
func oneShot(t *testing.T, f *testfake.Fakes) {
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	for k, v := range map[string]string{"XDG_STATE_HOME": f.Home + "/.local/state", "XDG_CONFIG_HOME": f.Home + "/.config",
		"XDG_DATA_HOME": f.Home + "/.local/share", "XDG_CACHE_HOME": f.Home + "/.cache", "ANFS_HOST": testHost} {
		t.Setenv(k, v)
	}
	for _, k := range []string{"ANFS_STATE_HOME", "ANFS_CONFIG_HOME", "ANFS_DATA_HOME", "ANFS_ANFSD_STATE_HOME", "ANFS_ANFSD_CONFIG_HOME"} {
		t.Setenv(k, "")
	}
	ns := filepath.Join(f.Home, ".local/state/anfs/tools/nats")
	os.MkdirAll(filepath.Join(ns, "users"), 0o700)
	os.WriteFile(filepath.Join(ns, "port"), []byte(strconv.Itoa(srv.Port)+"\n"), 0o600)
	os.WriteFile(filepath.Join(ns, "users/anfsd"), []byte("pw\n"), 0o600)
	useBus(t, srv, "pw")
}

func TestRoutesCommand(t *testing.T) {
	f := testfake.New(t)
	f.Setenv(t)
	oneShot(t, f)
	dir := installSpace(t, f, f.Home)
	var out, errb bytes.Buffer
	if c := run([]string{"routes", "--json"}, &out, &errb); c != 0 {
		t.Fatalf("exit %d: %s", c, errb.String())
	}
	var rows []routeRow
	if err := json.Unmarshal(out.Bytes(), &rows); err != nil {
		t.Fatalf("%v: %s", err, out.String())
	}
	got := []string{}
	for _, r := range rows {
		got = append(got, r.Space+"/"+r.Route+"="+r.Status)
	}
	if strings.Join(got, " ") != "anfs-dev/fix-core-report=ok anfs-dev/off=disabled anfs-dev/loop=invalid" {
		t.Errorf("%v", got)
	}
	if rows[0].On != "report.created package=core/* to=file" || rows[0].Job != "fix-{{subject}}" ||
		rows[0].Harness != "claude" || rows[0].SpaceID != "abcde23456" || !strings.Contains(rows[2].Reason, "a run would start runs") || rows[1].Enabled {
		t.Errorf("%+v", rows)
	}
	// 04: land:, verify: as written, the file's anfsd.approvals (all person: it has none)
	if strings.Join(rows[0].Land, ",") != "merge,install" || strings.Join(rows[0].Verify, " ") != "agm job run {{job}} core -- packages/anfs/tests/all" ||
		rows[0].Approvals != "merge=person,install=person,push=person" || rows[0].ApprovalsError != "" || len(rows[1].Land) != 0 {
		t.Errorf("%+v", rows[0])
	}
	// the tool set (anfs-f03d): the read-only default when none is declared, else the rule's
	if strings.Join(rows[0].Tools, " ") != "Read Grep Glob" || rows[0].ToolsFrom != "default" ||
		strings.Join(rows[1].Tools, "|") != "Read|Bash(anfs bug show:*)" || rows[1].ToolsFrom != "rule" {
		t.Errorf("tools %+v", rows[:2])
	}
	// a file named: its space's path from wsm (the id), and the table
	out.Reset()
	if c := run([]string{"routes", filepath.Join(dir, "space.yml")}, &out, &errb); c != 0 {
		t.Fatal(errb.String())
	}
	if !strings.HasPrefix(out.String(), "ROUTE ") || !strings.Contains(out.String(), "fix-core-report  ok ") || !strings.Contains(out.String(), "anfs-dev") ||
		!strings.Contains(out.String(), " TOOLS") || !strings.Contains(out.String(), "Read Grep Glob (default)") || !strings.Contains(out.String(), "Read Bash(anfs bug show:*)") {
		t.Errorf("%s", out.String())
	}
	// no claude on PATH: unavailable (not invalid), saying so
	os.Remove(filepath.Join(f.Bin, "claude"))
	out.Reset()
	run([]string{"routes", "--json"}, &out, &errb)
	if !strings.Contains(out.String(), "claude is not on anfsd's PATH") || !strings.Contains(out.String(), `"status":"unavailable"`) {
		t.Errorf("%s", out.String())
	}
	if c := run([]string{"routes", "--bogus"}, &out, &errb); c != 64 {
		t.Errorf("exit %d", c)
	}
}

// --notify: anfsd's own routes (anfsd.routes), each with its status, a wake route there invalid
// (it is agm's); agm's projection missing: one route of the space, missing, saying so (anfs-1e99h Q13)
func TestRoutesNotifyAndMissing(t *testing.T) {
	f := testfake.New(t)
	f.Setenv(t)
	oneShot(t, f)
	dir := installSpace(t, f, f.Home)
	writeSpace(t, f, dir, spaceWith("routes:\n    - {name: tell, on: run.failed, notify: person}\n    - {name: off, on: run.completed, notify: person, enabled: false}\n    - {name: woke, on: report.created, wake: coordinator, prompt: x}"))
	var out, errb bytes.Buffer
	if c := run([]string{"routes", "--notify", "--json"}, &out, &errb); c != 0 {
		t.Fatalf("exit %d: %s", c, errb.String())
	}
	var rows []notifyRow
	if err := json.Unmarshal(out.Bytes(), &rows); err != nil {
		t.Fatalf("%v: %s", err, out.String())
	}
	got := []string{}
	for _, r := range rows {
		got = append(got, r.Route+"="+r.Status+":"+r.On+":"+r.Notify)
	}
	if strings.Join(got, " ") != "tell=ok:run.failed:person off=disabled:run.completed:person" || rows[0].SpaceID != "abcde23456" {
		t.Errorf("%v %s", got, out.String())
	}
	out.Reset()
	run([]string{"routes", "--json"}, &out, &errb)
	if !strings.Contains(out.String(), `"route":"woke","status":"invalid"`) || !strings.Contains(out.String(), "a route that wakes the coordinator is agm.routes now") {
		t.Errorf("%s", out.String())
	}
	out.Reset()
	if c := run([]string{"routes", "--notify"}, &out, &errb); c != 0 || !strings.HasPrefix(out.String(), "ROUTE ") || !strings.Contains(out.String(), "tell  ") {
		t.Errorf("exit %d: %s", c, out.String())
	}
	// agm's projection gone from the bus: nothing of the space loads, one route says why
	delKV(t, testBus.srv, testBus.pw, "agm", space.RoutesKey(testHost, "abcde23456"))
	out.Reset()
	run([]string{"routes", "--json"}, &out, &errb)
	var rr []routeRow
	json.Unmarshal(out.Bytes(), &rr)
	if len(rr) != 2 || rr[1].Status != space.StatusMissing || rr[0].Route != "woke" || !strings.Contains(rr[1].Reason, "agm's projection of the space is not on the bus (routes."+testHost+".abcde23456)") {
		t.Errorf("%s", out.String())
	}
}

func TestMatchCommand(t *testing.T) {
	f := testfake.New(t)
	f.Setenv(t)
	oneShot(t, f)
	installSpace(t, f, f.Home)
	var out, errb bytes.Buffer
	args := []string{"match", "--type", "report.created", "--subject", "r-20261023-9", "--space", "anfs-dev",
		"--data", "to=file", "--data", "package=core/pcm", "--data", "title=It broke"}
	if c := run(args, &out, &errb); c != 0 {
		t.Fatalf("exit %d: %s", c, errb.String())
	}
	s := out.String()
	for _, want := range []string{
		"event: report.created r-20261023-9 in anfs-dev by shell",
		"anfs-dev/fix-core-report (ok): submit",
		"job:     agm job new fix-r-20261023-9 core",
		"command: claude -p --output-format stream-json --verbose --permission-mode manual --permission-prompts none --settings '<run dir>/claude.json' --setting-sources= --strict-mcp-config --tools Read,Grep,Glob --add-dir ",
		"--max-budget-usd 2",
		"  verify:  agm job run fix-r-20261023-9 core -- packages/anfs/tests/all (in the job, after the run exits 0 with commits)",
		"  land:    merge, install (each an approval: agm message)",
		`-- 'Fix r-20261023-9: It broke. (+ anfsd'\''s footer)'`,
		"anfs-dev/off (disabled): disabled: would submit, but the rule has enabled: false",
		"anfs-dev/loop (invalid): invalid: ",
		"ANFS_EVENT_SPOOL_DIR=<run dir>/events",
		"--tools Read,Bash --allowedTools 'Bash(anfs bug show:*)' --add-dir ",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("no %q in:\n%s", want, s)
		}
	}
	// the names of anfsd's environment that pass: the allow-list, never the fakes' or a token
	if i := strings.Index(s, "passes:  "); i < 0 || strings.Contains(s[i:i+strings.Index(s[i:], "\n")], "FAKE_") ||
		!strings.Contains(s[i:i+strings.Index(s[i:], "\n")], " PATH ") {
		t.Errorf("passes:\n%s", s)
	}
	// nothing written, nothing started
	if _, err := os.Stat(filepath.Join(f.Home, ".local/state/anfs/tools/anfsd/runs")); !os.IsNotExist(err) {
		t.Error("match wrote runs/")
	}
	if len(f.Starts()) != 0 || len(f.AnfsCalls()) != 0 {
		t.Error("match started something")
	}
	// an event from a file, not matching
	ev := filepath.Join(t.TempDir(), "ev.json")
	l, _, _ := cloudevent.Line(cloudevent.New{Scope: "abcde23456", Type: "report.created", Subject: "r-1", Actor: "shell:t",
		Data: map[string]string{"to": "file", "package": "stack/go"}}, time.Now())
	os.WriteFile(ev, l, 0o644)
	out.Reset()
	if c := run([]string{"match", "--json", "--event", ev}, &out, &errb); c != 0 {
		t.Fatal(errb.String())
	}
	var rows []matchRow
	json.Unmarshal(out.Bytes(), &rows)
	if len(rows) != 3 || rows[0].Result != "no match" || rows[0].Why != "data.package: stack/go is not core/*" || rows[1].Result != "disabled" {
		t.Errorf("%+v", rows)
	}
	if c := run([]string{"match"}, &out, &errb); c != 64 {
		t.Errorf("no event: exit %d", c)
	}
}

func TestRenderCommand(t *testing.T) {
	r, w, _ := os.Pipe()
	w.WriteString(`{"type":"assistant","message":{"content":[{"type":"text","text":"hello"}]}}` + "\nplain\n")
	w.Close()
	old := os.Stdin
	os.Stdin = r
	defer func() { os.Stdin = old }()
	var out, errb bytes.Buffer
	if c := run([]string{"render", "claude"}, &out, &errb); c != 0 || out.String() != "hello\nplain\n" {
		t.Errorf("%d %q", c, out.String())
	}
}

// anfsd run with a rule: a report.created line in the spool is a run (the fake harness), and its
// run.submitted, run.working, run.completed, run.resolved are in the spool and on the bus;
// SIGTERM leaves anfsd with exit 0
func TestRunDispatches(t *testing.T) {
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	resumed(t, srv, "pw")
	h := home(t, srv, "pw")
	f, e := env(t, h)
	installSpace(t, f, h)
	// the spool as a host has it (a scope directory made later is seen by the 30 s reconcile)
	os.MkdirAll(filepath.Join(h, ".local/state/anfs/events/abcde23456"), 0o755)
	bin := build(t)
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
	// the consumer exists (deliver new: only what comes after them)
	deadline := time.Now().Add(15 * time.Second)
	for {
		if _, e1 := b.JetStream().Consumer(ctx, bus.Stream, "anfsd-dispatch"); e1 == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no consumers; stderr:\n%s", stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	events := filepath.Join(h, ".local/state/anfs/events")
	filed, err := cloudevent.Append(events, cloudevent.New{Scope: "abcde23456", Type: "report.created", Subject: "r-20261023-5",
		Actor: "shell:t", SpacePath: "anfs-dev", Data: map[string]string{"to": "file", "package": "core/pcm", "title": "x"}})
	if err != nil {
		t.Fatal(err)
	}
	// the run.* on the bus
	// (a run of a rule with land: that ends with no commits and no verdict: the inbox's, outcomes)
	want := []string{"run.submitted", "run.working", "run.completed", "run.resolved"}
	var got []string
	deadline = time.Now().Add(20 * time.Second)
	for {
		got = got[:0]
		s, _ := b.JetStream().Stream(ctx, bus.Stream)
		c, _ := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{FilterSubjects: []string{"anfs.abcde23456.anfs.run.>"}})
		if c != nil {
			for {
				m, err := c.Next(jetstream.FetchMaxWait(200 * time.Millisecond))
				if err != nil {
					break
				}
				e, _ := cloudevent.Parse(m.Data())
				got = append(got, e.Short())
			}
		}
		if strings.Join(got, " ") == strings.Join(want, " ") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run events on the bus: %v\nstderr:\n%s", got, stderr.String())
		}
		time.Sleep(200 * time.Millisecond)
	}
	starts := f.Starts()
	if len(starts) != 1 || starts[0].Env["ANFS_RUN"] == "" || starts[0].Env["ANFS_AS"] != "" || !strings.Contains(starts[0].Argv[len(starts[0].Argv)-1], filed.ID) {
		t.Errorf("starts %+v", starts)
	}
	// the spool has every transition, each one valid
	n := 0
	fh, _ := os.Open(filepath.Join(events, "abcde23456", filed.Time[:7]+".jsonl"))
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		if _, err := cloudevent.Parse(sc.Bytes()); err != nil {
			t.Errorf("%v: %s", err, sc.Text())
		}
		n++
	}
	fh.Close()
	if n != 5 {
		t.Errorf("%d lines in the spool, want 5", n)
	}
	cmd.Process.Signal(syscall.SIGTERM)
	if err := cmd.Wait(); err != nil {
		t.Fatalf("exit: %v\n%s", err, stderr.String())
	}
	for _, w := range []string{"rules: 1 loaded, 1 disabled, 0 off (anfsd.dispatcher: none), 0 unavailable, 1 invalid, from 1 spaces", "rule anfs-dev/loop invalid", "consumer anfsd-dispatch: filters anfs.abcde23456.anfs.report.created anfs.machine.anfs.source.pulled", "completed"} {
		if !strings.Contains(stderr.String(), w) {
			t.Errorf("log lacks %q:\n%s", w, stderr.String())
		}
	}
}

// cpuOf is a process's CPU time as ps says it ([[dd-]hh:]mm:ss[.ff])
func cpuOf(t *testing.T, pid int) time.Duration {
	b, err := exec.Command("ps", "-o", "time=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		t.Fatal(err)
	}
	s := strings.TrimSpace(string(b))
	days := 0
	if d, rest, ok := strings.Cut(s, "-"); ok {
		days, _ = strconv.Atoi(d)
		s = rest
	}
	var total float64
	for _, p := range strings.Split(s, ":") {
		v, _ := strconv.ParseFloat(p, 64)
		total = total*60 + v
	}
	return time.Duration((total + float64(days)*86400) * float64(time.Second))
}

// redispatch (02d): a request left while anfsd was down is a run at its start (stale skipped);
// a rate-held run then waits on a timer with anfsd idle (under 0.2 s of CPU in 10 s); a request
// and SIGHUP is a run though the rate is spent; the requests are removed. 04: the space's
// anfsd.approvals differs from the policy in force (first sight: all person), so a policy approval is
// requested at start; an answer from a terminal and SIGUSR1 put it in force. A redispatch of the
// rate-held event releases it.
func TestRedispatchAndHeldIdle(t *testing.T) {
	if testing.Short() {
		t.Skip("10 s idle")
	}
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	resumed(t, srv, "pw")
	h := home(t, srv, "pw")
	f, e := env(t, h)
	dir := filepath.Join(h, "spaces", "anfs-dev")
	writeSpace(t, f, dir, `id: abcde23456
agm:
  coordinator: {harness: claude}
  routes:
    - {name: once-an-hour, on: {type: report.created}, wake: coordinator, job: none, prompt: "look at {{subject}}", rate: 1/h}
anfsd:
  approvals: {merge: auto}
`)
	events := filepath.Join(h, ".local/state/anfs/events")
	os.MkdirAll(filepath.Join(events, "abcde23456"), 0o755)
	old := func(subject string) string {
		l, _, err := cloudevent.Line(cloudevent.New{Scope: "abcde23456", Type: "report.created", Subject: subject, Actor: "shell:t"},
			time.Now().Add(-48*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(l))
	}
	// agm session create --event's request: a key in agm's bucket (anfs-1e99h Q7), answered in
	// anfsd's; agm removes its key once it read the answer, and anfsd then its answer
	var asked []string
	writeReq := func(line string) {
		b, _ := json.Marshal(map[string]any{"event": line, "rule": "", "by": "shell:person"})
		k := kv.SessionCreate + testHost + "." + supervise.NewID()
		putKV(t, srv, "pw", "agm", k, b)
		asked = append(asked, k)
	}
	writeReq(old("r-old-1"))
	bin := build(t)
	cmd := exec.Command(bin, "run")
	cmd.Env = e
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()
	runs := filepath.Join(h, ".local/state/anfs/tools/anfsd/runs")
	states := func() map[string]string {
		out := map[string]string{}
		recs, _ := (supervise.Store{Dir: runs}).All()
		for _, r := range recs {
			st := r.State
			if r.Held != "" {
				st += ":" + r.Held
			}
			out[r.Subject] = st
		}
		return out
	}
	waitFor := func(subject, state string) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for states()[subject] != state {
			if time.Now().After(deadline) {
				t.Fatalf("%s: %v, wanted %s\n%s", subject, states(), state, stderr.String())
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	waitFor("r-old-1", "completed")
	b, err := bus.Connect(bus.Options{URL: srv.URL(), User: "anfsd", Password: "pw"}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if _, err := b.JetStream().Consumer(context.Background(), bus.Stream, "anfsd-dispatch"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no consumer\n%s", stderr.String())
		}
	}
	// the rate (1/h) is spent by the redispatched run: a new report is held
	newLine, newEv, _ := cloudevent.Line(cloudevent.New{Scope: "abcde23456", Type: "report.created", Subject: "r-new", Actor: "shell:t"}, time.Now())
	cloudevent.AppendLine(events, "abcde23456", newEv.Month(), newLine)
	waitFor("r-new", "submitted:rate")
	time.Sleep(time.Second)
	c0 := cpuOf(t, cmd.Process.Pid)
	time.Sleep(10 * time.Second)
	c1 := cpuOf(t, cmd.Process.Pid)
	t.Logf("CPU over 10 s with a run held on a rate timer: %v", c1-c0)
	if c1-c0 > 200*time.Millisecond {
		t.Errorf("CPU %v over 10 s with a held run: a loop?", c1-c0)
	}
	// a request (no SIGHUP: the key's change is enough): a run though the rate is spent
	writeReq(old("r-old-2"))
	waitFor("r-old-2", "completed")
	if st := states()["r-new"]; st != "submitted:rate" {
		t.Errorf("r-new %s", st)
	}
	// each answered in anfsd's bucket; once agm removed its key, anfsd removes its answer
	for _, k := range asked {
		a := waitKV(t, b, kv.Own, k, 10*time.Second)
		if !strings.Contains(string(a), `"said":["anfs-dev/once-an-hour: submitted run `) {
			t.Errorf("%s: %s", k, a)
		}
		delKV(t, srv, "pw", "agm", k)
		waitNoKV(t, b, kv.Own, k, 10*time.Second)
	}
	// the delayed event redispatched: out of the rate's hold, a run
	writeReq(strings.TrimSpace(string(newLine)))
	waitFor("r-new", "completed")
	// the policy change asked at start; given at a terminal (message.answered, on the bus): in force
	store := land.Store{Dir: filepath.Join(h, ".local/state/anfs/tools/anfsd/approvals")}
	all, _ := store.All()
	if len(all) != 1 || all[0].Step != "policy" || all[0].State != land.Requested || all[0].Now != "merge=auto,install=person,push=person" {
		t.Fatalf("%+v\n%s", all, stderr.String())
	}
	if _, err := cloudevent.Append(filepath.Join(h, ".local/state/anfs/events"), cloudevent.New{Scope: "abcde23456", Type: "message.answered", Subject: all[0].ID,
		Actor: "shell:person", Data: map[string]string{"kind": "approval", "verb": "approve", "via": "cli", "terminal": "true"}}); err != nil {
		t.Fatal(err)
	}
	pol := filepath.Join(h, ".local/state/anfs/tools/anfsd/policy/abcde23456.json")
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if b, _ := os.ReadFile(pol); strings.Contains(string(b), `"approvals": "merge=auto,install=person,push=person"`) {
			break
		}
		if time.Now().After(deadline) {
			b, _ := os.ReadFile(pol)
			t.Fatalf("not in force: %s\n%s", b, stderr.String())
		}
	}
	cmd.Process.Signal(syscall.SIGTERM)
	cmd.Wait()
	if !strings.Contains(stderr.String(), "redispatch ") || !strings.Contains(stderr.String(), "submitted run ") ||
		!strings.Contains(stderr.String(), "released from hold") || !strings.Contains(stderr.String(), "policy given by shell:person") {
		t.Errorf("log:\n%s", stderr.String())
	}
}

// anfsd.dispatcher: none (02d): rules says off, match says off and why
func TestRoutesAndMatchOff(t *testing.T) {
	f := testfake.New(t)
	f.Setenv(t)
	oneShot(t, f)
	dir := installSpace(t, f, f.Home)
	writeSpace(t, f, dir, spaceWith("dispatcher: none"))
	var out, errb bytes.Buffer
	if c := run([]string{"routes", "--json"}, &out, &errb); c != 0 {
		t.Fatal(errb.String())
	}
	var rows []routeRow
	json.Unmarshal(out.Bytes(), &rows)
	if len(rows) != 3 || rows[0].Status != "off" || rows[0].Reason != "anfsd.dispatcher: none" || rows[2].Status != "invalid" ||
		rows[0].Overflow != "delay" || rows[0].Hold != 20 {
		t.Errorf("%+v", rows)
	}
	out.Reset()
	if c := run([]string{"match", "--type", "report.created", "--space", "anfs-dev", "--data", "to=file", "--data", "package=core/pcm"}, &out, &errb); c != 0 {
		t.Fatal(errb.String())
	}
	if !strings.Contains(out.String(), "anfs-dev/fix-core-report (off): off: anfsd.dispatcher: none: anfsd does not dispatch this space") {
		t.Errorf("%s", out.String())
	}
}

// waitKV is key's value in bucket once it is there
func waitKV(t *testing.T, b *bus.Bus, bucket, key string, within time.Duration) []byte {
	t.Helper()
	ctx := context.Background()
	for deadline := time.Now().Add(within); ; time.Sleep(50 * time.Millisecond) {
		if st, err := b.JetStream().KeyValue(ctx, bucket); err == nil {
			if e, err := st.Get(ctx, key); err == nil {
				return e.Value()
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %s in bucket %s", key, bucket)
		}
	}
}

// waitNoKV: until key is not in bucket
func waitNoKV(t *testing.T, b *bus.Bus, bucket, key string, within time.Duration) {
	t.Helper()
	ctx := context.Background()
	for deadline := time.Now().Add(within); ; time.Sleep(50 * time.Millisecond) {
		st, err := b.JetStream().KeyValue(ctx, bucket)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Get(ctx, key); err != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s still in bucket %s", key, bucket)
		}
	}
}

// anfsd's state on the bus (anfs-1e99h Q7 a), and agm session remove's request: while anfsd runs,
// anfsd.<host> says so; a working run's key, then a remove request in agm's bucket stops it
// (canceled, by its asker), answered; the summary and the run's key follow; at its stop
// anfsd.<host> goes and the state stays (read with anfsd down)
func TestStateAndSessionRemoveOnTheBus(t *testing.T) {
	srv := testnats.Start(t, testnats.Users{"anfsd": "pw"})
	resumed(t, srv, "pw")
	h := home(t, srv, "pw")
	f, e := env(t, h)
	writeSpace(t, f, filepath.Join(h, "spaces", "anfs-dev"), `id: abcde23456
agm:
  coordinator: {harness: claude}
  routes:
    - {name: look, on: {type: report.created}, wake: coordinator, job: none, prompt: "look at {{subject}}"}
`)
	events := filepath.Join(h, ".local/state/anfs/events")
	os.MkdirAll(filepath.Join(events, "abcde23456"), 0o755)
	f.Mode("sleep 60")
	bin := build(t)
	d := startDaemon(t, bin, e)
	d.waitLog("consumer anfsd-dispatch: ready", 20*time.Second)
	b, err := bus.Connect(bus.Options{URL: srv.URL(), User: "anfsd", Password: "pw"}, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	st := waitKV(t, b, kv.Own, "anfsd."+testHost, 10*time.Second)
	if !strings.Contains(string(st), fmt.Sprintf(`"pid":%d`, d.cmd.Process.Pid)) {
		t.Errorf("anfsd.testh %s", st)
	}
	if _, err := cloudevent.Append(events, cloudevent.New{Scope: "abcde23456", Type: "report.created", Subject: "r-1", Actor: "shell:t"}); err != nil {
		t.Fatal(err)
	}
	runs := supervise.Store{Dir: filepath.Join(h, ".local/state/anfs/tools/anfsd/runs")}
	var id string
	for deadline := time.Now().Add(20 * time.Second); id == ""; time.Sleep(50 * time.Millisecond) {
		recs, _ := runs.All()
		if len(recs) == 1 && recs[0].State == supervise.Working {
			id = recs[0].ID
		}
		if time.Now().After(deadline) {
			t.Fatalf("no working run\n%s", d.stderr.String())
		}
	}
	waitKVHas(t, b, kv.Own, "run."+testHost+"."+id, `"state":"working"`, 10*time.Second)
	k := kv.SessionRemove + testHost + "." + id
	putKV(t, srv, "pw", "agm", k, []byte(`{"by":"shell:person"}`))
	a := waitKV(t, b, kv.Own, k, 10*time.Second)
	if !strings.Contains(string(a), "stopping: SIGTERM") {
		t.Errorf("answer %s", a)
	}
	waitKVHas(t, b, kv.Own, "run."+testHost+"."+id, `"state":"canceled"`, 20*time.Second)
	if r, _ := runs.Load(id); r.State != supervise.Canceled || r.By != "shell:person" {
		t.Errorf("%+v", r)
	}
	waitKVHas(t, b, kv.Own, "summary."+testHost, `{"v":1,"total":0,"spaces":{}}`, 10*time.Second)
	// again: answered once only (the run's end says nothing more)
	d.stop()
	waitNoKV(t, b, kv.Own, "anfsd."+testHost, 5*time.Second)
	waitKVHas(t, b, kv.Own, "run."+testHost+"."+id, `"state":"canceled"`, time.Second)
	if n := strings.Count(d.stderr.String(), "session remove "+id); n != 1 {
		t.Errorf("acted on %d times\n%s", n, d.stderr.String())
	}
}

// waitKVHas: until key's value in bucket holds want
func waitKVHas(t *testing.T, b *bus.Bus, bucket, key, want string, within time.Duration) {
	t.Helper()
	ctx := context.Background()
	var last []byte
	for deadline := time.Now().Add(within); ; time.Sleep(50 * time.Millisecond) {
		if st, err := b.JetStream().KeyValue(ctx, bucket); err == nil {
			if e, err := st.Get(ctx, key); err == nil {
				last = e.Value()
				if strings.Contains(string(last), want) {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s in %s: %s, wanted %q", key, bucket, last, want)
		}
	}
}

// anfsd log: a run's output as text (its harness's rendering) or --raw; following, until the run
// has ended; no run, no output: 1. Its own files, anfsd down
func TestLogCommand(t *testing.T) {
	h := t.TempDir()
	t.Setenv("HOME", h)
	for _, k := range []string{"XDG_STATE_HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "ANFS_STATE_HOME", "ANFS_ANFSD_STATE_HOME", "ANFS_CONFIG_HOME", "ANFS_ANFSD_CONFIG_HOME", "ANFS_DATA_HOME"} {
		t.Setenv(k, "")
	}
	st := supervise.Store{Dir: filepath.Join(h, ".local/state/anfs/tools/anfsd/runs")}
	st.Save(&supervise.Record{ID: "r1", Route: "fix", Harness: "other", State: supervise.Working, Submitted: "2026-12-28T00:00:00.000Z"})
	st.Save(&supervise.Record{ID: "r2", Route: "fix", Harness: "other", State: supervise.Submitted, Submitted: "2026-12-28T00:00:00.000Z"})
	out := filepath.Join(st.RunDir("r1"), "out.log")
	os.WriteFile(out, []byte("plain one\n{\"part\":{\"type\":\"text\",\"text\":\"said\"}}\n"), 0o600)
	var o, e bytes.Buffer
	if rc := run([]string{"log", "r1"}, &o, &e); rc != 0 || o.String() != "plain one\nsaid\n" {
		t.Errorf("rc %d %q %q", rc, o.String(), e.String())
	}
	o.Reset()
	if rc := run([]string{"log", "r1", "--raw"}, &o, &e); rc != 0 || o.String() != "plain one\n{\"part\":{\"type\":\"text\",\"text\":\"said\"}}\n" {
		t.Errorf("raw rc %d %q", rc, o.String())
	}
	for _, c := range []struct {
		id   string
		want string
	}{{"r2", "has no output yet (submitted)"}, {"nope", "no run nope"}} {
		e.Reset()
		if rc := run([]string{"log", c.id}, &o, &e); rc != 1 || !strings.Contains(e.String(), c.want) {
			t.Errorf("%s: rc %d %q", c.id, rc, e.String())
		}
	}
	// following: what it writes, then its end
	o.Reset()
	done := make(chan int, 1)
	sb := &syncBuf{}
	go func() { done <- run([]string{"log", "r1", "-f", "--raw"}, sb, &e) }()
	time.Sleep(400 * time.Millisecond)
	fh, _ := os.OpenFile(out, os.O_APPEND|os.O_WRONLY, 0o600)
	fh.WriteString("later\n")
	fh.Close()
	time.Sleep(400 * time.Millisecond)
	st.Save(&supervise.Record{ID: "r1", Route: "fix", Harness: "other", State: supervise.Completed, Submitted: "2026-12-28T00:00:00.000Z"})
	select {
	case rc := <-done:
		if rc != 0 || !strings.HasSuffix(sb.String(), "later\n") {
			t.Errorf("follow rc %d %q", rc, sb.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("follow did not end: %q", sb.String())
	}
}
