// anfsd is the anfs daemon: the shipper (the event log, $XDG_STATE_HOME/anfs/events, written by
// the tools, to NATS JetStream's stream ANFS, each line as it is, exactly once per event id), the
// dispatcher (the routes of the installed spaces, from wsm's and agm's projections on the bus, on the durable consumer
// anfsd-dispatch), the supervisor (each run a child in its own session, recorded in
// $XDG_STATE_HOME/anfs/tools/anfsd/runs), the lander (04: a run's land: steps as approvals, answered in
// agm message, performed here; $XDG_STATE_HOME/anfs/tools/anfsd/approvals and policy), the recorder (anfsd-recorder: what a layer
// published to NATS directly goes into <scope>/<YYYY-MM>.bus.jsonl beside the spool), and the
// notify sink (anfsd-notify: anfs notification send for the events a space's anfsd.routes turn on, notify: person;
// on the hub or a host alone, every host's), the post-merge suite (a space's anfsd.post_merge run on a source's main each time it
// moves, in the background), the toolkit API's server (anfs rpc's wire, one process for every
// connection: internal/rpc, anfs-rgori), and the packages' scheduled commands (meta.schedule: cxm
// gather --due on anfsd's clock; internal/schedule). It is not a broker: NATS is (anfs/nats).
//
//	anfsd run          all of it until SIGTERM (the launchd agent / systemd unit anfs/anfsd writes);
//	                   SIGHUP (anfs bus reload) reads the rules and the API's method table again;
//	                   SIGUSR1 has the lander check what waits; answers and asks come on the
//	                   bus (message.answered, message.sent: internal/land's inbox)
//	anfsd rpc          the toolkit API: check (does it serve it), serve (one server alone)
//	anfsd ship --once  ship what is pending and exit (tests, by hand)
//	anfsd routes       the routes and their status (agm dispatch route list reads --json)
//	anfsd match        what the routes would do with an event, starting nothing (agm dispatch -n)
//	anfsd validate     events checked against the profile (anfs validate events runs it)
//	anfsd migrate      an older anfsd's files moved to the bus (the pause flag)
//	anfsd version      the version (a release's tag, or "dev")
//	anfsd help
//
// Its only listeners are the webhook receiver and the toolkit API, which keeps no logic of its own
// (the method table and every refusal are the CLI's); anfs bus status and agm read anfsd's files
// and NATS's monitoring port.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anfs-io/runtime/go/internal/bus"
	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/config"
	"github.com/anfs-io/runtime/go/internal/dispatch"
	"github.com/anfs-io/runtime/go/internal/hooks"
	"github.com/anfs-io/runtime/go/internal/kv"
	"github.com/anfs-io/runtime/go/internal/land"
	"github.com/anfs-io/runtime/go/internal/notify"
	"github.com/anfs-io/runtime/go/internal/podman"
	"github.com/anfs-io/runtime/go/internal/postmerge"
	"github.com/anfs-io/runtime/go/internal/recorder"
	"github.com/anfs-io/runtime/go/internal/rpc"
	"github.com/anfs-io/runtime/go/internal/schedule"
	"github.com/anfs-io/runtime/go/internal/shipper"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/spool"
	"github.com/anfs-io/runtime/go/internal/supervise"
	"github.com/nats-io/nats.go/jetstream"
)

// version is stamped by the release build (-ldflags "-X main.version=v0.1.0")
var version = "dev"

const usage = `anfsd: the anfs daemon (the event log to NATS JetStream and what is published there
directly back into it; dispatch rules; their runs; podman's container and pod events)

Usage:
  anfsd run          ship, record, dispatch, supervise runs, land, notify and follow
                     podman events until SIGTERM (run by launchd or systemd: anfs bus start);
                     SIGHUP reads the rules (and the API's methods) again; agm message's
                     answers and asks arrive on the bus (message.answered, message.sent)
  anfsd ship --once  ship what is pending, then exit
  anfsd routes [--json] [--notify] [space.yml...]
                     every route of the installed spaces (agm.routes, from agm's projection on
                     the bus; the spaces from wsm's), or of the files named: ROUTE
                     STATUS SPACE ON HARNESS TOOLS (ok, invalid, disabled, unenforced,
                     partial, off, missing: no projection); the reason in --json (agm route
                     list). Each wakes the space's coordinator (agm.coordinator): its run is
                     its headless work. --notify: anfsd's own, anfsd.routes, who is told of
                     which event: ROUTE STATUS SPACE ON (anfs bus route list)
  anfsd match [--json] (--event FILE|- | --type T [--subject S] [--data K=V]...
              [--space SPACE]) [space.yml...]
                     what each rule would do with the event (agm route check): no match (and why),
                     submit (the job, the harness's command line) or reject (why).
                     Starts nothing and writes nothing; disabled rules are shown too
  anfsd validate FILE...|-
                     every line checked against the events profile
                     (anfs-io/events): FILE:LINE RULE message per problem; a
                     spool file (<scope>/<YYYY-MM>[.bus].jsonl) also for its
                     lines' scope and month; noncanonical is said, not failed.
                     Exit 1 when a line is invalid
  anfsd migrate      what an older anfsd kept in files moved to the bus: the pause flag
                     (~/.local/state/anfs/tools/anfsd/paused) into anfsd's bucket as dispatch.pause,
                     read back, and what the bus says of the pause; the flag stays for the
                     person to remove. Exit 1 when the bus then says not paused
  anfsd hooks serve  the webhook receiver alone, in the foreground, until SIGTERM: what
                     anfsd run starts when ANFS_ANFSD_HOOKS_PORT is set, for a trial beside
                     a running anfsd (its events go to the same spool, shipped by it)
  anfsd hooks url glitchtip|grafana [--host HOST]
                     the address a service posts its alerts to (ANFS_ANFSD_HOOKS_PORT), its
                     token in it: for the service's own settings, never a log. HOST is
                     host.containers.internal (a container's way to this machine)
  anfsd rpc check    "anfsd rpc: on" when this anfsd serves the toolkit API (ANFS_ANFSD_RPC)
  anfsd rpc serve [--port N | --socket PATH [--grant G] | --stdio [--grant G]]
                     the toolkit API alone, in the foreground: what anfsd run serves
                     (macOS 127.0.0.1:47100 with the token line; Linux rpc.sock and
                     rpc-write.sock, systemd's when it passes them), for a trial beside a
                     running anfsd; --stdio answers stdin as anfs rpc does
  anfsd render HARNESS
                     a run's out.log on stdin as text
  anfsd log RUN [--follow] [--raw]
                     a run's output stream (its harness's, out.log) as text, --raw as it is;
                     --follow: then what it writes, until it ends (agm session logs). Reads
                     anfsd's own files: works with anfsd down. Exit 1 when there is no such run
  anfsd version      print the version
  anfsd help         this

Reads ~/.config/anfs/tools/anfsd/anfsd.env and anfsd.local.env (the environment wins), NATS's
port and the anfsd user's password from ~/.local/state/anfs/tools/nats; keeps its cursors in
~/.local/state/anfs/tools/anfsd/cursors.json, its runs in ~/.local/state/anfs/tools/anfsd/runs/ and
podman's state in ~/.local/state/anfs/tools/anfsd/podman.json, the notifier's in notify.json, the
approvals in ~/.local/state/anfs/tools/anfsd/approvals/, the policies in force in ~/.local/state/anfs/tools/anfsd/policy/ and
the post-merge suite's runs (anfsd.post_merge) in ~/.local/state/anfs/tools/anfsd/post-merge/<source>/.
Logs to stderr.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	logf := func(format string, a ...any) {
		fmt.Fprintf(stderr, "%s anfsd: %s\n", time.Now().UTC().Format("2006-01-02T15:04:05Z"), fmt.Sprintf(format, a...))
	}
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 64
	}
	switch args[0] {
	case "version", "--version":
		fmt.Fprintln(stdout, version)
		return 0
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	case "run":
		if len(args) != 1 {
			fmt.Fprint(stderr, usage)
			return 64
		}
		return daemon(logf)
	case "ship":
		if len(args) != 2 || args[1] != "--once" {
			fmt.Fprint(stderr, usage)
			return 64
		}
		return shipOnce(stdout, logf)
	case "routes":
		return routesCmd(args[1:], stdout, stderr)
	case "match":
		return matchCmd(args[1:], os.Stdin, stdout, stderr)
	case "validate":
		return validateCmd(args[1:], os.Stdin, stdout, stderr)
	case "migrate":
		return migrateCmd(args[1:], stdout, stderr)
	case "hooks":
		return hooksCmd(args[1:], stdout, stderr)
	case "rpc":
		return rpcCmd(args[1:], os.Stdin, stdout, stderr)
	case "render":
		if len(args) != 2 {
			fmt.Fprint(stderr, usage)
			return 64
		}
		return renderCmd(args[1], os.Stdin, stdout)
	case "log":
		return logCmd(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "anfsd: unknown command %q\n%s", args[0], usage)
		return 64
	}
}

func setup(logf func(string, ...any)) (*config.Config, *spool.Spool, *bus.Bus, *shipper.Shipper, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, nil, nil, nil, err
	}
	cloudevent.LocalHost = cfg.Host
	sp, err := spool.Open(cfg.Paths.Events, cfg.Paths.State, logf)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	o := bus.Options{URL: cfg.Nats.URL, User: cfg.Nats.User, Password: cfg.Nats.Password}
	if len(cfg.Nats.Link.Hubs) > 0 && cfg.Host != "" {
		// what this host asks of a join's hub comes back to inboxes named after it
		o.InboxPrefix = "_INBOX." + cfg.Host
	}
	b, err := bus.Connect(o, logf)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	sh := &shipper.Shipper{
		Spool: sp,
		Bus:   b,
		Stream: bus.StreamSettings{
			MaxAge:          cfg.Settings.StreamMaxAge,
			MaxBytes:        cfg.Settings.StreamMaxBytes,
			StagingMaxBytes: cfg.Settings.StagingMaxBytes,
			DupWindow:       cfg.Settings.DupWindow,
			Sources:         cfg.Nats.Link.Sources,
			SourceSpaces:    cfg.Nats.Link.SourceSpaces,
		},
		Rate:   cfg.Settings.ShipRate,
		Burst:  cfg.Settings.ShipBurst,
		Window: bus.MaxPending,
		Logf:   logf,
	}
	return cfg, sp, b, sh, nil
}

func daemon(logf func(string, ...any)) int {
	// the sockets systemd passed for the toolkit API, taken before anything starts a process
	// (they are not close-on-exec until then)
	_, _ = rpc.Systemd()
	cfg, _, b, sh, err := setup(logf)
	if err != nil {
		logf("%v", err)
		return 1
	}
	defer b.Close()
	pid := filepath.Join(cfg.Paths.State, "anfsd.pid")
	if err := os.MkdirAll(cfg.Paths.State, 0o700); err == nil {
		_ = os.WriteFile(pid, []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600)
	}
	defer os.Remove(pid)
	logf("%s started (pid %d): %s to stream %s", version, os.Getpid(), cfg.Paths.Events, bus.Stream)
	switch l := cfg.Nats.Link; l.Role {
	case "hub":
		logf("host %s, the hub: stream %s sources %d devices' (%s)", cfg.Host, bus.Stream, len(l.Sources), strings.Join(l.Sources, ", "))
	case "leaf":
		logf("host %s, a leaf of %s", cfg.Host, l.HubDomain)
	default:
		logf("host %s, alone", cfg.Host)
	}
	l := cfg.Nats.Link
	for _, h := range l.Hubs {
		logf("host %s, joined to %s: recording the spaces %s of its stream %s", cfg.Host, h.Domain, strings.Join(h.Spaces, ", "), bus.Stream)
	}
	for _, h := range l.Sources {
		if sp, ok := l.SourceSpaces[h]; ok && len(sp) > 0 {
			logf("host %s, the hub of %s's join: sourcing the spaces %s", cfg.Host, h, strings.Join(sp, ", "))
		} else {
			logf("host %s, the hub: %s has no spaces in ANFS_NATS_SOURCE_SPACES: not sourced", cfg.Host, h)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	// the bus's current state (anfs-1e99h): every owner's KV bucket watched; the pause is the
	// newest dispatch.pause of them, failing closed (internal/kv). The state anfsd publishes for the
	// tools (internal/land's State) is its own to write, never read back.
	view := &kv.View{Bus: b, Logf: logf, Skip: land.StateKey}
	// The inbox's summary (agents/06b) and the rest of anfsd's state on the bus (anfs-1e99h Q7):
	// published a moment after any approval or run record is saved
	summary := &land.Summary{KV: ownBucket{view}, Host: cfg.Host, Approvals: land.Store{Dir: cfg.Paths.Approvals},
		Runs: supervise.Store{Dir: cfg.Paths.Runs}, Logf: logf}
	sup := &supervise.Supervisor{
		Store:   supervise.Store{Dir: cfg.Paths.Runs, OnSave: summary.Poke},
		Events:  cfg.Paths.Events,
		MaxRuns: cfg.Settings.MaxRuns,
		Agm:     cfg.Settings.Agm,
		Logf:    logf,

		RunEventsMax: cfg.Settings.RunEventsMax,
		ClaudeBare:   cfg.Settings.ClaudeBare,
		SpendFile:    filepath.Join(cfg.Paths.State, "dispatch.json"),
		DailyUSD:     cfg.Settings.DailyUSD,
		BreakAfter:   cfg.Settings.BreakAfter,
	}
	if cfg.Settings.RunUnits == supervise.UnitsSystemd {
		sup.Units = supervise.UnitsSystemd
	}
	sup.Pause = view
	// packages' scheduled commands (meta.schedule; anfs-qn379): cxm gather --due, on anfsd's clock
	sched := &schedule.Runner{Dir: filepath.Join(cfg.Paths.State, "schedule"), Events: cfg.Paths.Events, Logf: logf}
	said := "-"
	var saidMu sync.Mutex
	// the packages' handlers (meta.schedule) are declared on the bus too: handler.<org>.<name>
	sched.Declared = func() ([]schedule.Declaration, []error, bool) {
		if ok, _ := view.Ready(); !ok {
			return nil, nil, false
		}
		var ds []schedule.Declaration
		var errs []error
		for _, e := range view.Prefix(schedule.KeyPrefix) {
			d, err := schedule.ParseEntry(e.Key, e.Value)
			if err != nil {
				errs = append(errs, fmt.Errorf("bucket %s: %w", e.Bucket, err))
				continue
			}
			ds = append(ds, d)
		}
		return ds, errs, true
	}
	// the projections anfsd's load reads (agm's routes: space.RoutesPrefix): a change, or the view
	// becoming ready, reads the rules again
	var d *dispatch.Dispatcher
	projSaid := ""
	reqs := &requests{view: view, host: cfg.Host, sup: sup, logf: logf, removed: map[string]bool{}, poke: make(chan struct{}, 1)}
	view.OnChange = func() {
		sup.Wake()
		sched.Reload()
		reqs.changed()
		if d != nil {
			d.AskRedispatch()
		}
		if dg := projectionDigest(view); d != nil {
			saidMu.Lock()
			changed := dg != projSaid
			projSaid = dg
			saidMu.Unlock()
			if changed {
				d.AskReload()
			}
		}
		// a bucket being read is said once it is (one that cannot be is kv's own line)
		if ok, _ := view.Ready(); !ok && b.Connected() {
			return
		}
		p := view.Paused()
		saidMu.Lock()
		defer saidMu.Unlock()
		if p == said {
			return
		}
		said = p
		sup.WriteState()
		if p == "" {
			logf("dispatch: not paused (the bus's %s)", kv.PauseKey)
		} else {
			logf("dispatch: paused: %s", p)
		}
	}
	logf("dispatch: daily ceiling %s, breaker %s, runs as %s; paused until the bus's %s says otherwise", map[bool]string{true: fmt.Sprintf("%.2f USD", cfg.Settings.DailyUSD), false: "off"}[cfg.Settings.DailyUSD > 0],
		map[bool]string{true: fmt.Sprintf("after %d failures in a row", cfg.Settings.BreakAfter), false: "off"}[cfg.Settings.BreakAfter > 0], cfg.Settings.RunUnits, kv.PauseKey)
	lander := &land.Lander{Store: land.Store{Dir: cfg.Paths.Approvals, OnSave: summary.Poke}, PolicyDir: cfg.Paths.Policy, Events: cfg.Paths.Events,
		Runs: sup, RunStore: sup.Store, Sources: cfg.Paths.Sources, Logf: logf, Summary: summary, Host: cfg.Host}
	sup.Lander = lander
	reqs.lander = lander
	// notifications (anfs-hgiui): the sink follows each load's notify: rules, as the lander its
	// anfsd.approvals, and delivers through anfs notification send
	ns := &notify.Sink{StateFile: filepath.Join(cfg.Paths.State, "notify.json"), Logf: logf, Host: cfg.Host}
	// the toolkit API (anfs-rgori; ANFS_ANFSD_RPC): one server for every connection, the method
	// table the CLI's (internal/rpc); made here, served below, so a source pulled reads its
	// table again (a tool's library moved: no stamp of the table's shows it)
	var rpcSrv *rpc.Server
	if cfg.Settings.RPC {
		if rpcSrv, err = rpcServer(cfg.Paths, cfg.Settings, logf); err != nil {
			logf("rpc: %v (off until anfsd restarts)", err)
			rpcSrv = nil
		}
	} else {
		logf("rpc: off (ANFS_ANFSD_RPC=off)")
	}
	// the full suite on a source's main after main moves (anfsd.post_merge, on source.pulled)
	pm := &postmerge.Runner{Dir: filepath.Join(cfg.Paths.State, "post-merge"), Sources: cfg.Paths.Sources, Events: cfg.Paths.Events, Logf: logf}
	if !cfg.Settings.Schedule {
		sched.Off = "ANFS_ANFSD_SCHEDULE=off"
	}
	d = &dispatch.Dispatcher{Sup: sup, Logf: logf,
		Load: func(ctx context.Context) ([]*space.Space, error) {
			// the projections are the bus's: read only once every bucket is (fail closed: the last
			// rules stay, and dispatch holds while the bus's state cannot be read)
			if ok, why := view.Ready(); !ok {
				return nil, fmt.Errorf("the bus's state is not read yet (%s)", why)
			}
			return space.Discover(validationEnv(), kv.Lookup(view), cfg.Host)
		}, Requests: reqs.creates, Answer: reqs.answerCreate, Host: cfg.Host,
		Loaded: func(s []*space.Space) { lander.Spaces(s); ns.Spaces(s); pm.Spaces(s) },
		SourcePulled: func(ev cloudevent.Event) {
			pm.Updated(ev.Subject, ev.Data["to"], ev.ID)
			if rpcSrv != nil {
				rpcSrv.Reload(ctx)
			}
		}}
	// a verify: that failed for the first time is redispatched through the dispatcher (outcomes)
	sup.Redispatch = func(line []byte, rule, by, note string) (string, error) {
		return d.RedispatchNow(dispatch.Request{Event: string(line), Route: rule, By: by, Again: true, Note: note})
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); view.Run(ctx) }()
	if err := sup.Start(ctx); err != nil {
		logf("runs: %v", err)
		stop()
		wg.Wait()
		return 1
	}
	// the rules are the bus's projections: read once the bus's state is (10 s at most: else the
	// first reload after it is, as for any change), so the consumer's first filters are theirs
	wctx, wcancel := context.WithTimeout(ctx, 10*time.Second)
	if !view.WaitReady(wctx) {
		logf("rules: the bus's state is not read after 10 s: read once it is")
	}
	wcancel()
	d.Reload(ctx)
	d.Redispatch()
	pm.Start(ctx)
	sched.Start(ctx)
	lander.Start(ctx)
	summary.Start(ctx)
	unstatus := publishStatus(ctx, view, cfg.Host, logf)
	wg.Add(4)
	go func() { defer wg.Done(); reqs.run(ctx) }()
	go func() { defer wg.Done(); d.Run(ctx, b) }()
	// the inbox (anfs-1e99h): agm message's answers and asks, from the bus
	go func() {
		defer wg.Done()
		// acked before it is acted on: performing a step can outlast any ack wait, and an answer
		// is acted on once (a second is refused: not waiting); one lost to a crash in between
		// still waits, to be answered again
		b.Consume(ctx, land.InboxConfig(), func(m jetstream.Msg) {
			m.Ack()
			if err := lander.HandleLine(m.Data()); err != nil {
				logf("inbox: %s: not an event: %v", m.Subject(), err)
			}
		})
	}()
	rec := &recorder.Recorder{Events: cfg.Paths.Events, Logf: logf}
	go func() { defer wg.Done(); rec.Run(ctx, b) }()
	// the hubs this host joined (a hub may be a leaf of another): their shared spaces only
	for _, h := range cfg.Nats.Link.Hubs {
		if cfg.Host == "" {
			break
		}
		wg.Add(1)
		go func(h config.Hub) { defer wg.Done(); rec.RunJoin(ctx, b, h.Domain, cfg.Host, h.Spaces) }(h)
	}
	// this machine's services' webhooks (ANFS_ANFSD_HOOKS_PORT; off by default): internal/hooks
	if port := cfg.Settings.HooksPort; port > 0 {
		hr := &hooks.Receiver{Events: cfg.Paths.Events, State: filepath.Join(cfg.Paths.State, "hooks"), Logf: logf}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := hr.Serve(port, ctx.Done()); err != nil {
				logf("hooks: %v (off until anfsd restarts)", err)
			}
		}()
	}
	if rpcSrv != nil {
		wg.Add(1)
		go func() { defer wg.Done(); serveRPC(ctx, rpcSrv, rpcPlaces(cfg.Paths, cfg.Settings), logf) }()
	}
	pw := &podman.Watcher{Events: cfg.Paths.Events, StateFile: filepath.Join(cfg.Paths.State, "podman.json"), Logf: logf}
	if cfg.Settings.Podman {
		wg.Add(1)
		go func() { defer wg.Done(); pw.Run(ctx) }()
	} else {
		logf("podman: off (ANFS_ANFSD_PODMAN=off)")
		pw.Off()
	}
	// one host delivers each event (anfs-9i7j): the hub (or a host alone) every host's, a leaf none
	for _, w := range cfg.Settings.Warnings {
		logf("%s", w)
	}
	switch l := cfg.Nats.Link; {
	case !cfg.Settings.Notify:
		ns.Off("ANFS_ANFSD_NOTIFY=off (anfsd.local.env; ANFS_NOTIFY=off in anfs.local.env is the switch now)")
	case l.Role == "leaf":
		logf("notify: a leaf: the hub %s tells the person of this host's events", l.HubDomain)
		ns.Off("a leaf: the hub " + l.HubDomain + " notifies")
	default:
		wg.Add(1)
		go func() { defer wg.Done(); ns.Run(ctx, b) }()
	}

	// SIGHUP (anfs bus reload): the rules again; SIGUSR1: the lander checks what waits
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP, syscall.SIGUSR1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case sig := <-hup:
				if sig == syscall.SIGUSR1 {
					lander.Wake()
					continue
				}
				logf("reload: reading the rules again")
				d.AskReload()
				if rpcSrv != nil {
					rpcSrv.Reload(ctx)
				}
				sched.Reload()
			}
		}
	}()

	w, err := spool.Watch(ctx, cfg.Paths.Events, spool.Reconcile, logf)
	if err != nil {
		logf("watching %s: %v", cfg.Paths.Events, err)
		stop()
		wg.Wait()
		sup.Wait()
		return 1
	}
	err = sh.Run(ctx, w.C)
	stop()
	unstatus()
	wg.Wait()
	sup.Wait()
	pm.Wait()
	sched.Wait()
	logf("stopped (%d shipped since start)", sh.Shipped())
	if err != nil {
		logf("writing the cursors: %v", err)
		return 1
	}
	return 0
}

// The rules' host: HOME, the environment, PATH lookups
func validationEnv() space.Env {
	return space.Env{Home: os.Getenv("HOME"), Getenv: os.Getenv, LookPath: exec.LookPath}
}

// projectionDigest: the projections' keys and revisions, and whether the view is ready: what
// changes when a reload has something new to read
func projectionDigest(v *kv.View) string {
	ok, _ := v.Ready()
	var b strings.Builder
	fmt.Fprintf(&b, "%t", ok)
	for _, p := range []string{space.SpacesPrefix, space.SpacePrefix, space.RoutesPrefix} {
		for _, e := range v.Prefix(p) {
			fmt.Fprintf(&b, " %s/%s@%d", e.Bucket, e.Key, e.Revision)
		}
	}
	return b.String()
}

func shipOnce(stdout io.Writer, logf func(string, ...any)) int {
	_, sp, b, sh, err := setup(logf)
	if err != nil {
		logf("%v", err)
		return 1
	}
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := b.WaitConnected(ctx); err != nil {
		logf("NATS is not reachable: %v", err)
		return 1
	}
	n, err := sh.Drain(context.Background())
	if serr := sp.Save(); serr != nil && err == nil {
		err = serr
	}
	fmt.Fprintf(stdout, "%d shipped\n", n)
	if err != nil {
		logf("%v", err)
		return 1
	}
	return 0
}

// hooksCmd is `anfsd hooks url <source> [--host H]`: the receiver's address for a service
func hooksCmd(args []string, stdout, stderr io.Writer) int {
	host := hooks.ContainerHost
	if len(args) == 4 && args[2] == "--host" && args[3] != "" {
		host, args = args[3], args[:2]
	}
	serve := len(args) == 1 && args[0] == "serve"
	if !serve && (len(args) != 2 || args[0] != "url") {
		fmt.Fprint(stderr, usage)
		return 64
	}
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: %v\n", err)
		return 1
	}
	if cfg.Settings.HooksPort == 0 {
		fmt.Fprintln(stderr, "anfsd: hooks: off (set ANFS_ANFSD_HOOKS_PORT in ~/.config/anfs/tools/anfsd/anfsd.local.env, then anfs bus restart)")
		return 1
	}
	if serve {
		logf := func(format string, a ...any) {
			fmt.Fprintf(stderr, "%s anfsd: %s\n", time.Now().UTC().Format("2006-01-02T15:04:05Z"), fmt.Sprintf(format, a...))
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
		defer stop()
		hr := &hooks.Receiver{Events: cfg.Paths.Events, State: filepath.Join(cfg.Paths.State, "hooks"), Logf: logf}
		if err := hr.Serve(cfg.Settings.HooksPort, ctx.Done()); err != nil {
			logf("hooks: %v", err)
			return 1
		}
		return 0
	}
	u, err := hooks.URL(filepath.Join(cfg.Paths.State, "hooks"), args[1], host, cfg.Settings.HooksPort)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd: hooks: %v\n", err)
		return 64
	}
	fmt.Fprintln(stdout, u)
	return 0
}
