// Package notify pops OS notifications for what waits on the person (agents/06c): anfsd's durable
// consumer anfsd-notify (anfs.*.anfs.approval.> and the other types a space's notify: lists),
// deliver new, explicit ack. A tenant like the report sink: anfsd cannot know whether the person
// is away and does not try; the OS's Focus / do-not-disturb is their switch, ANFSD_NOTIFY=off the
// host's.
//
// The first event of a space opens a window (10 s); what is still unanswered at its end is one
// notification for the space ("anfs-dev: merge core +3 (r-20261024-2)", or "anfs-dev: 2 approvals
// waiting"; the message "anfs inbox"), so 04's auto (approval.requested then approval.given at
// once) gives none. At most one a minute per space: what comes meanwhile is counted into the next.
// A message is acked once its notification was sent (or dropped), so a restart within the window
// delivers it again.
//
// How, never through a shell (a fixed argv, the text as its arguments): ANFSD_NOTIFY_CMD's argv
// with {{title}} and {{message}} replaced; else on macOS terminal-notifier when on PATH, osascript
// otherwise; on Linux notify-send with the session bus. None: logged once and "unavailable" in
// $ANFSD_STATE_HOME/notify.json, which anfs bus status reads: {"state": "ok"|"off"|"unavailable"|
// "failing", "via", "since", "error", "day", "sent"} (sent: how many on day, the host's date).
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/nats-io/nats.go/jetstream"
)

// Consumer is the durable consumer's name.
const Consumer = "anfsd-notify"

// Approvals is always consumed: approval.requested to notify, the answers to drop what was
// answered within the window.
const Approvals = "anfs.*.anfs.approval.>"

// Defaults of the timing.
const (
	Window  = 10 * time.Second
	Every   = time.Minute
	Timeout = 10 * time.Second
)

// osascript's script: the title and message are its arguments (argv), never part of the script
const osaScript = "display notification (item 2 of argv) with title (item 1 of argv)"

// Sink is the notify sink.
type Sink struct {
	Cmd       []string // ANFSD_NOTIFY_CMD; nil: the OS's notifier
	StateFile string   // $ANFSD_STATE_HOME/notify.json; "" writes none
	Logf      func(string, ...any)
	Window    time.Duration // 10 s
	Every     time.Duration // 1 min
	Timeout   time.Duration // a notifier's run (10 s)
	// Host is this host's name (config.Host): an event another host wrote (spec 1.3.0's host
	// extension), which a hub's stream holds once it sources that host's, is acked and not
	// notified: that host's anfsd notifies its own, and chorus-notify every host's report.* and
	// site.* (README, "Several hosts, one bus"), so the hub does not notify twice
	Host string

	// the host (tests): runtime.GOOS, exec.LookPath, os.Getenv, time.Now
	OS       string
	LookPath func(string) (string, error)
	Getenv   func(string) string
	Now      func() time.Time

	mu      sync.Mutex
	spaces  map[string]spaceInfo
	said    map[string]string // the last notify: error logged per space
	batches map[string]*batch
	last    map[string]time.Time // the last notification per space
	state   State
	reload  chan struct{}
}

type spaceInfo struct {
	path  string
	types map[string]bool
}

// one event waiting in a space's batch
type item struct {
	id       string
	approval string // approval.requested's subject: an answer to it drops the item
	inbox    bool   // it waits in anfs inbox (an approval, a run.resolved outcome inbox)
	what     string
	msgs     []jetstream.Msg
}

type batch struct {
	items []*item
	timer *time.Timer
}

// State is notify.json.
type State struct {
	State string `json:"state"`
	Via   string `json:"via,omitempty"`
	Since string `json:"since,omitempty"`
	Error string `json:"error,omitempty"`
	Day   string `json:"day,omitempty"`
	Sent  int    `json:"sent"`
}

func (s *Sink) init() {
	if s.spaces == nil {
		s.spaces, s.said, s.batches, s.last = map[string]spaceInfo{}, map[string]string{}, map[string]*batch{}, map[string]time.Time{}
	}
}

func (s *Sink) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Sink) getenv(k string) string {
	if s.Getenv != nil {
		return s.Getenv(k)
	}
	return os.Getenv(k)
}

func (s *Sink) lookPath(p string) (string, error) {
	if s.LookPath != nil {
		return s.LookPath(p)
	}
	return exec.LookPath(p)
}

func (s *Sink) logf(f string, a ...any) {
	if s.Logf != nil {
		s.Logf(f, a...)
	}
}

func dur(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// Spaces is told the spaces after each load (the dispatcher's): each one's notify:, and the
// consumer's filters when they changed. An invalid notify: is logged once (the default holds).
func (s *Sink) Spaces(spaces []*space.Space) {
	s.mu.Lock()
	s.init()
	m := map[string]spaceInfo{}
	for _, sp := range spaces {
		if sp.ID == "" || sp.Err != nil {
			continue
		}
		t := map[string]bool{}
		for _, x := range sp.Notify {
			t[x] = true
		}
		m[sp.ID] = spaceInfo{path: sp.Path, types: t}
		msg := ""
		if sp.NotifyErr != nil {
			msg = sp.NotifyErr.Error()
		}
		if msg != s.said[sp.ID] && msg != "" {
			s.logf("space %s: %s (approval.requested notified)", sp.Path, msg)
		}
		s.said[sp.ID] = msg
	}
	s.spaces = m
	ch := s.reload
	s.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// types of a scope: its space's notify:, the default for a scope anfsd does not know (host, a
// space not installed)
func (s *Sink) typesOf(scope string) (map[string]bool, string) {
	if sp, ok := s.spaces[scope]; ok {
		return sp.types, sp.path
	}
	t := map[string]bool{}
	for _, x := range space.DefaultNotify() {
		t[x] = true
	}
	return t, scope
}

// Filters are the consumer's subjects: the approvals, and each other type a space lists, in any
// scope (the space is checked here); sorted, none covering another.
func (s *Sink) Filters() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	set := map[string]bool{Approvals: true}
	for _, sp := range s.spaces {
		for t := range sp.types {
			if !strings.HasPrefix(t, "approval.") {
				set["anfs.*."+strings.TrimPrefix(cloudevent.FullType(t), "io.")] = true
			}
		}
	}
	out := make([]string, 0, len(set))
	for f := range set {
		out = append(out, f)
	}
	sort.Strings(out)
	return out
}

// Config is the consumer's configuration for the filters.
func Config(filters []string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:        Consumer,
		Description:    "anfsd's notify sink: an OS notification for what waits on the person (notify:)",
		FilterSubjects: filters,
		DeliverPolicy:  jetstream.DeliverNewPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		// held until its space's notification: the window, then up to a minute of rate
		AckWait:       5 * time.Minute,
		MaxAckPending: 1000,
	}
}

// Handle is one message: another host's is acked at once (Host); an answer drops its request
// from the batch; a type the space notifies joins its batch (the first opens the window);
// anything else is acked at once.
func (s *Sink) Handle(m jetstream.Msg) {
	ev, err := cloudevent.Parse(m.Data())
	if err != nil {
		m.Term()
		return
	}
	if ev.Foreign(s.Host) {
		m.Ack()
		return
	}
	short := ev.Short()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.init()
	types, _ := s.typesOf(ev.Scope)
	b := s.batches[ev.Scope]
	if strings.HasPrefix(short, "approval.") && short != "approval.requested" {
		if b != nil {
			for i, it := range b.items {
				if it.approval != "" && it.approval == ev.Subject {
					for _, x := range it.msgs {
						x.Ack()
					}
					b.items = append(b.items[:i], b.items[i+1:]...)
					break
				}
			}
		}
		m.Ack()
		return
	}
	if !types[short] || (short == "approval.requested" && ev.Data["to"] != "person") {
		m.Ack()
		return
	}
	if b == nil {
		b = &batch{}
		s.batches[ev.Scope] = b
	}
	for _, it := range b.items {
		if it.id == ev.ID { // delivered again (AckWait)
			it.msgs = append(it.msgs, m)
			return
		}
	}
	it := &item{id: ev.ID, what: what(ev), msgs: []jetstream.Msg{m}}
	if short == "approval.requested" {
		it.approval, it.inbox = ev.Subject, true
	}
	if short == "run.resolved" && ev.Data["outcome"] == "inbox" {
		it.inbox = true
	}
	b.items = append(b.items, it)
	if b.timer == nil {
		scope := ev.Scope
		b.timer = time.AfterFunc(dur(s.Window, Window), func() { s.flush(scope) })
	}
}

// flush is a window's end: what is left is one notification, unless the space had one within
// Every, and then it waits for that minute's end with whatever else comes.
func (s *Sink) flush(scope string) {
	s.mu.Lock()
	b := s.batches[scope]
	if b == nil {
		s.mu.Unlock()
		return
	}
	if len(b.items) == 0 {
		delete(s.batches, scope)
		s.mu.Unlock()
		return
	}
	now := s.now()
	if next := s.last[scope].Add(dur(s.Every, Every)); now.Before(next) {
		b.timer = time.AfterFunc(next.Sub(now), func() { s.flush(scope) })
		s.mu.Unlock()
		return
	}
	delete(s.batches, scope)
	s.last[scope] = now
	_, name := s.typesOf(scope)
	s.mu.Unlock()
	title, msg := text(name, b.items)
	s.send(scope, title, msg)
	for _, it := range b.items {
		for _, x := range it.msgs {
			x.Ack()
		}
	}
}

// what an event is, in a notification: an approval as anfs inbox ls's STEP and WHAT, else the
// short type and the subject
func what(ev cloudevent.Event) string {
	d := ev.Data
	if ev.Short() == "run.resolved" {
		// the report (or the run) and what came of it: "r-1 closed (not-a-bug)", "r-1
		// redispatched (verify failed)", "r-1 waits on you (needs-decision)"
		who := d["report"]
		if who == "" {
			who = "run " + ev.Subject
		}
		switch d["outcome"] {
		case "closed":
			return who + " closed (" + d["verdict"] + ")"
		case "redispatched":
			return who + " redispatched (verify failed)"
		case "inbox":
			why := d["verdict"]
			if strings.HasPrefix(d["detail"], "verify") {
				why = "verify failed"
			}
			return who + " waits on you (" + why + ")"
		}
		return strings.TrimSpace(who + " " + d["outcome"])
	}
	if ev.Short() != "approval.requested" {
		return strings.TrimSpace(ev.Short() + " " + ev.Subject)
	}
	w := ""
	switch d["step"] {
	case space.StepMerge:
		commits := pairs(d["commits"])
		var rs []string
		for _, r := range strings.Split(d["repos"], ",") {
			if r != "" {
				rs = append(rs, r+" +"+commits[r])
			}
		}
		w = strings.Join(rs, ", ")
		if d["report"] != "" {
			w += " (" + d["report"] + ")"
		}
	case space.StepInstall:
		w = strings.ReplaceAll(d["packages"], ",", ", ")
	case space.StepPush:
		var rs []string
		for _, kv := range strings.Split(d["remote"], ",") {
			if k, v, ok := strings.Cut(kv, "="); ok {
				rs = append(rs, k+": "+v)
			}
		}
		w = strings.Join(rs, ", ")
	case space.StepPolicy:
		w = "approvals: " + d["now"]
	}
	return strings.TrimSpace(d["step"] + " " + w)
}

// a=1,b=2 as a map
func pairs(s string) map[string]string {
	m := map[string]string{}
	for _, kv := range strings.Split(s, ",") {
		if k, v, ok := strings.Cut(kv, "="); ok {
			m[k] = v
		}
	}
	return m
}

func text(name string, items []*item) (title, msg string) {
	approvals, inbox := 0, 0
	for _, it := range items {
		if it.approval != "" {
			approvals++
		}
		if it.inbox {
			inbox++
		}
	}
	msg = "anfs events ls"
	if inbox > 0 {
		msg = "anfs inbox"
	}
	switch {
	case len(items) == 1:
		title = name + ": " + items[0].what
	case approvals == len(items):
		title = name + ": " + strconv.Itoa(len(items)) + " approvals waiting"
	default:
		title = name + ": " + strconv.Itoa(len(items)) + " waiting"
	}
	return title, msg
}

// Argv is the notifier's command for a title and message, and what it is called (via); an error
// when there is none (why: no notify-send).
func (s *Sink) Argv(scope, title, msg string) (argv []string, via string, err error) {
	if len(s.Cmd) > 0 {
		argv = make([]string, len(s.Cmd))
		for i, w := range s.Cmd {
			argv[i] = strings.NewReplacer("{{title}}", title, "{{message}}", msg).Replace(w)
		}
		p, err := s.lookPath(argv[0])
		if err != nil {
			return nil, "", fmt.Errorf("ANFSD_NOTIFY_CMD: %s not found", argv[0])
		}
		argv[0] = p
		return argv, filepath.Base(s.Cmd[0]), nil
	}
	goos := s.OS
	if goos == "" {
		goos = runtime.GOOS
	}
	switch goos {
	case "darwin":
		if p, err := s.lookPath("terminal-notifier"); err == nil {
			return []string{p, "-title", title, "-message", msg, "-group", "anfs-" + scope}, "terminal-notifier", nil
		}
		if p, err := s.lookPath("osascript"); err == nil {
			return []string{p, "-e", "on run argv", "-e", osaScript, "-e", "end run", title, msg}, "osascript", nil
		}
		return nil, "", errors.New("no terminal-notifier or osascript")
	case "linux":
		p, err := s.lookPath("notify-send")
		if err != nil {
			return nil, "", errors.New("no notify-send")
		}
		if s.getenv("DBUS_SESSION_BUS_ADDRESS") == "" {
			if rt := s.getenv("XDG_RUNTIME_DIR"); rt == "" || !exists(filepath.Join(rt, "bus")) {
				return nil, "", errors.New("no session bus (DBUS_SESSION_BUS_ADDRESS)")
			}
		}
		return []string{p, "-a", "anfs", title, msg}, "notify-send", nil
	}
	return nil, "", fmt.Errorf("no notifier on %s (ANFSD_NOTIFY_CMD)", goos)
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

// send runs the notifier; its state is written, and logged when it changes.
func (s *Sink) send(scope, title, msg string) {
	argv, via, err := s.Argv(scope, title, msg)
	if err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), dur(s.Timeout, Timeout))
		c := exec.CommandContext(ctx, argv[0], argv[1:]...)
		var errb bytes.Buffer
		c.Stderr = &errb
		if rerr := c.Run(); rerr != nil {
			m := strings.TrimSpace(errb.String())
			if i := strings.LastIndexByte(m, '\n'); i >= 0 {
				m = m[i+1:]
			}
			if m == "" {
				m = rerr.Error()
			}
			err = fmt.Errorf("%s: %s", via, m)
		}
		cancel()
		if err != nil {
			s.setState(State{State: "failing", Via: via, Error: err.Error()}, false)
			return
		}
		s.setState(State{State: "ok", Via: via}, true)
		return
	}
	s.setState(State{State: "unavailable", Error: err.Error()}, false)
}

// Probe is the state at start: the notifier there would be (nothing is sent).
func (s *Sink) Probe() {
	if _, via, err := s.Argv("host", "", ""); err != nil {
		s.setState(State{State: "unavailable", Error: err.Error()}, false)
	} else {
		s.setState(State{State: "ok", Via: via}, false)
	}
}

// Off records ANFSD_NOTIFY=off: no consumer, nothing sent.
func (s *Sink) Off() { s.setState(State{State: "off"}, false) }

func (s *Sink) setState(st State, sent bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	day := now.Local().Format("2006-01-02")
	prev := s.state
	st.Day, st.Sent = day, 0
	if prev.Day == day {
		st.Sent = prev.Sent
	}
	if sent {
		st.Sent++
	}
	st.Since = prev.Since
	if st.State != prev.State || st.Via != prev.Via || st.Error != prev.Error {
		st.Since = now.UTC().Format(time.RFC3339)
		switch st.State {
		case "ok":
			s.logf("notify: %s", st.Via)
		case "off":
			s.logf("notify: off (ANFSD_NOTIFY=off)")
		default:
			s.logf("notify: %s (%s)", st.State, st.Error)
		}
	}
	s.state = st
	if s.StateFile == "" {
		return
	}
	b, _ := json.Marshal(st)
	if err := os.MkdirAll(filepath.Dir(s.StateFile), 0o700); err != nil {
		return
	}
	tmp := s.StateFile + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err == nil {
		os.Rename(tmp, s.StateFile)
	}
}

// Consuming is what Run needs of the bus.
type Consuming interface {
	Consume(ctx context.Context, cfg jetstream.ConsumerConfig, h func(jetstream.Msg)) error
	UpdateConsumer(ctx context.Context, cfg jetstream.ConsumerConfig) error
}

// Run probes the notifier and consumes until ctx is done; the filters follow Spaces.
func (s *Sink) Run(ctx context.Context, b Consuming) error {
	s.mu.Lock()
	s.init()
	s.reload = make(chan struct{}, 1)
	ch := s.reload
	s.mu.Unlock()
	s.Probe()
	filters := s.Filters()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-ch:
			}
			nf := s.Filters()
			if strings.Join(nf, " ") == strings.Join(filters, " ") {
				continue
			}
			if err := b.UpdateConsumer(ctx, Config(nf)); err != nil {
				s.logf("consumer %s: filters not updated: %v", Consumer, err)
				continue
			}
			filters = nf
			s.logf("consumer %s: filters %s", Consumer, strings.Join(nf, " "))
		}
	}()
	err := b.Consume(ctx, Config(filters), s.Handle)
	s.mu.Lock()
	for _, bt := range s.batches {
		if bt.timer != nil {
			bt.timer.Stop()
		}
	}
	s.mu.Unlock()
	return err
}
