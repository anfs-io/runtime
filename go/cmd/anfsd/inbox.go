package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/config"
	"github.com/anfs-io/runtime/go/internal/land"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
)

// anfsd inbox: the inbox path's plumbing (core/anfsd's anfs inbox runs it; agents/04, F6).
//
//	anfsd inbox answer <id> approve|refuse|dismiss [--actor A] [--as SPACEID/ROLE] [--via cli|ui]
//	                   [--reason T] [--through install|push] [-y] [--json]
//	anfsd inbox request merge|install|push --job J [--repo R]... [--actor A] [--json]
//
// answer is the one way an answer arrives: it refuses inside a run (ANFS_RUN set, or a process of
// a working run's group or session, or below a run's process), checks the item waits, asks at the
// terminal for what only a person there may give (policy, a push under push: person, --through
// push: the id typed back; -y and the toolkit API get 77), writes answer.json exclusively (an
// unhandled run's dismiss.json), then wakes anfsd (SIGUSR1), which emits the answer with this
// actor and acts on it. With anfsd down the answer waits for its start.

// exit codes
const (
	exitRefused  = 1
	exitUsage    = 64
	exitTerminal = 77 // needs a terminal (cli.sh's CLI_EX_TERMINAL)
)

func inboxCmd(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	switch args[0] {
	case "answer":
		return answerCmd(args[1:], stdout, stderr)
	case "request":
		return requestCmd(args[1:], stdout, stderr)
	}
	fmt.Fprintf(stderr, "anfsd inbox: unknown command %q (answer, request)\n", args[0])
	return exitUsage
}

func inboxPaths() (*config.Config, land.Store, supervise.Store, error) {
	cfg, err := config.LoadLocal()
	if err != nil {
		return nil, land.Store{}, supervise.Store{}, err
	}
	return cfg, land.Store{Dir: cfg.Paths.Approvals}, supervise.Store{Dir: cfg.Paths.Runs}, nil
}

// inRun: why this process may not answer (it is a run's, or below one), or ""
func inRun(runs supervise.Store) string {
	if v := os.Getenv("ANFS_RUN"); v != "" {
		return "ANFS_RUN is set (run " + v + "): a run cannot answer"
	}
	recs, _ := runs.All()
	pgrp := syscall.Getpgrp()
	sid := getsid()
	pids := map[int]string{}
	for _, r := range recs {
		if r.State != supervise.Working || r.Pgid <= 0 {
			continue
		}
		if r.Pgid == pgrp || r.Pgid == sid {
			return "this process is in run " + r.ID + "'s process group: a run cannot answer"
		}
		pids[r.Pid] = r.ID
	}
	if len(pids) == 0 {
		return ""
	}
	// a process below a run's, in a session of its own
	for p, i := os.Getppid(), 0; p > 1 && i < 64; i++ {
		if id, ok := pids[p]; ok {
			return "this process runs below run " + id + ": a run cannot answer"
		}
		out, err := exec.Command("ps", "-o", "ppid=", "-p", strconv.Itoa(p)).Output()
		if err != nil {
			break
		}
		if p, err = strconv.Atoi(strings.TrimSpace(string(out))); err != nil {
			break
		}
	}
	return ""
}

// the answerer: --actor, else ANFS_ACTOR, else shell:$USER; --as is <space id>/<role>
func answerer(o *opts) (*land.Answer, error) {
	a := &land.Answer{Actor: o.value("--actor"), Via: o.value("--via"), Reason: o.value("--reason"), At: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"), Pid: os.Getpid()}
	if a.Actor == "" {
		a.Actor = os.Getenv("ANFS_ACTOR")
	}
	if a.Actor == "" {
		a.Actor = "shell:" + os.Getenv("USER")
	}
	if !cloudevent.ValidActor(a.Actor) || a.Actor == "anfsd" {
		return nil, fmt.Errorf("actor %q: <kind>[:<name>], not anfsd", a.Actor)
	}
	if as := o.value("--as"); as != "" {
		sp, role, ok := strings.Cut(as, "/")
		if !ok || role == "" {
			return nil, fmt.Errorf("--as %q: <space id>/<role>", as)
		}
		a.ActorSpace, a.ActorRole = sp, role
	}
	switch a.Via {
	case "":
		a.Via = "cli"
	case "cli", "ui":
	default:
		return nil, fmt.Errorf("--via %q: cli or ui", a.Via)
	}
	return a, nil
}

// atTerminal: the person types the id's last 8 characters back at /dev/tty; 77 when there is no
// terminal (the toolkit API, -y, none to open)
func atTerminal(what, last8 string, yes bool, stderr io.Writer) (int, bool) {
	if os.Getenv("ANFS_RPC") != "" {
		fmt.Fprintf(stderr, "anfs inbox: %s is answered only at a terminal (anfs inbox approve %s there)\n", what, last8)
		return exitTerminal, false
	}
	if yes {
		fmt.Fprintf(stderr, "anfs inbox: -y does not answer %s: at a terminal, type the id back (anfs inbox approve %s)\n", what, last8)
		return exitTerminal, false
	}
	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		fmt.Fprintf(stderr, "anfs inbox: %s is answered only at a terminal, and there is none\n", what)
		return exitTerminal, false
	}
	defer tty.Close()
	fmt.Fprintf(tty, "%s is yours to give at this terminal. Type %s to approve it: ", what, last8)
	line, _ := bufio.NewReader(tty).ReadString('\n')
	if strings.TrimSpace(line) != last8 {
		fmt.Fprintln(stderr, "anfs inbox: not given (the id was not typed back): nothing done")
		return exitRefused, false
	}
	return 0, true
}

// anfsd's pid from its pid file, 0 when there is none
func anfsdPid(cfg *config.Config) int {
	b, err := os.ReadFile(filepath.Join(cfg.Paths.State, "anfsd.pid"))
	if err != nil {
		return 0
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 1 {
		return 0
	}
	return pid
}

// anfsdRuns: its pid file names a live process
func anfsdRuns(cfg *config.Config) bool {
	pid := anfsdPid(cfg)
	return pid > 0 && syscall.Kill(pid, 0) == nil
}

// wake anfsd (SIGUSR1) when it runs; whether it was told
func wakeAnfsd(cfg *config.Config) bool {
	pid := anfsdPid(cfg)
	return pid > 0 && syscall.Kill(pid, syscall.SIGUSR1) == nil
}

func answerCmd(args []string, stdout, stderr io.Writer) int {
	o, err := parseOpts(args, []string{"--json", "-y", "--yes"}, []string{"--actor", "--as", "--via", "--reason", "--through", "--wait"})
	var wait time.Duration
	if err == nil && o.value("--wait") != "" {
		n, aerr := strconv.Atoi(o.value("--wait"))
		if aerr != nil || n < 0 {
			err = fmt.Errorf("--wait takes seconds")
		}
		wait = time.Duration(n) * time.Second
	}
	if err != nil || len(o.rest) != 2 {
		fmt.Fprintln(stderr, "anfsd inbox answer <id> approve|refuse|dismiss [--actor A] [--as SPACEID/ROLE] [--via cli|ui] [--reason T] [--through install|push] [--wait SECONDS] [-y] [--json]")
		return exitUsage
	}
	id, verb := o.rest[0], o.rest[1]
	yes := o.flags["-y"] || o.flags["--yes"]
	cfg, store, runs, err := inboxPaths()
	if err != nil {
		fmt.Fprintf(stderr, "anfsd inbox: %v\n", err)
		return 1
	}
	if why := inRun(runs); why != "" {
		fmt.Fprintf(stderr, "anfs inbox: refused: %s\n", why)
		return exitRefused
	}
	ans, err := answerer(o)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd inbox: %v\n", err)
		return exitUsage
	}
	ans.Verb = verb
	if verb == "dismiss" {
		return dismiss(cfg, runs, id, ans, o.flags["--json"], stdout, stderr)
	}
	if verb != "approve" && verb != "refuse" {
		fmt.Fprintf(stderr, "anfsd inbox: %q: approve, refuse or dismiss\n", verb)
		return exitUsage
	}
	a, err := store.Find(id)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			fmt.Fprintf(stderr, "anfs inbox: no approval %s (anfs inbox ls --all)\n", id)
			return 2
		}
		fmt.Fprintf(stderr, "anfs inbox: %v\n", err)
		return 2
	}
	if a.State != land.Requested {
		fmt.Fprintf(stderr, "anfs inbox: %s is %s, not waiting\n", a.Last8(), a.State)
		return exitRefused
	}
	if th := o.value("--through"); th != "" {
		if verb != "approve" || a.Step != space.StepMerge || a.Run == "" || (th != space.StepInstall && th != space.StepPush) {
			fmt.Fprintln(stderr, "anfs inbox: --through install|push gives a run's later steps with its merge")
			return exitUsage
		}
		ans.Through = th
	}
	if verb == "approve" && (a.Terminal || ans.Through == space.StepPush) {
		what := a.Step + " " + a.Last8()
		if a.Step == space.StepPolicy {
			what = "the policy change of " + a.Space + " (" + a.Was + " -> " + a.Now + ")"
		} else if ans.Through == space.StepPush && !a.Terminal {
			what = "merge " + a.Last8() + " through push"
		}
		code, ok := atTerminal(what, a.Last8(), yes, stderr)
		if !ok {
			return code
		}
		ans.Terminal = true
	}
	if err := land.WriteAnswer(store.AnswerFile(a.ID), ans); err != nil {
		if errors.Is(err, os.ErrExist) {
			fmt.Fprintf(stderr, "anfs inbox: %s is answered already\n", a.Last8())
			return exitRefused
		}
		fmt.Fprintf(stderr, "anfs inbox: %v\n", err)
		return 1
	}
	return report(cfg, store, runs, a.ID, verb, wait, o.flags["--json"], stdout, stderr)
}

func said(cfg *config.Config, id, verb string, asJSON bool, stdout, stderr io.Writer) int {
	status := "waiting"
	if wakeAnfsd(cfg) {
		status = "sent"
	}
	if asJSON {
		b, _ := json.Marshal(map[string]string{"id": id, "answer": verb, "status": status})
		fmt.Fprintln(stdout, string(b))
		return 0
	}
	if status == "sent" {
		fmt.Fprintf(stderr, "%s: %s, anfsd told (anfs inbox show %s; anfs bus logs anfsd)\n", id[len(id)-8:], verb, id[len(id)-8:])
	} else {
		fmt.Fprintf(stderr, "%s: %s, recorded: anfsd is not running, it acts on it at its start\n", id[len(id)-8:], verb)
	}
	return 0
}

// dismiss: an unhandled run (rejected for stale, loop, queue or rate; or held) nobody will handle
func dismiss(cfg *config.Config, runs supervise.Store, q string, ans *land.Answer, asJSON bool, stdout, stderr io.Writer) int {
	recs, _ := runs.All()
	var r *supervise.Record
	for _, x := range recs {
		if len(q) >= 8 && (x.ID == q || strings.HasSuffix(x.ID, q)) {
			if r != nil {
				fmt.Fprintf(stderr, "anfs inbox: %s names several runs: give more of the id\n", q)
				return 2
			}
			r = x
		}
	}
	if r == nil {
		fmt.Fprintf(stderr, "anfs inbox: no unhandled item %s (anfs inbox ls)\n", q)
		return 2
	}
	unhandled := (r.State == supervise.Rejected && (r.Reason == "stale" || r.Reason == "loop" || r.Reason == "queue" || r.Reason == "rate")) ||
		(r.State == supervise.Submitted && r.Held != "")
	if !unhandled {
		fmt.Fprintf(stderr, "anfs inbox: run %s is %s: not unhandled work\n", r.Last8(), r.State)
		return exitRefused
	}
	if _, err := os.Stat(filepath.Join(runs.RunDir(r.ID), "dismissed.json")); err == nil {
		fmt.Fprintf(stderr, "anfs inbox: %s is dismissed already\n", r.Last8())
		return exitRefused
	}
	if err := land.WriteAnswer(land.DismissFile(runs, r.ID), ans); err != nil {
		if errors.Is(err, os.ErrExist) {
			fmt.Fprintf(stderr, "anfs inbox: %s is dismissed already\n", r.Last8())
			return exitRefused
		}
		fmt.Fprintf(stderr, "anfs inbox: %v\n", err)
		return 1
	}
	return said(cfg, r.ID, "dismiss", asJSON, stdout, stderr)
}

func requestCmd(args []string, stdout, stderr io.Writer) int {
	o, err := parseOpts(args, []string{"--json"}, []string{"--job", "--repo", "--actor", "--space", "--space-path"})
	if err != nil || len(o.rest) != 1 || o.value("--job") == "" {
		fmt.Fprintln(stderr, "anfsd inbox request merge|install|push --job J [--repo R]... [--actor A] [--space ID [--space-path P]] [--json]")
		return exitUsage
	}
	if sid := o.value("--space"); sid != "" && !cloudevent.ValidSpaceID(sid) {
		fmt.Fprintf(stderr, "anfsd inbox: --space %q: a space id\n", sid)
		return exitUsage
	}
	cfg, store, runs, err := inboxPaths()
	if err != nil {
		fmt.Fprintf(stderr, "anfsd inbox: %v\n", err)
		return 1
	}
	if why := inRun(runs); why != "" {
		fmt.Fprintf(stderr, "anfs inbox: refused: %s (a run's job lands by its rule's land:)\n", why)
		return exitRefused
	}
	ans, err := answerer(o)
	if err != nil {
		fmt.Fprintf(stderr, "anfsd inbox: %v\n", err)
		return exitUsage
	}
	l := &land.Lander{Store: store, PolicyDir: cfg.Paths.Policy, Events: cfg.Paths.Events, RunStore: runs,
		Sources: cfg.Paths.Sources, PpmInstalled: cfg.Paths.PpmInstalled}
	a, err := l.RequestManual(o.rest[0], o.value("--job"), o.values["--repo"], ans.Actor, o.value("--space"), o.value("--space-path"))
	if err != nil {
		fmt.Fprintf(stderr, "anfs inbox: %v\n", err)
		return 1
	}
	if o.flags["--json"] {
		b, _ := json.Marshal(map[string]any{"id": a.ID, "step": a.Step, "state": a.State, "job": a.Job})
		fmt.Fprintln(stdout, string(b))
		return 0
	}
	fmt.Fprintf(stdout, "%s: %s of %s requested in %s (anfs inbox show %s)\n", a.Last8(), a.Step, a.Job, a.Space, a.Last8())
	return 0
}

// getsid is this process's session id (syscall has no Getsid on Linux)
func getsid() int {
	r, _, e := syscall.RawSyscall(syscall.SYS_GETSID, 0, 0, 0)
	if e != 0 {
		return -1
	}
	return int(r)
}
