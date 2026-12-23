// Package sessionwatch keeps `agm session watch` running on this machine (anfs-k61py): the one
// process that follows agm's session host (herdr-core's hc session anfs) and turns its events into
// the lifecycle: a queued agm send goes in at the recipient's idle, the idle, waiting and stop
// hooks run, and what a session left running is ended when it ends (a bare hc kill included). No
// one has to run the watch by hand.
//
// One child, `<agm> session watch`, started when anfsd starts and again whenever it ends: at once
// after a run of Stable or more, else after Backoff (5, 10, 30, then 60 s). agm keeps it one a
// machine (its watch.pid): a watch of the person's makes anfsd's exit 75, and anfsd tries again
// later. A stopped core is waited for by the watch itself (the herdr adapter never starts one),
// so `hc server stop` stays stopped. The child is in a process group of its own and gets the
// run's environment (supervise.RunEnv: no ANFSD_*, no credential); anfsd stopping ends it
// (SIGTERM to the group, SIGKILL after 5 s). Its output is appended to Log, kept under 1 MiB (the
// one before in Log.1).
//
// The state for `anfs bus status` is StateFile ($ANFSD_STATE_HOME/session-watch.json), written at
// each change: {"state": "running"|"backoff"|"missing"|"off"|"starting", "pid", "since",
// "restarts", "error", "next"}. ANFSD_WATCH=off: nothing runs, the state says off.
package sessionwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/anfs-io/runtime/go/internal/supervise"
)

// LogMax is the size past which Log is moved to Log.1 at a start.
const LogMax = 1 << 20

// Backoff is the wait before the start after <failed> short runs in a row: 5, 10, 30, then 60 s.
func Backoff(failed int) time.Duration {
	steps := []time.Duration{5 * time.Second, 10 * time.Second, 30 * time.Second}
	if failed < 1 {
		return 0
	}
	if failed <= len(steps) {
		return steps[failed-1]
	}
	return 60 * time.Second
}

// Watcher is the keeper. The zero values are the daemon's but for Agm and StateFile.
type Watcher struct {
	Agm       string // the agm program (ANFSD_AGM; looked up on PATH at each start)
	StateFile string // $ANFSD_STATE_HOME/session-watch.json; "" writes none
	Log       string // $ANFSD_STATE_HOME/session-watch.log; "" discards the output
	Env       []string
	Logf      func(string, ...any)

	Backoff func(failed int) time.Duration // tests: shorter
	Stable  time.Duration                  // a run this long is no failure (1 min)
	Grace   time.Duration                  // SIGTERM to SIGKILL at anfsd's stop (5 s)

	restarts int
	lastLog  string
}

// State is session-watch.json.
type State struct {
	State    string `json:"state"`
	Pid      int    `json:"pid,omitempty"`
	Since    string `json:"since,omitempty"`
	Restarts int    `json:"restarts"`
	Error    string `json:"error,omitempty"`
	Next     string `json:"next,omitempty"`
}

func now() string { return time.Now().UTC().Format(time.RFC3339) }

func (w *Watcher) defaults() {
	if w.Agm == "" {
		w.Agm = "agm"
	}
	if w.Backoff == nil {
		w.Backoff = Backoff
	}
	if w.Stable == 0 {
		w.Stable = time.Minute
	}
	if w.Grace == 0 {
		w.Grace = 5 * time.Second
	}
	if w.Logf == nil {
		w.Logf = func(string, ...any) {}
	}
}

// Off records that ANFSD_WATCH=off: nothing is started.
func (w *Watcher) Off(why string) {
	w.writeState(State{State: "off", Since: now(), Error: why})
}

// Run keeps the watch running until ctx ends.
func (w *Watcher) Run(ctx context.Context) {
	w.defaults()
	w.writeState(State{State: "starting", Since: now()})
	failed := 0
	for ctx.Err() == nil {
		ran, state, err := w.once(ctx)
		if ctx.Err() != nil {
			break
		}
		if ran >= w.Stable {
			failed = 0
		}
		failed++
		d := w.Backoff(failed)
		if ran >= w.Stable {
			d = 0
		}
		w.restarts++
		// one line per cause: a watch of the person's, retried each minute, is said once
		w.say(fmt.Sprintf("session watch: %s; next start in %s", err, d), err.Error())
		w.writeState(State{State: state, Since: now(), Restarts: w.restarts, Error: err.Error(), Next: time.Now().Add(d).UTC().Format(time.RFC3339)})
		if d == 0 {
			continue
		}
		t := time.NewTimer(d)
		select {
		case <-ctx.Done():
			t.Stop()
		case <-t.C:
		}
	}
	w.writeState(State{State: "stopped", Since: now(), Restarts: w.restarts, Error: "anfsd stopped"})
}

// once runs one child until it ends: how long it ran, the state to say (backoff or missing) and
// why it ended
func (w *Watcher) once(ctx context.Context) (time.Duration, string, error) {
	bin, err := exec.LookPath(w.Agm)
	if err != nil {
		return 0, "missing", fmt.Errorf("%s not found on PATH (ppm install anfs/agm)", w.Agm)
	}
	cmd := exec.CommandContext(ctx, bin, "session", "watch")
	env := w.Env
	if env == nil {
		env = os.Environ()
	}
	cmd.Env = supervise.RunEnv(env, "")
	if out := w.openLog(); out != nil {
		defer out.Close()
		cmd.Stdout, cmd.Stderr = out, out
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }
	cmd.WaitDelay = w.Grace
	if err := cmd.Start(); err != nil {
		return 0, "backoff", fmt.Errorf("starting %s session watch: %w", bin, err)
	}
	start := time.Now()
	pid := cmd.Process.Pid
	if w.restarts == 0 {
		w.Logf("session watch: running (pid %d, %s session watch)", pid, bin)
	}
	w.writeState(State{State: "running", Pid: pid, Since: now(), Restarts: w.restarts})
	err = cmd.Wait()
	ran := time.Since(start)
	// what the group still holds (the host's own child) goes with it
	_ = syscall.Kill(-pid, syscall.SIGKILL)
	var ee *exec.ExitError
	switch {
	case ctx.Err() != nil:
		return ran, "stopped", ctx.Err()
	case errors.As(err, &ee) && ee.ExitCode() == 75:
		return ran, "backoff", errors.New("another agm session watch runs (agm keeps one a machine)")
	case err != nil:
		return ran, "backoff", fmt.Errorf("agm session watch ended: %v", err)
	default:
		return ran, "backoff", errors.New("agm session watch ended")
	}
}

// openLog opens Log for appending, moving a full one to Log.1 first; nil without one
func (w *Watcher) openLog() *os.File {
	if w.Log == "" {
		return nil
	}
	if fi, err := os.Stat(w.Log); err == nil && fi.Size() > LogMax {
		_ = os.Rename(w.Log, w.Log+".1")
	}
	_ = os.MkdirAll(filepath.Dir(w.Log), 0o700)
	f, err := os.OpenFile(w.Log, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		w.Logf("session watch: %v (its output discarded)", err)
		return nil
	}
	return f
}

// say logs a line when key differs from the last one (one line per change of state)
func (w *Watcher) say(line, key string) {
	if key == w.lastLog {
		return
	}
	w.lastLog = key
	w.Logf("%s", line)
}

func (w *Watcher) writeState(s State) {
	if w.StateFile == "" {
		return
	}
	b, _ := json.Marshal(s)
	tmp := w.StateFile + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err == nil {
		_ = os.Rename(tmp, w.StateFile)
	}
}
