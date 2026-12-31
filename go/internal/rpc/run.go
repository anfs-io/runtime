package rpc

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func setGroup(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} }

// killGroup ends a run's process group: TERM, or KILL
func killGroup(cmd *exec.Cmd, term bool) error {
	if cmd.Process == nil {
		return nil
	}
	sig := syscall.SIGKILL
	if term {
		sig = syscall.SIGTERM
	}
	if err := syscall.Kill(-cmd.Process.Pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

// unnamedTemp is a temporary file in dir whose name is already removed: open, written and read
// through f alone
func unnamedTemp(dir, prefix string) (*os.File, error) {
	f, err := os.CreateTemp(dir, prefix)
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// readAll is what was written to f, from its start
func readAll(f *os.File) ([]byte, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return io.ReadAll(f)
}

// status is a finished process's exit status as bash's wait has it (128+N for a signal)
func status(ps *os.ProcessState) int {
	if ps == nil {
		return 1
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return ps.ExitCode()
}

// lastLine is the last line of b that is not white space alone
func lastLine(b []byte) string {
	lines := bytes.Split(b, []byte{'\n'})
	for i := len(lines) - 1; i >= 0; i-- {
		if len(bytes.TrimSpace(lines[i])) > 0 {
			return string(lines[i])
		}
	}
	return ""
}

// a run's argv and how it runs
type run struct {
	bin  string
	args []string // after the tool, without --json
	// shown is args as the error's command shows them, a sensitive option's value <sensitive>;
	// secrets those values, masked in its stderr (mask.go)
	shown   []string
	secrets *scrubber
	tool    string
	read    bool
	env     []string
	timeout time.Duration
	tmp     string
}

// masked is r with its command line masked as its method's tool declares (Method.Sensitive)
func (r *run) masked(sensitive map[string]bool) *run {
	var values []string
	r.shown, values = maskArgv(r.args, sensitive)
	r.secrets = newScrubber(values)
	return r
}

// command is the command line as it leaves the server: the tool, then its args masked
func (r *run) command() []string {
	shown := r.shown
	if shown == nil {
		shown = r.args
	}
	return append([]string{r.tool}, shown...)
}

func (r *run) cmd(ctx context.Context, json bool) *exec.Cmd {
	args := r.args
	if json {
		args = append([]string{"--json"}, args...)
	}
	cmd := exec.CommandContext(ctx, r.bin, args...)
	cmd.Env = r.env
	if r.read {
		cmd.Env = append(cmd.Env[:len(cmd.Env):len(cmd.Env)], "ANFS_LOG=off")
	}
	setGroup(cmd)
	return cmd
}

// once runs it to the end and makes the response (_rpc_run)
func (r *run) once(ctx context.Context, id []byte) []byte {
	res, fail := r.exec(ctx)
	if fail != nil {
		return fail(id)
	}
	return result(id, res)
}

// exec runs it to the end (its output in files, as anfs rpc does: a child left holding its output
// never holds the response): the result anfs rpc makes of its output, or the failure's response
// for an id
func (r *run) exec(ctx context.Context) ([]byte, func(id []byte) []byte) {
	failed := func(rc int, msg string) func([]byte) []byte {
		return func(id []byte) []byte { return exitError(id, rc, r.command(), msg) }
	}
	// unnamed: each file's name is removed as soon as it is made, so what a run prints (a secret
	// an exec or a bind prints too) is never on disk by name, nor left there if anfsd is killed
	out, err := unnamedTemp(r.tmp, "anfsd-rpc-out-")
	if err != nil {
		return nil, failed(1, "anfsd: "+err.Error())
	}
	defer out.Close()
	errf, err := unnamedTemp(r.tmp, "anfsd-rpc-err-")
	if err != nil {
		return nil, failed(1, "anfsd: "+err.Error())
	}
	defer errf.Close()

	cmd := r.cmd(context.Background(), true)
	devnull, err := os.Open(os.DevNull)
	if err != nil {
		return nil, failed(1, "anfsd: "+err.Error())
	}
	defer devnull.Close()
	cmd.Stdin, cmd.Stdout, cmd.Stderr = devnull, out, errf
	if err := cmd.Start(); err != nil {
		return nil, failed(126, err.Error())
	}
	done := make(chan struct{})
	var timedOut atomic.Bool
	go func() {
		t := time.NewTimer(r.timeout)
		defer t.Stop()
		select {
		case <-done:
			return
		case <-t.C:
		}
		timedOut.Store(true)
		killGroup(cmd, true)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		killGroup(cmd, false)
	}()
	werr := cmd.Wait()
	close(done)
	if timedOut.Load() {
		return nil, func(id []byte) []byte {
			return rpcError(id, codeTimedOut, "timed out after "+strconv.Itoa(int(r.timeout/time.Second))+"s",
				[]byte(`{"exit":124,"command":`+string(arr(r.command()))+`}`))
		}
	}
	rc := 0
	if werr != nil {
		var ee *exec.ExitError
		if !errors.As(werr, &ee) {
			return nil, failed(1, werr.Error())
		}
		rc = status(cmd.ProcessState)
	}
	ob, _ := readAll(out)
	if rc != 0 {
		eb, _ := readAll(errf)
		return nil, func(id []byte) []byte { return exitErrorStderr(id, rc, r.command(), r.secrets.text(eb)) }
	}
	return r.result(ob), nil
}

// result is what anfs rpc makes of a run's output: a read's one JSON value as it is; an action
// that printed nothing []; JSON Lines (objects) an array of them; anything else its text
func (r *run) result(out []byte) []byte {
	first := byte(0)
	for _, c := range out {
		if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
			first = c
			break
		}
	}
	if r.read && (first == '[' || first == '{') {
		if v, ok := one(out); ok {
			return v
		}
	}
	if !r.read && first == 0 {
		return []byte("[]")
	}
	if first == '{' {
		if v, ok := jsonLines(out); ok {
			return v
		}
	}
	s := out
	if n := len(s); n > 0 && s[n-1] == '\n' {
		s = s[:n-1]
	}
	return str(string(s))
}

// jsonLines is the array of out's lines, each blank or one JSON object
func jsonLines(out []byte) ([]byte, bool) {
	b := []byte{'['}
	n := 0
	for _, line := range bytes.Split(out, []byte{'\n'}) {
		t := bytes.TrimSpace(line)
		if len(t) == 0 {
			continue
		}
		if t[0] != '{' || t[len(t)-1] != '}' {
			return nil, false
		}
		v, ok := one(t)
		if !ok {
			return nil, false
		}
		if n > 0 {
			b = append(b, ',')
		}
		b = append(b, v...)
		n++
	}
	return append(b, ']'), true
}

// streaming runs it with each line of stdout and stderr sent as it comes, with its stream
// (call.output: stream stdout or stderr; an action's JSON object on stdout as data, else out), then the
// response {"exit":0} or the failure; no timeout. A read's streaming call is its text (no
// --json). Each stream's lines are in order; between the two, as they came.
func (r *run) streaming(id []byte, send func([]byte)) {
	cmd := r.cmd(context.Background(), !r.read)
	devnull, err := os.Open(os.DevNull)
	if err != nil {
		send(exitError(id, 1, r.command(), "anfsd: "+err.Error()))
		return
	}
	defer devnull.Close()
	type pipe struct {
		name string
		r, w *os.File
	}
	var pipes []pipe
	for _, name := range []string{"stdout", "stderr"} {
		pr, pw, err := os.Pipe()
		if err != nil {
			for _, p := range pipes {
				p.r.Close()
				p.w.Close()
			}
			send(exitError(id, 1, r.command(), "anfsd: "+err.Error()))
			return
		}
		pipes = append(pipes, pipe{name, pr, pw})
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = devnull, pipes[0].w, pipes[1].w
	if err := cmd.Start(); err != nil {
		for _, p := range pipes {
			p.r.Close()
			p.w.Close()
		}
		send(exitError(id, 126, r.command(), err.Error()))
		return
	}
	// stderr kept too (its last StderrMax bytes), for the failure: the tool's own refusal
	var errMu sync.Mutex
	var errb []byte
	var wg sync.WaitGroup
	for _, p := range pipes {
		p.w.Close()
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer p.r.Close()
			rd := bufio.NewReader(p.r)
			for {
				line, err := rd.ReadBytes('\n')
				if len(line) > 0 && p.name == "stderr" {
					errMu.Lock()
					errb = append(errb, line...)
					if len(errb) > 2*StderrMax {
						errb = append([]byte(nil), errb[len(errb)-StderrMax:]...)
					}
					errMu.Unlock()
				}
				if len(line) > 0 {
					line = bytes.TrimSuffix(line, []byte{'\n'})
					if p.name == "stderr" {
						line = r.secrets.text(line)
					}
					if obj, ok := r.dataLine(line); ok && p.name == "stdout" {
						send(output(id, p.name, "data", obj))
					} else {
						send(output(id, p.name, "out", str(string(line))))
					}
				}
				if err != nil {
					return // io.EOF: every writer closed
				}
			}
		}()
	}
	wg.Wait()
	werr := cmd.Wait()
	rc := 0
	if werr != nil {
		rc = status(cmd.ProcessState)
	}
	if rc == 0 {
		send(result(id, []byte(`{"exit":0}`)))
		return
	}
	send(exitErrorStderr(id, rc, r.command(), r.secrets.text(errb)))
}

// dataLine is an action's line that is one JSON object, compacted
func (r *run) dataLine(line []byte) ([]byte, bool) {
	if r.read || len(line) < 2 || line[0] != '{' || line[len(line)-1] != '}' {
		return nil, false
	}
	return one(line)
}
