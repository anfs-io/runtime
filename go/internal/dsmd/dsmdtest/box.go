// Package dsmdtest is the tests' store for dsmd and anfsd's forward: a sandbox of homes of its
// own (../testdata/sandbox.sh) holding a clone of a store copy (DSMD_TEST_STORE: a git clone of a
// docs store with no remote; never a real store) as the space sandbox/technical, and a code
// repository the space counts (its commits are items' progress). Built once per test process
// under $TMPDIR. The real dsm, wim and git run in those homes (HOME, XDG and ANFS homes all the
// sandbox's): never the live index; nothing reaches a bus (the sandbox has no nats state).
// Without DSMD_TEST_STORE the tests that need it skip.
package dsmdtest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// Box is the sandbox.
type Box struct {
	Root  string   // what Cleanup removes
	Dir   string   // the sandbox
	Env   []string // its environment (the tools see only its store)
	Store string   // the store's directory
	Copy  string   // the store's origin: the test's own clone of the copy (a pull's source)
	Code  string   // the counted code repo's clone
	Label string   // the store's label (dsm store list's store)
	ID    string   // the store's id
	err   error
}

var (
	once sync.Once
	box  Box
)

// Get is the sandbox, built on the first call; the test skips when there is none.
func Get(t testing.TB) *Box {
	t.Helper()
	once.Do(func() { box = build() })
	if box.err != nil {
		t.Skipf("no test store (DSMD_TEST_STORE: a git clone of a docs store, no remote): %v", box.err)
	}
	return &box
}

// Cleanup removes the sandbox (TestMain's, after the tests).
func Cleanup() {
	if box.Root != "" {
		_ = os.RemoveAll(box.Root)
	}
}

func sandboxScript() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "testdata", "sandbox.sh")
}

// Run runs name args... in dir under env, its stdout; a failure fails the test.
func Run(t testing.TB, env []string, dir, name string, args ...string) string {
	t.Helper()
	out, err := run(env, dir, name, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// Try is Run's, its failure returned.
func Try(env []string, dir, name string, args ...string) (string, error) {
	return run(env, dir, name, args...)
}

func run(env []string, dir, name string, args ...string) (string, error) {
	cmd := exec.Command(lookPath(env, name), args...)
	cmd.Env, cmd.Dir, cmd.Stdin = env, dir, nil
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s %s: %v\n%s", name, strings.Join(args, " "), err, errb.String())
	}
	return out.String(), nil
}

// SetEnv is env with k=v (in place of any k).
func SetEnv(env []string, k, v string) []string {
	out := env[:0:0]
	for _, e := range env {
		if !strings.HasPrefix(e, k+"=") {
			out = append(out, e)
		}
	}
	return append(out, k+"="+v)
}

func build() (b Box) {
	copySrc := os.Getenv("DSMD_TEST_STORE")
	if copySrc == "" {
		b.err = fmt.Errorf("DSMD_TEST_STORE is not set")
		return
	}
	if fi, err := os.Stat(filepath.Join(copySrc, ".git")); err != nil || !fi.IsDir() {
		b.err = fmt.Errorf("%s: no git repository", copySrc)
		return
	}
	env := os.Environ()
	if out, err := run(env, copySrc, "git", "remote"); err != nil || strings.TrimSpace(out) != "" {
		b.err = fmt.Errorf("%s: has a remote (a copy has none): %q %v", copySrc, out, err)
		return
	}
	tmp, err := os.MkdirTemp("", "dsmd-box-")
	if err != nil {
		b.err = err
		return
	}
	b.Root = tmp
	fail := func(err error) Box { b.err = err; return b }
	b.Copy = filepath.Join(tmp, "copy")
	if _, err := run(env, tmp, "git", "clone", "-q", copySrc, b.Copy); err != nil {
		return fail(err)
	}
	if _, err := run(env, tmp, "git", "-C", b.Copy, "remote", "remove", "origin"); err != nil {
		return fail(err)
	}
	code := filepath.Join(tmp, "code-origin")
	for _, a := range [][]string{{"init", "-q", "-b", "main", code},
		{"-C", code, "-c", "user.name=sandbox", "-c", "user.email=sandbox@example.invalid", "commit", "-q", "--allow-empty", "-m", "start"}} {
		if _, err := run(env, tmp, "git", a...); err != nil {
			return fail(err)
		}
	}
	b.Dir = filepath.Join(tmp, "sb")
	sh := sandboxScript()
	if _, err := run(env, tmp, "bash", sh, "build", b.Dir, "technical="+b.Copy); err != nil {
		return fail(err)
	}
	out, err := run(env, tmp, "bash", sh, "env", b.Dir)
	if err != nil {
		return fail(err)
	}
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), "=")
		if !ok {
			continue
		}
		if v == "" {
			env = unset(env, k)
		} else {
			env = SetEnv(env, k, v)
		}
	}
	// the code repository the space counts: in its space.yml, cloned where wsm puts it
	src := filepath.Join(b.Dir, "data/anfs/sources/sandbox/anfs")
	yml := filepath.Join(src, "spaces/technical/space.yml")
	text, err := os.ReadFile(yml)
	if err != nil {
		return fail(err)
	}
	text = bytes.Replace(text, []byte("dsm:\n"), []byte("  - url: "+code+"\n    name: code\n    path: code\ndsm:\n"), 1)
	if err := os.WriteFile(yml, text, 0o644); err != nil {
		return fail(err)
	}
	if _, err := run(env, src, "git", "commit", "-qam", "a code repo"); err != nil {
		return fail(err)
	}
	space := filepath.Join(b.Dir, "data/anfs/organizations/sandbox/spaces/technical")
	b.Code = filepath.Join(space, "code")
	if _, err := run(env, tmp, "git", "clone", "-q", code, b.Code); err != nil {
		return fail(err)
	}
	b.Store = filepath.Join(space, "docs")
	b.Env = env
	// its id and label, and its index built (the first is a full build: seconds)
	out, err = run(env, b.Dir, "dsm", "store", "list", "--json")
	if err != nil {
		return fail(err)
	}
	var rows []struct {
		ID    string `json:"id"`
		Label string `json:"store"`
	}
	if err := json.Unmarshal([]byte(out), &rows); err != nil || len(rows) != 1 {
		return fail(fmt.Errorf("dsm store list: %d stores (%v)", len(rows), err))
	}
	b.ID, b.Label = rows[0].ID, rows[0].Label
	if _, err := run(env, b.Dir, "dsm", "index", "--store", b.ID); err != nil {
		return fail(err)
	}
	return b
}

func unset(env []string, k string) []string {
	out := env[:0:0]
	for _, e := range env {
		if !strings.HasPrefix(e, k+"=") {
			out = append(out, e)
		}
	}
	return out
}

// DsmJSON is a dsm command's --json output in the box (as printed).
func (b *Box) DsmJSON(t testing.TB, args ...string) string {
	t.Helper()
	return Run(t, b.Env, b.Dir, "dsm", append(args, "--json")...)
}

// Git runs git -C dir args... in the box.
func (b *Box) Git(t testing.TB, dir string, args ...string) string {
	t.Helper()
	return Run(t, b.Env, b.Dir, "git", append([]string{"-C", dir}, args...)...)
}

// lookPath is name's first executable on env's PATH (the box's tools: exec's own lookup reads the
// test process's), else name as it is.
func lookPath(env []string, name string) string {
	if strings.Contains(name, "/") {
		return name
	}
	path := ""
	for _, e := range env {
		if v, ok := strings.CutPrefix(e, "PATH="); ok {
			path = v
		}
	}
	for _, d := range filepath.SplitList(path) {
		p := filepath.Join(d, name)
		if fi, err := os.Stat(p); d != "" && err == nil && fi.Mode().IsRegular() && fi.Mode()&0o111 != 0 {
			return p
		}
	}
	return name
}
