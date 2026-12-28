// Package testfake sets up the fakes anfsd's tests run instead of real programs: a fake agent CLI
// linked as claude, opencode, pi and agy (testdata/fake-harness), a fake anfs (testdata/fake-anfs:
// anfs notification send and the method table), a fake agm (testdata/fake-agm: agm job
// path, new and env, a rule's job:), the projections wsm and agm publish on the bus (WsmRow,
// SpacesProjection, AgmProjection: a test puts them in its own bus's buckets), and a fake
// podman (testdata/fake-podman: away unless told to print recorded `podman events` lines), a
// fake ppm (testdata/fake-ppm: install recorded, failing when told; git diff from the range and
// ctl/ppm-installed), a fake pcm (testdata/fake-pcm: git diff from the range and
// ctl/pcm-running), a fake systemd-run and
// systemctl (testdata/fake-systemd-run, fake-systemctl: a run's transient unit as a process
// group), and a fake notifier
// (testdata/fake-notify: its argv recorded; the fake anfs's notify likewise, which is what anfsd's
// notify sink runs). No test ever starts a real harness, podman, ppm, pcm or notifier: PATH is the
// fakes' directory and the system's own.
package testfake

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// Fakes is one test's set.
type Fakes struct {
	Bin  string // on PATH first: claude, opencode, pi, agy, anfs, agm, wsm, podman, ppm, pcm, notify, systemd-run, systemctl
	Anfs string // the fake anfs
	Agm  string // the fake agm (a script of its own in Bin: a test may write another over it)
	Log  string // what the fakes record ($_FAKE_LOG)
	Ctl  string // what they are told ($_FAKE_CTL)
	Jobs string // the jobs ($_FAKE_JOBS)
	Home string
}

// Dir is testdata's directory.
func Dir() string {
	_, f, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(f), "testdata")
}

// New makes the fakes in a temp dir.
func New(t testing.TB) *Fakes {
	t.Helper()
	root := t.TempDir()
	f := &Fakes{Bin: filepath.Join(root, "bin"), Log: filepath.Join(root, "log"), Ctl: filepath.Join(root, "ctl"),
		Jobs: filepath.Join(root, "jobs"), Home: filepath.Join(root, "home")}
	for _, d := range []string{f.Bin, f.Log, f.Ctl, f.Jobs, f.Home} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []string{"claude", "opencode", "pi", "agy"} {
		if err := os.Symlink(filepath.Join(Dir(), "fake-harness"), filepath.Join(f.Bin, n)); err != nil {
			t.Fatal(err)
		}
	}
	os.Symlink(filepath.Join(Dir(), "fake-podman"), filepath.Join(f.Bin, "podman"))
	os.Symlink(filepath.Join(Dir(), "fake-ppm"), filepath.Join(f.Bin, "ppm"))
	os.Symlink(filepath.Join(Dir(), "fake-pcm"), filepath.Join(f.Bin, "pcm"))
	os.Symlink(filepath.Join(Dir(), "fake-notify"), filepath.Join(f.Bin, "notify"))
	os.Symlink(filepath.Join(Dir(), "fake-systemd-run"), filepath.Join(f.Bin, "systemd-run"))
	os.Symlink(filepath.Join(Dir(), "fake-systemctl"), filepath.Join(f.Bin, "systemctl"))
	f.Anfs = filepath.Join(f.Bin, "anfs")
	os.Symlink(filepath.Join(Dir(), "fake-anfs"), f.Anfs)
	f.Agm = filepath.Join(f.Bin, "agm")
	os.WriteFile(f.Agm, []byte("#!/bin/sh\nexec '"+filepath.Join(Dir(), "fake-agm")+"' \"$@\"\n"), 0o755)
	return f
}

// SpacesProjection is wsm's projection of host's spaces as wsm projection apply publishes it
// (anfs-1e99h Q6): the list, spaces.<host> = {host, published, spaces: [{space, id}]}, and each
// space with an id, space.<host>.<id> = its row with host and published; rows each a space's
// (WsmRow, or any JSON object of the row's fields, policies among them). Its keys and values, the
// list last: a test puts them in wsm's bucket in that order.
func SpacesProjection(t testing.TB, host string, rows ...string) (keys []string, values [][]byte) {
	t.Helper()
	list := []map[string]string{}
	for _, r := range rows {
		var row map[string]any
		if err := json.Unmarshal([]byte(r), &row); err != nil {
			t.Fatalf("not a row: %s: %v", r, err)
		}
		id, _ := row["id"].(string)
		if id == "" {
			continue
		}
		sp, _ := row["space"].(string)
		row["host"], row["published"] = host, "2026-12-28T00:00:00Z"
		v, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		keys, values = append(keys, "space."+host+"."+id), append(values, v)
		list = append(list, map[string]string{"space": sp, "id": id})
	}
	v, err := json.Marshal(map[string]any{"host": host, "published": "2026-12-28T00:00:00Z", "spaces": list})
	if err != nil {
		t.Fatal(err)
	}
	return append(keys, "spaces."+host), append(values, v)
}

// WsmRow is the row wsm's projection has of the space in dir, as wsm ls --json makes it
// (anfs-98gdy): space, status ok, dir, its space.yml's id and every block but wsm's own as
// sections, read now: after the file changes, publish it again. A file that cannot be read or
// parsed fails the test.
func WsmRow(t testing.TB, space, dir string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "space.yml"))
	if err != nil {
		t.Fatal(err)
	}
	top := map[string]any{}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	for {
		var d map[string]any
		if err := dec.Decode(&d); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("%s/space.yml: %v", dir, err)
		}
		for k, v := range d {
			top[k] = v
		}
	}
	sections := map[string]any{}
	for k, v := range top {
		switch k {
		case "id", "repositories", "sections", "wsm":
		default:
			sections[k] = v
		}
	}
	row, err := json.Marshal(map[string]any{"space": space, "status": "ok", "dir": dir, "id": top["id"], "sections": sections})
	if err != nil {
		t.Fatal(err)
	}
	return string(row)
}

// AgmProjection is agm's projection of the space in dir on host as agm route apply publishes it
// (anfs-1e99h Q5: the RoutesKey's value, {space, id, host, published, agm: {coordinator, routes}},
// agm null when the block has neither), read now: its key and value. A test puts it in agm's
// bucket (a run's tests: PutKV).
func AgmProjection(t testing.TB, space, dir, host string) (string, []byte) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "space.yml"))
	if err != nil {
		t.Fatal(err)
	}
	top := map[string]any{}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	for {
		var d map[string]any
		if err := dec.Decode(&d); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("%s/space.yml: %v", dir, err)
		}
		for k, v := range d {
			top[k] = v
		}
	}
	id, _ := top["id"].(string)
	var agm any
	if m, ok := top["agm"].(map[string]any); ok {
		out := map[string]any{}
		for _, k := range []string{"coordinator", "routes"} {
			if v, ok := m[k]; ok {
				out[k] = v
			}
		}
		if len(out) > 0 {
			agm = out
		}
	}
	v, err := json.Marshal(map[string]any{"space": space, "id": id, "host": host, "published": "2026-12-28T00:00:00Z", "agm": agm})
	if err != nil {
		t.Fatal(err)
	}
	return "routes." + host + "." + id, v
}

// Mode tells the fake harness what to do next (ok, exit N, sleep N, child, fail-once).
func (f *Fakes) Mode(m string) { os.WriteFile(filepath.Join(f.Ctl, "mode"), []byte(m), 0o644) }

// Podman tells the fake podman what to do at its next start (away, run N, run forever) and, with
// lines, what it prints (recorded podman events JSON, one a line).
func (f *Fakes) Podman(mode, lines string) {
	os.WriteFile(filepath.Join(f.Ctl, "podman"), []byte(mode), 0o644)
	if lines != "" {
		os.WriteFile(filepath.Join(f.Ctl, "podman.lines"), []byte(lines), 0o644)
	}
}

// PodmanStarts is how many times the fake podman was started.
func (f *Fakes) PodmanStarts() int {
	b, _ := os.ReadFile(filepath.Join(f.Log, "podman.log"))
	return strings.Count(string(b), "\n")
}

// Result sets the fake harness's final answer (the result line's result; "" the default one).
func (f *Fakes) Result(text string) {
	p := filepath.Join(f.Ctl, "result-line")
	if text == "" {
		os.Remove(p)
		return
	}
	b, _ := json.Marshal(map[string]any{"type": "result", "subtype": "success", "num_turns": 2, "result": text})
	os.WriteFile(p, append(b, '\n'), 0o644)
}

// Touch makes a control file (commit).
func (f *Fakes) Touch(name, content string) {
	os.WriteFile(filepath.Join(f.Ctl, name), []byte(content), 0o644)
}

// Installed makes ppm's tracker of <org>/<name> for the fake ppm's git diff.
func (f *Fakes) Installed(pkg string) {
	p := filepath.Join(f.Ctl, "ppm-installed", pkg+".yml")
	os.MkdirAll(filepath.Dir(p), 0o755)
	os.WriteFile(p, []byte("version: 0.1.0\n"), 0o644)
}

// Path is PATH with the fakes first and nothing of the person's (no real harness can be found).
func (f *Fakes) Path() string { return f.Bin + ":/usr/bin:/bin:/usr/sbin:/sbin" }

// Env is the environment a supervisor's runs and the fakes get. An anfsd started with it
// notifies through the fake notifier only (macOS has osascript in /usr/bin).
func (f *Fakes) Env() []string {
	return []string{
		"PATH=" + f.Path(), "HOME=" + f.Home,
		"_FAKE_LOG=" + f.Log, "_FAKE_CTL=" + f.Ctl, "_FAKE_JOBS=" + f.Jobs,
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "ANFS_EVENT_LOG=off", "ANFS_LOG=off",
	}
}

// Setenv puts the environment into the test process (t.Setenv: restored after).
func (f *Fakes) Setenv(t *testing.T) {
	for _, kv := range f.Env() {
		k, v, _ := strings.Cut(kv, "=")
		t.Setenv(k, v)
	}
}

// LookPath finds a program in the fakes' directory only (validation in tests).
func (f *Fakes) LookPath(p string) (string, error) {
	c := filepath.Join(f.Bin, p)
	if st, err := os.Stat(c); err == nil && !st.IsDir() {
		return c, nil
	}
	return "", os.ErrNotExist
}

// Started is what the fake harness recorded for each start: its directory per pid, oldest first.
type Started struct {
	Name, Dir string
	Argv      []string
	Env       map[string]string
	Stdin     string
	Cwd       string
}

// Starts reads every start of the fake harness.
func (f *Fakes) Starts() []Started {
	ents, _ := os.ReadDir(f.Log)
	var out []Started
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		d := filepath.Join(f.Log, e.Name())
		s := Started{Name: strings.SplitN(e.Name(), ".", 2)[0], Dir: d, Env: map[string]string{}}
		if b, err := os.ReadFile(filepath.Join(d, "argv")); err == nil {
			s.Argv = strings.Split(strings.TrimSuffix(string(b), "\x00"), "\x00")
		}
		if b, err := os.ReadFile(filepath.Join(d, "env")); err == nil {
			for _, l := range strings.Split(string(b), "\n") {
				if k, v, ok := strings.Cut(l, "="); ok {
					s.Env[k] = v
				}
			}
		}
		b, _ := os.ReadFile(filepath.Join(d, "stdin"))
		s.Stdin = string(b)
		b, _ = os.ReadFile(filepath.Join(d, "cwd"))
		s.Cwd = strings.TrimSpace(string(b))
		out = append(out, s)
	}
	return out
}

// AgmCalls are the fake agm's calls, one per line.
func (f *Fakes) AgmCalls() []string { return f.Calls("agm") }

// AnfsCalls are the fake anfs's calls, one per line.
func (f *Fakes) AnfsCalls() []string {
	b, _ := os.ReadFile(filepath.Join(f.Log, "anfs.log"))
	s := strings.TrimSpace(string(b))
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

// Origin makes the fake agm's job new take repo as a worktree of the git repository at path
// (landing tests: the origin a merge lands in).
func (f *Fakes) Origin(repo, path string) {
	os.MkdirAll(filepath.Join(f.Ctl, "origins"), 0o755)
	os.WriteFile(filepath.Join(f.Ctl, "origins", repo), []byte(path), 0o644)
}

// Calls are a fake's calls, one per line ($_FAKE_LOG/<name>.log: anfs, ppm, pcm).
func (f *Fakes) Calls(name string) []string {
	b, _ := os.ReadFile(filepath.Join(f.Log, name+".log"))
	s := strings.TrimSpace(string(b))
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

// Notifications are the fake notifier's calls, oldest first: its name, then its argv.
func (f *Fakes) Notifications() [][]string {
	ents, _ := os.ReadDir(f.Log)
	type call struct {
		at   int64
		argv []string
	}
	var calls []call
	for _, e := range ents {
		if !strings.HasPrefix(e.Name(), "notify.") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(f.Log, e.Name()))
		info, ierr := e.Info()
		if err != nil || ierr != nil || len(b) == 0 {
			continue
		}
		calls = append(calls, call{info.ModTime().UnixNano(), strings.Split(strings.TrimSuffix(string(b), "\x00"), "\x00")})
	}
	sort.SliceStable(calls, func(i, j int) bool { return calls[i].at < calls[j].at })
	out := make([][]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.argv)
	}
	return out
}
