package sink

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anfs-io/runtime/go/internal/bus"
)

// gitHome isolates git and every XDG/state path: a temp HOME, a global config with an identity
// and a pre-commit hook that always fails (anfsd's commit must not run it), an empty system one.
func gitHome(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	home := filepath.Join(root, "home")
	hooks := filepath.Join(root, "hooks")
	for _, d := range []string{home, hooks} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	os.WriteFile(filepath.Join(hooks, "pre-commit"), []byte("#!/bin/sh\necho hook ran >&2\nexit 1\n"), 0o755)
	global := filepath.Join(root, "gitconfig")
	os.WriteFile(global, []byte("[user]\n\tname = Sink Test\n\temail = sink@test\n[init]\n\tdefaultBranch = main\n[core]\n\thooksPath = "+hooks+"\n"), 0o644)
	system := filepath.Join(root, "gitconfig-system")
	os.WriteFile(system, nil, 0o644)
	t.Setenv("HOME", home)
	t.Setenv("GIT_CONFIG_GLOBAL", global)
	t.Setenv("GIT_CONFIG_SYSTEM", system)
	for _, k := range []string{"XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_RUNTIME_DIR",
		"ANFS_STATE_HOME", "ANFSD_STATE_HOME"} {
		t.Setenv(k, filepath.Join(root, strings.ToLower(k)))
	}
	for _, k := range []string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_CONFIG_NOSYSTEM", "ANFS_WORK"} {
		t.Setenv(k, "")
		os.Unsetenv(k)
	}
	return root
}

func run(t *testing.T, dir string, args ...string) string {
	t.Helper()
	c := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := c.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func write(t *testing.T, p, s string) {
	t.Helper()
	if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
}

// repo: docs/BACKLOG.md, other.md and staged.md committed; then BACKLOG.md rewritten (the
// render), other.md modified and staged.md modified and staged (the person's work)
func repo(t *testing.T) (dir, file string) {
	t.Helper()
	dir = filepath.Join(gitHome(t), "repo")
	os.MkdirAll(filepath.Join(dir, "docs"), 0o755)
	run(t, dir, "init", "-q")
	file = filepath.Join(dir, "docs", "BACKLOG.md")
	write(t, file, "# Backlog\n")
	write(t, filepath.Join(dir, "other.md"), "other\n")
	write(t, filepath.Join(dir, "staged.md"), "staged\n")
	run(t, dir, "add", ".")
	run(t, dir, "commit", "-q", "--no-verify", "-m", "first")
	write(t, file, "# Backlog\n\n## r-20261024-3 a bug\nStatus: open\n")
	write(t, filepath.Join(dir, "other.md"), "other, changed\n")
	write(t, filepath.Join(dir, "staged.md"), "staged, changed\n")
	run(t, dir, "add", "staged.md")
	return dir, file
}

func commits(t *testing.T, dir string) int {
	return len(strings.Split(run(t, dir, "log", "--format=%h"), "\n"))
}

// the render's file only is committed; the person's modified and staged files stay as they were
func TestCommitPathLimited(t *testing.T) {
	dir, file := repo(t)
	g := &logs{}
	s := &Sink{Logf: g.logf}
	s.commitAll(context.Background(), []Change{{File: file, ID: "r-20261024-3", Kind: "created", Text: "a bug"}})
	if n := commits(t, dir); n != 2 {
		t.Fatalf("%d commits, log:\n%s", n, g.all())
	}
	if got := run(t, dir, "show", "--name-only", "--format=", "HEAD"); got != "docs/BACKLOG.md" {
		t.Errorf("HEAD touched %q", got)
	}
	if got := run(t, dir, "log", "-1", "--format=%B"); got != "BACKLOG: r-20261024-3 created: a bug (anfsd)\n\n"+Trailer {
		t.Errorf("message %q", got)
	}
	if got := run(t, dir, "log", "-1", "--format=%an <%ae>|%cn <%ce>"); got != "Sink Test <sink@test>|Sink Test <sink@test>" {
		t.Errorf("identity %q", got)
	}
	if got := run(t, dir, "diff", "--name-only"); got != "other.md" {
		t.Errorf("modified after: %q", got)
	}
	if got := run(t, dir, "diff", "--cached", "--name-only"); got != "staged.md" {
		t.Errorf("staged after: %q", got)
	}
	if got := run(t, dir, "show", ":staged.md"); got != "staged, changed" {
		t.Errorf("staged.md in the index: %q", got)
	}
	if g.all() != "" {
		t.Errorf("log: %s", g.all())
	}
	// nothing new: no commit
	s.commitAll(context.Background(), []Change{{File: file, ID: "r-20261024-3", Kind: "created", Text: "a bug"}})
	if n := commits(t, dir); n != 2 {
		t.Errorf("%d commits after a no-op", n)
	}
}

// mid-rebase, mid-merge, a detached HEAD, index.lock: skipped with one line, kept; the next write
// commits both, its message naming each
func TestCommitSkippedThenCoalesced(t *testing.T) {
	for _, c := range []struct {
		name, why string
		set       func(t *testing.T, dir, gitdir string)
		unset     func(t *testing.T, dir, gitdir string)
	}{
		{"rebase", "mid a rebase", func(t *testing.T, _, gd string) { os.Mkdir(filepath.Join(gd, "rebase-merge"), 0o755) },
			func(t *testing.T, _, gd string) { os.RemoveAll(filepath.Join(gd, "rebase-merge")) }},
		{"merge", "mid a merge", func(t *testing.T, dir, gd string) {
			write(t, filepath.Join(gd, "MERGE_HEAD"), run(t, dir, "rev-parse", "HEAD")+"\n")
		},
			func(t *testing.T, _, gd string) { os.Remove(filepath.Join(gd, "MERGE_HEAD")) }},
		{"cherry-pick", "mid a cherry-pick", func(t *testing.T, dir, gd string) {
			write(t, filepath.Join(gd, "CHERRY_PICK_HEAD"), run(t, dir, "rev-parse", "HEAD")+"\n")
		}, func(t *testing.T, _, gd string) { os.Remove(filepath.Join(gd, "CHERRY_PICK_HEAD")) }},
		{"detached", "HEAD is detached", func(t *testing.T, dir, _ string) { run(t, dir, "checkout", "-q", "--detach") },
			func(t *testing.T, dir, _ string) { run(t, dir, "checkout", "-q", "main") }},
		{"lock", "index.lock", func(t *testing.T, _, gd string) { write(t, filepath.Join(gd, "index.lock"), "") },
			func(t *testing.T, _, gd string) { os.Remove(filepath.Join(gd, "index.lock")) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, file := repo(t)
			gd := filepath.Join(dir, ".git")
			g := &logs{}
			s := &Sink{Logf: g.logf}
			c.set(t, dir, gd)
			s.commitAll(context.Background(), []Change{{File: file, ID: "r-20261024-3", Kind: "created", Text: "a bug"}})
			if n := commits(t, dir); n != 1 {
				t.Fatalf("committed while %s", c.name)
			}
			if l := g.all(); strings.Count(l, "\n") != 0 || !strings.Contains(l, c.why) || !strings.Contains(l, "next write retries") {
				t.Errorf("log %q", l)
			}
			c.unset(t, dir, gd)
			write(t, file, "# Backlog\n\n## r-20261024-3 a bug\nStatus: fixed in core abc1234 (2026-10-24)\n")
			s.commitAll(context.Background(), []Change{{File: file, ID: "r-20261024-3", Kind: "closed", Text: "fixed in core abc1234 (2026-10-24)"}})
			if n := commits(t, dir); n != 2 {
				t.Fatalf("%d commits; log:\n%s", n, g.all())
			}
			want := "BACKLOG: r-20261024-3 created, r-20261024-3 fixed (anfsd)\n\n- r-20261024-3 created: a bug\n- r-20261024-3 fixed in core abc1234 (2026-10-24)\n\n" + Trailer
			if got := run(t, dir, "log", "-1", "--format=%B"); got != want {
				t.Errorf("message:\n%s\nwant:\n%s", got, want)
			}
			if got := run(t, dir, "show", "--name-only", "--format=", "HEAD"); got != "docs/BACKLOG.md" {
				t.Errorf("HEAD touched %q", got)
			}
			if len(s.pending) != 0 {
				t.Errorf("pending %v", s.pending)
			}
		})
	}
}

// a file in no work tree, or untracked in one: one line, nothing kept
func TestCommitOutsideRepoOrUntracked(t *testing.T) {
	root := gitHome(t)
	g := &logs{}
	s := &Sink{Logf: g.logf}
	out := filepath.Join(root, "notes", "bugs.md")
	os.MkdirAll(filepath.Dir(out), 0o755)
	write(t, out, "## r-1 x\n")
	s.commitAll(context.Background(), []Change{{File: out, ID: "r-1", Kind: "created"}})
	if !strings.Contains(g.all(), "in no git work tree") || len(s.pending) != 0 {
		t.Errorf("log %q pending %v", g.all(), s.pending)
	}
	dir, _ := repo(t)
	un := filepath.Join(dir, "docs", "NEW.md")
	write(t, un, "## r-2 y\n")
	g2 := &logs{}
	s.Logf = g2.logf
	s.commitAll(context.Background(), []Change{{File: un, ID: "r-2", Kind: "created"}})
	if !strings.Contains(g2.all(), "not tracked") || len(s.pending) != 0 || commits(t, dir) != 1 {
		t.Errorf("log %q pending %v", g2.all(), s.pending)
	}
	if run(t, dir, "status", "--porcelain", "--", "docs/NEW.md") != "?? docs/NEW.md" {
		t.Error("the untracked file was added")
	}
}

func TestParseRenderedAndMessage(t *testing.T) {
	cs := ParseRendered([]byte("noise\nrendered\t/a/BACKLOG.md\tr-1\tclosed\tfixed in core abc (2026-10-24)\nrendered\trel\tr-2\tcreated\tx\n"))
	if len(cs) != 1 || cs[0] != (Change{File: "/a/BACKLOG.md", ID: "r-1", Kind: "closed", Text: "fixed in core abc (2026-10-24)"}) {
		t.Fatalf("%+v", cs)
	}
	if m := Message(cs); m != "BACKLOG: r-1 fixed in core abc (anfsd)\n\n"+Trailer+"\n" {
		t.Errorf("%q", m)
	}
	long := strings.Repeat("é", 80)
	if m := Message([]Change{{File: "/a/bugs.md", ID: "r-2", Kind: "created", Text: long}}); !strings.HasPrefix(m, "bugs: r-2 created: "+strings.Repeat("é", 59)+"… (anfsd)\n") {
		t.Errorf("%q", m)
	}
}

// through the bus: what __sink says it wrote is committed
func TestSinkCommitsWhatItRendered(t *testing.T) {
	f, b, ctx := setup(t)
	dir, file := repo(t) // after setup: its git config wins over the fakes' /dev/null
	f.Touch("sink-out", "rendered\t"+file+"\tr-20261024-3\tcreated\ta bug\n")
	g := &logs{}
	s := &Sink{Anfs: f.Anfs, Logf: g.logf}
	go s.Run(ctx, b)
	waitFor(t, "the consumer", func() bool {
		_, err := b.JetStream().Consumer(ctx, bus.Stream, Consumer)
		return err == nil
	})
	publish(t, ctx, b, "report.created", "r-20261024-3")
	waitFor(t, "the commit", func() bool { return commits(t, dir) == 2 })
	if got := run(t, dir, "log", "-1", "--format=%s"); got != "BACKLOG: r-20261024-3 created: a bug (anfsd)" {
		t.Errorf("subject %q; log:\n%s", got, g.all())
	}
}

// a docs store's item: __sink's item line; a new item is added, then committed with its trailer; the
// person's other files untouched
func TestCommitStoreItem(t *testing.T) {
	cs := ParseRendered([]byte("item\t/d/items/anfs-7k3q-a-bug.md\tr-1\tcreated\ta bug\tanfs-7k3q\nitem\t/d/x.md\tr-2\tcreated\tx\tnot an id\nitem\t/d/y.md\tr-3\tcreated\ty\n"))
	if len(cs) != 1 || cs[0] != (Change{File: "/d/items/anfs-7k3q-a-bug.md", ID: "r-1", Kind: "created", Text: "a bug", Item: "anfs-7k3q"}) {
		t.Fatalf("%+v", cs)
	}
	dir, _ := repo(t)
	os.MkdirAll(filepath.Join(dir, "items"), 0o755)
	item := filepath.Join(dir, "items", "anfs-7k3q-a-bug.md")
	write(t, item, "---\ntype: item\nid: anfs-7k3q\n---\n")
	write(t, filepath.Join(dir, "items", "anfs-zzzz-other.md"), "not ours\n")
	g := &logs{}
	s := &Sink{Logf: g.logf}
	s.commitAll(context.Background(), []Change{{File: item, ID: "r-1", Kind: "created", Text: "a bug", Item: "anfs-7k3q"}})
	if n := commits(t, dir); n != 2 {
		t.Fatalf("%d commits, log:\n%s", n, g.all())
	}
	if got := run(t, dir, "show", "--name-only", "--format=", "HEAD"); got != "items/anfs-7k3q-a-bug.md" {
		t.Errorf("HEAD touched %q", got)
	}
	want := "anfs-7k3q: r-1 created: a bug (anfsd)\n\n" + ItemTrailer + "anfs-7k3q\n" + Trailer
	if got := run(t, dir, "log", "-1", "--format=%B"); got != want {
		t.Errorf("message %q", got)
	}
	if got := run(t, dir, "log", "-1", "--format=%(trailers:key=Dsm-Item,valueonly)"); got != "anfs-7k3q" {
		t.Errorf("trailer %q", got)
	}
	if got := run(t, dir, "status", "--porcelain", "--", "items/anfs-zzzz-other.md", "staged.md"); got != "M  staged.md\n?? items/anfs-zzzz-other.md" {
		t.Errorf("the rest after: %q", got)
	}
	// its close: the tracked item, one more commit
	write(t, item, "---\ntype: item\nid: anfs-7k3q\nstate: done\n---\n")
	s.commitAll(context.Background(), []Change{{File: item, ID: "r-1", Kind: "closed", Text: "fixed in core abc1234 (2026-12-16)", Item: "anfs-7k3q"}})
	if got := run(t, dir, "log", "-1", "--format=%s"); got != "anfs-7k3q: r-1 fixed in core abc1234 (anfsd)" || commits(t, dir) != 3 {
		t.Errorf("subject %q, log:\n%s", got, g.all())
	}
}
