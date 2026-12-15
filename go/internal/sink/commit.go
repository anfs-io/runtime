package sink

// The commit of the sink's own write. `anfs report __sink` prints one line on stdout when its
// render wrote the file (rendered<TAB><file><TAB><id><TAB>filed|closed<TAB><title or status>), or
// a chorus project's item (item<TAB><item file><TAB><id><TAB><kind><TAB><text><TAB><item id>: a
// new item is added first, and the message carries Chorus-Item: <item id>); anfsd then commits
// that one path in the git work tree around it, so the report file is never left dirty. Path-limited (`git commit --only -- <path>`: nothing else staged or modified is
// touched), the repo's own identity, never pushed. Skipped with one log line when the file is in
// no work tree or is not tracked (dropped), and when the repo is mid-rebase/merge/cherry-pick/
// revert/bisect, HEAD is detached or index.lock exists (kept: the next write commits it too, its
// message naming both).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Trailer marks anfsd's commits.
const Trailer = "Generated-By: anfsd report sink"

// maxPending bounds the changes kept for a file whose commits keep being skipped.
const maxPending = 50

// Change is one render that wrote the file.
type Change struct {
	File string // absolute
	ID   string // r-<date>-<n>
	Kind string // filed, closed
	Text string // the title (filed) or the Status value (closed)
	Item string // a chorus project's item (its id), when the file is that item
}

// ChorusTrailer is the trailer naming a chorus item (chorus's FORMAT.md 7).
const ChorusTrailer = "Chorus-Item: "

var itemID = regexp.MustCompile(`^[a-z][a-z0-9]{0,11}-[0-9a-z]{4,8}$`)

// ParseRendered reads `anfs report __sink`'s stdout: its rendered and item lines, anything else
// ignored.
func ParseRendered(out []byte) []Change {
	var cs []Change
	for _, l := range strings.Split(string(out), "\n") {
		l = strings.TrimRight(l, "\r")
		if strings.HasPrefix(l, "item\t") {
			f := strings.Split(l, "\t")
			if len(f) != 6 || !filepath.IsAbs(f[1]) || f[2] == "" || !itemID.MatchString(f[5]) {
				continue
			}
			cs = append(cs, Change{File: f[1], ID: f[2], Kind: f[3], Text: f[4], Item: f[5]})
			continue
		}
		f := strings.SplitN(l, "\t", 5)
		if len(f) != 5 || f[0] != "rendered" || !filepath.IsAbs(f[1]) || f[2] == "" {
			continue
		}
		cs = append(cs, Change{File: f[1], ID: f[2], Kind: f[3], Text: f[4]})
	}
	return cs
}

var dateSuffix = regexp.MustCompile(` \(\d{4}-\d{2}-\d{2}\)$`)

// short is a change in a few words: "r-1 filed: title" or "r-1 fixed in core abc1234".
func (c Change) short() string {
	if c.Kind == "filed" {
		t := c.Text
		if r := []rune(t); len(r) > 60 {
			t = string(r[:59]) + "…"
		}
		if t == "" {
			return c.ID + " filed"
		}
		return c.ID + " filed: " + t
	}
	if c.Text == "" {
		return c.ID + " " + c.Kind
	}
	return c.ID + " " + dateSuffix.ReplaceAllString(c.Text, "")
}

// Message is the commit message for changes to one file: `BACKLOG: r-1 fixed in core abc (anfsd)`;
// several name each id and list them in the body. A chorus item's is named by its id
// (`anfs-7k3q: r-1 filed: title (anfsd)`) and carries Chorus-Item: <id> before anfsd's trailer.
func Message(cs []Change) string {
	if len(cs) == 0 {
		return ""
	}
	name := strings.TrimSuffix(filepath.Base(cs[0].File), filepath.Ext(cs[0].File))
	trailers := Trailer
	if it := cs[len(cs)-1].Item; it != "" {
		name = it
		trailers = ChorusTrailer + it + "\n" + Trailer
	}
	if len(cs) == 1 {
		return fmt.Sprintf("%s: %s (anfsd)\n\n%s\n", name, cs[0].short(), trailers)
	}
	var ids, body []string
	for _, c := range cs {
		w := c.Kind
		if c.Kind == "closed" && c.Text != "" {
			w, _, _ = strings.Cut(c.Text, " ")
		}
		ids = append(ids, c.ID+" "+w)
		if c.Kind == "filed" {
			body = append(body, "- "+c.ID+" filed: "+c.Text)
		} else {
			body = append(body, "- "+c.ID+" "+c.Text)
		}
	}
	return fmt.Sprintf("%s: %s (anfsd)\n\n%s\n\n%s\n", name, strings.Join(ids, ", "), strings.Join(body, "\n"), trailers)
}

// errSkip is a skip that keeps the changes for the next write.
type errSkip struct{ why string }

func (e errSkip) Error() string { return e.why }

// gitEnv is the environment of anfsd's git: nobody is asked, no optional lock is taken, and
// nothing points git at another repo or index.
func gitEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_PREFIX",
			"GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE",
			"GIT_TERMINAL_PROMPT", "GIT_OPTIONAL_LOCKS", "GIT_EDITOR":
			continue
		}
		env = append(env, kv)
	}
	return append(env, "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0", "GIT_EDITOR=true")
}

// git runs git with a fixed argv in dir, stdin from in, under the timeout; its trimmed stdout.
func (s *Sink) git(ctx context.Context, dir string, in []byte, args ...string) (string, error) {
	g := s.Git
	if g == "" {
		g = "git"
	}
	to := s.GitTimeout
	if to <= 0 {
		to = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, to)
	defer cancel()
	c := exec.CommandContext(ctx, g, append([]string{"-C", dir}, args...)...)
	c.Env = gitEnv()
	if in != nil {
		c.Stdin = bytes.NewReader(in)
	}
	var out, errb bytes.Buffer
	c.Stdout, c.Stderr = &out, &errb
	if err := c.Run(); err != nil {
		msg := strings.TrimSpace(errb.String())
		if msg == "" {
			msg = err.Error()
		}
		return "", fmt.Errorf("git %s: %s", args[0], strings.ReplaceAll(msg, "\n", "; "))
	}
	return strings.TrimSpace(out.String()), nil
}

// busy are the files in a git dir that mean an operation is under way.
var busy = []struct{ name, what string }{
	{"rebase-merge", "a rebase"}, {"rebase-apply", "a rebase or am"}, {"MERGE_HEAD", "a merge"},
	{"CHERRY_PICK_HEAD", "a cherry-pick"}, {"REVERT_HEAD", "a revert"}, {"BISECT_LOG", "a bisect"},
	{"index.lock", "locked (index.lock)"},
}

// commit commits file's changes. nil when committed or when there is nothing to commit; errSkip
// when the changes should wait for the next write; any other error drops them.
func (s *Sink) commit(ctx context.Context, file string, cs []Change) error {
	real, err := filepath.EvalSymlinks(file)
	if err != nil {
		return err
	}
	dir := filepath.Dir(real)
	out, err := s.git(ctx, dir, nil, "rev-parse", "--show-toplevel", "--absolute-git-dir")
	if err != nil {
		return fmt.Errorf("in no git work tree")
	}
	top, gitdir, ok := strings.Cut(out, "\n")
	if !ok || top == "" {
		return fmt.Errorf("in no git work tree (a bare repo's?)")
	}
	rel, err := filepath.Rel(top, real)
	if err != nil || strings.HasPrefix(rel, "..") {
		return fmt.Errorf("not under its work tree %s", top)
	}
	for _, b := range busy {
		if _, err := os.Stat(filepath.Join(gitdir, b.name)); err == nil {
			return errSkip{top + " is mid " + b.what}
		}
	}
	if _, err := s.git(ctx, top, nil, "symbolic-ref", "-q", "HEAD"); err != nil {
		return errSkip{top + "'s HEAD is detached"}
	}
	if _, err := s.git(ctx, top, nil, "ls-files", "--error-unmatch", "--", rel); err != nil {
		// a chorus item __sink made: added (that path only), then committed as any other
		if cs[len(cs)-1].Item == "" {
			return fmt.Errorf("not tracked in %s", top)
		}
		if _, err := s.git(ctx, top, nil, "add", "--", rel); err != nil {
			return errSkip{err.Error()}
		}
	}
	st, err := s.git(ctx, top, nil, "status", "--porcelain", "--", rel)
	if err != nil {
		return errSkip{err.Error()}
	}
	if st == "" {
		return nil
	}
	if _, err := s.git(ctx, top, []byte(Message(cs)), "commit", "--only", "--no-verify", "--quiet", "-F", "-", "--", rel); err != nil {
		return errSkip{err.Error()}
	}
	return nil
}

// commitAll commits what this render wrote, with what earlier skips left for the same file.
func (s *Sink) commitAll(ctx context.Context, cs []Change) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending == nil {
		s.pending = map[string][]Change{}
	}
	var files []string
	for _, c := range cs {
		s.pending[c.File] = append(s.pending[c.File], c)
		if !slices.Contains(files, c.File) {
			files = append(files, c.File)
		}
	}
	for _, f := range files {
		p := s.pending[f]
		if len(p) > maxPending {
			p = p[len(p)-maxPending:]
		}
		err := s.commit(ctx, f, p)
		var sk errSkip
		switch {
		case err == nil:
			delete(s.pending, f)
		case errors.As(err, &sk):
			s.pending[f] = p
			s.logf("report sink: %s not committed (next write retries): %s", f, sk.why)
		default:
			delete(s.pending, f)
			s.logf("report sink: %s not committed: %v", f, err)
		}
	}
}
