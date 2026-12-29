package dsmd

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
)

// Every writer (lifeboat section 4: the tools, a hand edit, a pull, a commit in a
// counted repo, a branch made): file events on the store's tree and on each repo's git refs
// (HEAD, refs/heads, packed-refs), gathered for Debounce (a burst at most gatherMax), then a
// refresh when the store's content differs from its snapshot's (Store.Changed: the fingerprint,
// blobs, not mtimes; lifeboat Q5). A Chmod alone is no change: kqueue (macOS) reports a read's
// access as one (NOTE_ATTRIB), so dsm index's own reads were a refresh each, a loop (chive,
// anfs-550zy). A lost event (inotify's overflow, an error of the watcher) rescans the store: it
// answers "not loaded" until the rescan is done. The kinds register's cache (its directory: it is
// replaced by a rename) is watched too: the types dsm keeps are its. The reconcile (Store.run)
// catches what no event told of (a mode change among them).

// gatherMax is how long a burst of events gathers at most, in Debounces: a steady stream still
// refreshes.
const gatherMax = 10

type watcher struct {
	w    *fsnotify.Watcher
	done chan struct{}
}

func (w *watcher) close() {
	_ = w.w.Close()
	<-w.done
}

// gitDir is the repository's git directory (a worktree's .git file names it).
func gitDir(repo string) string {
	g := filepath.Join(repo, ".git")
	fi, err := os.Stat(g)
	if err != nil {
		return ""
	}
	if fi.IsDir() {
		return g
	}
	b, err := os.ReadFile(g)
	if err != nil {
		return ""
	}
	d := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(string(b)), "gitdir:"))
	if !filepath.IsAbs(d) {
		d = filepath.Join(repo, d)
	}
	return d
}

// the git files whose change is a commit, a branch, a checkout or a pull
func gitRelevant(name string) bool {
	base := filepath.Base(name)
	if strings.HasSuffix(base, ".lock") {
		return false
	}
	return base == "HEAD" || base == "packed-refs" || strings.Contains(name, string(filepath.Separator)+"refs"+string(filepath.Separator))
}

func startWatch(ctx context.Context, s *Store) *watcher {
	fw, err := fsnotify.NewWatcher()
	if err != nil {
		s.eng.Logf("dsmd: %s: no file events (%v): the reconcile alone", s.ID, err)
		return nil
	}
	w := &watcher{w: fw, done: make(chan struct{})}
	src := s.Info().Source
	addTree := func(root string) {
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if d.IsDir() {
				if d.Name() == ".git" || d.Name() == "node_modules" {
					return filepath.SkipDir
				}
				_ = fw.Add(p)
			}
			return nil
		})
	}
	addGit := func(repo string) {
		g := gitDir(repo)
		if g == "" {
			return
		}
		_ = fw.Add(g)
		_ = filepath.WalkDir(filepath.Join(g, "refs", "heads"), func(p string, d fs.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = fw.Add(p)
			}
			return nil
		})
	}
	kinds := s.eng.kindsFile()
	_ = fw.Add(filepath.Dir(kinds))
	addTree(src)
	addGit(src)
	for _, r := range s.Repos() {
		if r != src {
			addGit(r)
		}
	}
	go func() {
		defer close(w.done)
		var timer *time.Timer
		var fire <-chan time.Time
		first := ""
		var since time.Time
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-fw.Events:
				if !ok {
					return
				}
				if ev.Op == fsnotify.Chmod {
					continue
				}
				name := ev.Name
				if filepath.Dir(name) == filepath.Dir(kinds) && name != kinds {
					continue // the register's temporary file
				}
				inGit := strings.Contains(name, string(filepath.Separator)+".git")
				if inGit && !gitRelevant(name) {
					continue
				}
				if ev.Has(fsnotify.Create) {
					if fi, err := os.Stat(name); err == nil && fi.IsDir() {
						if inGit {
							_ = fw.Add(name)
						} else {
							addTree(name)
						}
					}
				}
				if first == "" {
					first, since = name, time.Now()
				}
				wait := s.eng.Debounce
				if rest := time.Until(since.Add(gatherMax * s.eng.Debounce)); rest < wait {
					wait = max(rest, 0)
				}
				if timer == nil {
					timer = time.NewTimer(wait)
				} else {
					timer.Reset(wait)
				}
				fire = timer.C
			case <-fire:
				fire = nil
				// the store's files by their path in it, the rest (a counted repo's refs, the
				// kinds register) by theirs
				what := first
				if rel, err := filepath.Rel(src, first); err == nil && !strings.HasPrefix(rel, "..") {
					what = rel
				}
				s.Changed("file events: " + what)
				first = ""
			case err, ok := <-fw.Errors:
				if !ok {
					return
				}
				reason := "the watcher: " + err.Error()
				if errors.Is(err, fsnotify.ErrEventOverflow) {
					reason = "events lost (overflow)"
				}
				s.eng.Logf("dsmd: %s: %s: rescanning", s.ID, reason)
				s.Rescan(reason)
			}
		}
	}()
	return w
}
