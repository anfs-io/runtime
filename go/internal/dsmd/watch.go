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
// (HEAD, refs/heads, packed-refs), gathered for Debounce, then a refresh (dsm index, the snapshot
// loaded again). A lost event (inotify's overflow, an error of the watcher) rescans the store: it
// answers "not loaded" until the rescan is done. The reconcile (Store.run) catches what no event
// told of.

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
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-fw.Events:
				if !ok {
					return
				}
				name := ev.Name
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
					first = name
				}
				if timer == nil {
					timer = time.NewTimer(s.eng.Debounce)
				} else {
					timer.Reset(s.eng.Debounce)
				}
				fire = timer.C
			case <-fire:
				fire = nil
				rel, _ := filepath.Rel(src, first)
				s.Refresh("file events: " + rel)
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
