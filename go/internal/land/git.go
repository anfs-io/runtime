package land

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/anfs-io/runtime/go/internal/supervise"
	"go.yaml.in/yaml/v3"
)

// What anfsd runs to land: fixed argv, no shell, its own environment (not a run's), git asking
// nobody, the toolkit's events written as anfsd.

// out runs argv in dir; stdout, and an error with stderr's last line
func (l *Lander) out(timeout time.Duration, dir string, argv ...string) (string, error) {
	var o, e bytes.Buffer
	err := l.exec(timeout, dir, &o, &e, argv...)
	if err != nil {
		msg := strings.TrimSpace(e.String())
		if i := strings.LastIndex(msg, "\n"); i >= 0 {
			msg = msg[i+1:]
		}
		if msg != "" {
			err = fmt.Errorf("%s: %s", strings.Join(argv, " "), msg)
		} else {
			err = fmt.Errorf("%s: %v", strings.Join(argv, " "), err)
		}
	}
	return o.String(), err
}

func (l *Lander) exec(timeout time.Duration, dir string, stdout, stderr *bytes.Buffer, argv ...string) error {
	env := l.env()
	prog, err := supervise.LookIn(getEnv(env, "PATH"), argv[0])
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	c := exec.CommandContext(ctx, prog, argv[1:]...)
	c.Args[0] = argv[0]
	c.Dir, c.Env, c.Stdout, c.Stderr = dir, env, stdout, stderr
	return c.Run()
}

// env: anfsd's own, git asking nobody, events as anfsd's, nothing of a run's or a job's
func (l *Lander) env() []string {
	src := l.Env
	if src == nil {
		src = os.Environ()
	}
	var env []string
	for _, kv := range src {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "ANFS_ACTOR", "ANFS_AS", "ANFS_RUN", "ANFS_EVENT", "ANFS_EVENT_SPOOL", "ANFS_WORK", "ANFS_WORK_SAID", "GIT_TERMINAL_PROMPT":
			continue
		}
		env = append(env, kv)
	}
	return append(env, "ANFS_ACTOR=anfsd", "GIT_TERMINAL_PROMPT=0")
}

func getEnv(env []string, k string) string {
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, k+"="); ok {
			return v
		}
	}
	return ""
}

func (l *Lander) git(dir string, args ...string) (string, error) {
	o, err := l.out(2*time.Minute, "", append([]string{"git", "-C", dir}, args...)...)
	return strings.TrimSpace(o), err
}

// rev is a ref's sha, "" when there is none
func (l *Lander) rev(origin, ref string) string {
	o, err := l.git(origin, "rev-parse", "-q", "--verify", ref+"^{commit}")
	if err != nil {
		return ""
	}
	return o
}

func (l *Lander) isAncestor(origin, a, b string) bool {
	_, err := l.git(origin, "merge-base", "--is-ancestor", a, b)
	return err == nil
}

// jobRepo is one repo of a job's .job.yml (agm work)
type jobRepo struct {
	Name   string `yaml:"name"`
	Origin string `yaml:"origin"`
	Base   string `yaml:"base"`
	Main   string `yaml:"main"`
}

// readJob: the job directory's .job.yml (agm work writes it: each repo's origin and main)
func readJob(dir string) (map[string]jobRepo, error) {
	b, err := os.ReadFile(filepath.Join(dir, ".job.yml"))
	if err != nil {
		return nil, fmt.Errorf("the job's .job.yml: %w", err)
	}
	var j struct {
		Repos []jobRepo `yaml:"repos"`
	}
	if err := yaml.Unmarshal(b, &j); err != nil {
		return nil, fmt.Errorf("the job's .job.yml: %v", err)
	}
	out := map[string]jobRepo{}
	for _, r := range j.Repos {
		if r.Main == "" {
			r.Main = "main"
		}
		out[r.Name] = r
	}
	return out, nil
}

// repoOf: what is to merge of one repo of a job: origin, main, base (main now), head (the job
// branch's tip in the origin), counts; commits.txt's and diffstat.txt's part
func (l *Lander) repoOf(job string, jr jobRepo) (Repo, string, string, error) {
	r := Repo{Name: jr.Name, Origin: jr.Origin, Main: jr.Main}
	if r.Origin == "" {
		return r, "", "", fmt.Errorf("%s: the job names no origin", jr.Name)
	}
	r.Head = l.rev(r.Origin, "refs/heads/"+job)
	if r.Head == "" {
		return r, "", "", fmt.Errorf("%s: no branch %s in %s", jr.Name, job, r.Origin)
	}
	r.Base = l.rev(r.Origin, "refs/heads/"+r.Main)
	if r.Base == "" {
		return r, "", "", fmt.Errorf("%s: no branch %s in %s", jr.Name, r.Main, r.Origin)
	}
	if n, err := l.git(r.Origin, "rev-list", "--count", r.Base+".."+r.Head); err == nil {
		fmt.Sscanf(n, "%d", &r.Commits)
	}
	files, _ := l.git(r.Origin, "diff", "--name-only", r.Base+"..."+r.Head)
	if files != "" {
		r.Files = len(strings.Split(files, "\n"))
	}
	r.Source = space.SourceID(l.Sources, r.Origin)
	log, _ := l.git(r.Origin, "log", "--oneline", "--no-decorate", r.Base+".."+r.Head)
	stat, _ := l.git(r.Origin, "diff", "--stat", r.Base+"..."+r.Head)
	return r, log, stat, nil
}

// changed: the paths base...head changes
func (l *Lander) changed(r Repo) []string {
	o, err := l.git(r.Origin, "diff", "--name-only", r.Base+"..."+r.Head)
	if err != nil || o == "" {
		return nil
	}
	return strings.Split(o, "\n")
}

var spaceYMLRE = regexp.MustCompile(`(^|/)space\.yml$`)

// spaceYMLChanges: each space.yml the merge changes, with the keys that change: a block's by its
// key in the block (anfsd.approvals, agm.coordinator), any other by itself (id, repositories)
func (l *Lander) spaceYMLChanges(r Repo, paths []string) []string {
	var out []string
	for _, p := range paths {
		if !spaceYMLRE.MatchString(p) {
			continue
		}
		before, _ := l.git(r.Origin, "show", r.Base+":"+p)
		after, _ := l.git(r.Origin, "show", r.Head+":"+p)
		keys := changedKeys(before, after)
		s := r.Name + ": " + p
		if len(keys) > 0 {
			s += " (" + strings.Join(keys, ", ") + ")"
		}
		out = append(out, s)
	}
	return out
}

// changedKeys: the keys (of every document) whose values differ, sorted. A top-level key whose
// value is a map on both sides (a block: anfsd:, agm:) is named by its keys that differ,
// <block>.<key>; a block added or removed, or one that is not a map, by itself.
func changedKeys(a, b string) []string {
	ka, kb := topKeys(a), topKeys(b)
	set := map[string]bool{}
	for k := range union(ka, kb) {
		va, oka := ka[k]
		vb, okb := kb[k]
		if oka && okb && nodeString(va) == nodeString(vb) {
			continue
		}
		if oka && okb && va.Kind == yaml.MappingNode && vb.Kind == yaml.MappingNode {
			sa, sb := mapKeys(va), mapKeys(vb)
			n := 0
			for sk := range union(sa, sb) {
				if nodeString(sa[sk]) != nodeString(sb[sk]) {
					set[k+"."+sk] = true
					n++
				}
			}
			if n > 0 {
				continue
			}
		}
		set[k] = true
	}
	var out []string
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func union(a, b map[string]*yaml.Node) map[string]bool {
	out := map[string]bool{}
	for k := range a {
		out[k] = true
	}
	for k := range b {
		out[k] = true
	}
	return out
}

// nodeString: a value as YAML, to compare ("" when absent)
func nodeString(n *yaml.Node) string {
	if n == nil {
		return ""
	}
	b, _ := yaml.Marshal(n)
	return string(b)
}

func mapKeys(n *yaml.Node) map[string]*yaml.Node {
	out := map[string]*yaml.Node{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		out[n.Content[i].Value] = n.Content[i+1]
	}
	return out
}

func topKeys(s string) map[string]*yaml.Node {
	out := map[string]*yaml.Node{}
	dec := yaml.NewDecoder(strings.NewReader(s))
	for {
		var d yaml.Node
		if err := dec.Decode(&d); err != nil {
			break
		}
		if len(d.Content) == 0 || d.Content[0].Kind != yaml.MappingNode {
			continue
		}
		for k, v := range mapKeys(d.Content[0]) {
			out[k] = v
		}
	}
	return out
}

// installs: what a merge needs after it, the tools' answers (each one's git diff BASE..HEAD):
// ppm's, the installed packages it changes (install: pkgs; by hand, gone: byHand), for a repo
// that is a source; pcm's, the running containers it changes (down and up, down: byHand). A tool
// that cannot answer is said by hand too. anfsd's own source (go/) is the runtime's AGENTS.md's.
func (l *Lander) installs(repos []Repo) (pkgs, byHand []string) {
	seen := map[string]bool{}
	for _, r := range repos {
		rng := r.Base + ".." + r.Head
		if r.Source != "" {
			var rows []struct {
				Package, Status string
				Note            *string
			}
			if err := l.gitDiff(&rows, "ppm", r.Origin, rng); err != nil {
				byHand = append(byHand, fmt.Sprintf("%s: what to install is unknown (%v): ppm git diff --repo %s %s, by hand", r.Name, err, r.Origin, rng))
			}
			for _, p := range rows {
				if seen[p.Package] {
					continue
				}
				seen[p.Package] = true
				note := ""
				if p.Note != nil {
					note = *p.Note
				}
				switch p.Status {
				case "install":
					pkgs = append(pkgs, p.Package)
				case "by hand":
					byHand = append(byHand, fmt.Sprintf("ppm install %s -y (%s: by hand)", p.Package, note))
				case "gone":
					byHand = append(byHand, fmt.Sprintf("%s: %s is gone (%s): ppm remove %s, by hand", r.Name, p.Package, note, p.Package))
				}
			}
		}
		var rows []struct{ Container, Status, Note string }
		if err := l.gitDiff(&rows, "pcm", r.Origin, rng); err != nil {
			byHand = append(byHand, fmt.Sprintf("%s: the containers to restart are unknown (%v): pcm git diff --repo %s %s, by hand", r.Name, err, r.Origin, rng))
		}
		for _, c := range rows {
			if seen[r.Name+"/containers/"+c.Container] {
				continue
			}
			seen[r.Name+"/containers/"+c.Container] = true
			byHand = append(byHand, fmt.Sprintf("%s: containers/%s: %s, by hand", r.Name, c.Container, c.Note))
		}
	}
	sort.Strings(pkgs)
	return pkgs, byHand
}

// gitDiff: a tool's git diff of a range in a repository, its --json rows into v
func (l *Lander) gitDiff(v any, tool, dir, rng string) error {
	o, err := l.out(2*time.Minute, "", tool, "git", "diff", "--json", "--repo", dir, rng)
	if err != nil {
		return err
	}
	if err := json.Unmarshal([]byte(o), v); err != nil {
		return fmt.Errorf("%s git diff: %v", tool, err)
	}
	return nil
}

// remoteOf: the push remote of an origin: "origin <main>" when it has a remote named origin
func (l *Lander) remoteOf(r Repo) string {
	if _, err := l.git(r.Origin, "remote", "get-url", "origin"); err != nil {
		return ""
	}
	return "origin " + r.Main
}
