package land

import (
	"bytes"
	"context"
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
		case "ANFS_ACTOR", "ANFS_AS", "ANFS_RUN", "ANFS_EVENT", "ANFS_EVENTS_SPOOL", "ANFS_WORK", "ANFS_WORK_SAID", "GIT_TERMINAL_PROMPT":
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

// jobRepo is one repo of a job's .job.yml (anfs work)
type jobRepo struct {
	Name   string `yaml:"name"`
	Origin string `yaml:"origin"`
	Base   string `yaml:"base"`
	Main   string `yaml:"main"`
}

// readJob: the job directory's .job.yml (anfs work writes it: each repo's origin and main)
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

// spaceYMLChanges: each space.yml the merge changes, with its top-level keys that change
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

// changedKeys: the top-level keys (of every document) whose values differ
func changedKeys(a, b string) []string {
	ka, kb := topKeys(a), topKeys(b)
	set := map[string]bool{}
	for k, v := range ka {
		if kb[k] != v {
			set[k] = true
		}
	}
	for k := range kb {
		if _, ok := ka[k]; !ok {
			set[k] = true
		}
	}
	var out []string
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func topKeys(s string) map[string]string {
	out := map[string]string{}
	dec := yaml.NewDecoder(strings.NewReader(s))
	for {
		var d yaml.Node
		if err := dec.Decode(&d); err != nil {
			break
		}
		if len(d.Content) == 0 || d.Content[0].Kind != yaml.MappingNode {
			continue
		}
		c := d.Content[0].Content
		for i := 0; i+1 < len(c); i += 2 {
			b, _ := yaml.Marshal(c[i+1])
			out[c[i].Value] = string(b)
		}
	}
	return out
}

// installs: of a merge's repos, the installed packages whose packages/<name>/ it changes (ppm's
// trackers: <installed>/<org>/<name>.yml, the package <org>/<name>), and what it changes that anfsd does not install
func (l *Lander) installs(repos []Repo) (pkgs, byHand []string) {
	seen := map[string]bool{}
	for _, r := range repos {
		paths := l.changed(r)
		for _, p := range paths {
			parts := strings.SplitN(p, "/", 3)
			if len(parts) < 3 {
				continue
			}
			switch parts[0] {
			case "packages":
				name := parts[1]
				if r.Source == "" {
					continue
				}
				// a package's id is its organisation's: anfs/kernel's packages/pcm is anfs/pcm
				org, _, _ := strings.Cut(r.Source, "/")
				key := org + "/" + name
				if seen[key] {
					continue
				}
				seen[key] = true
				if _, err := os.Stat(filepath.Join(l.PpmInstalled, org, name+".yml")); err != nil {
					continue
				}
				if name == "anfsd" || name == "nats" {
					// installing either restarts the bus under anfsd itself
					byHand = append(byHand, fmt.Sprintf("ppm install %s -y (it restarts %s under anfsd: by hand)", key, name))
					continue
				}
				pkgs = append(pkgs, key)
			case "containers":
				key := "containers/" + parts[1]
				if seen[r.Name+"/"+key] {
					continue
				}
				seen[r.Name+"/"+key] = true
				byHand = append(byHand, fmt.Sprintf("%s: %s changed: pcm down %s && pcm up %s, by hand", r.Name, key, parts[1], parts[1]))
			case "go":
				if seen[r.Name+"/anfsd"] {
					continue
				}
				if _, err := l.git(r.Origin, "cat-file", "-e", r.Head+":go/cmd/anfsd"); err == nil {
					seen[r.Name+"/anfsd"] = true
					byHand = append(byHand, r.Name+": anfsd's source changed: rebuild anfsd and restart it (anfs bus restart anfsd), by hand")
				}
			}
		}
	}
	sort.Strings(pkgs)
	return pkgs, byHand
}

// remoteOf: the push remote of an origin: "origin <main>" when it has a remote named origin
func (l *Lander) remoteOf(r Repo) string {
	if _, err := l.git(r.Origin, "remote", "get-url", "origin"); err != nil {
		return ""
	}
	return "origin " + r.Main
}
