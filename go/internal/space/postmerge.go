package space

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"
)

// The full suite after a merge (dev-speed post-merge): anfsd.post_merge maps a source, by its id
// (<org>/<label>: anfs/kernel, as source.updated's subject names it), to the argv anfsd
// runs in a scratch checkout of that source's main each time main moves (a merge anfsd landed, a
// pull that brought commits: source.updated), outside the land lock. The program is a path inside
// the checkout (packages/anfs/tests/all) or a program on anfsd's PATH; no templates. An invalid
// anfsd.post_merge is none, with the reason (PostMergeErr); the rules are not affected.

// parsePostMerge: {<org>/<label>: [argv...]}; sorted by source
func parsePostMerge(n *yaml.Node, env Env) (map[string][]string, error) {
	if n == nil {
		return nil, nil
	}
	if n.Kind != yaml.MappingNode {
		return nil, errors.New("anfsd.post_merge: is a map of a source to its suite's argv ({anfs/kernel: [packages/anfs/tests/all, --rerun]})")
	}
	out := map[string][]string{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		src, v := n.Content[i].Value, n.Content[i+1]
		if !IsSourceID(src) {
			return nil, fmt.Errorf("anfsd.post_merge: %q is not a source's id, <org>/<label> (anfs/kernel)", src)
		}
		if v.Kind != yaml.SequenceNode || len(v.Content) == 0 {
			return nil, fmt.Errorf("anfsd.post_merge.%s: an argv, a list of strings ([packages/anfs/tests/all])", src)
		}
		var argv []string
		for _, e := range v.Content {
			if e.Kind != yaml.ScalarNode || e.Value == "" {
				return nil, fmt.Errorf("anfsd.post_merge.%s: an argv, a list of non-empty strings", src)
			}
			if strings.Contains(e.Value, "{{") {
				return nil, fmt.Errorf("anfsd.post_merge.%s: %q: no templates here", src, e.Value)
			}
			argv = append(argv, e.Value)
		}
		prog := argv[0]
		switch {
		case !strings.Contains(prog, "/"):
			if err := env.lookPath(prog); err != nil {
				return nil, fmt.Errorf("anfsd.post_merge.%s: %s is not on anfsd's PATH", src, prog)
			}
		case filepath.IsAbs(prog) || filepath.Clean(prog) != prog || prog == ".." || strings.HasPrefix(prog, "../"):
			return nil, fmt.Errorf("anfsd.post_merge.%s: %s: a path inside the checkout (packages/anfs/tests/all), or a program on anfsd's PATH", src, prog)
		}
		out[src] = argv
	}
	return out, nil
}

// PostMergeSources are the sources anfsd.post_merge names, sorted.
func (s *Space) PostMergeSources() []string {
	out := make([]string, 0, len(s.PostMerge))
	for k := range s.PostMerge {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
