package space

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"go.yaml.in/yaml/v3"
)

// Notifications (agents/06c): notify: is the list of event types anfsd's notify sink pops an OS
// notification for, approval.requested (to the person) and run.resolved by default; notify: [] is none. Types, not
// globs: each is a subject of the sink's consumer.

// DefaultNotify is what a space without notify: (or with an invalid one) gets: what waits on the
// person, and the notices of runs anfsd resolved by itself (run.resolved, agents/04 outcomes).
func DefaultNotify() []string { return []string{"approval.requested", "run.resolved"} }

var notifyTypeRE = regexp.MustCompile(`^io\.[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+$`)

func parseNotify(n *yaml.Node) ([]string, error) {
	if n == nil {
		return DefaultNotify(), nil
	}
	if n.Kind != yaml.SequenceNode {
		return DefaultNotify(), errors.New("notify: is a list of event types ([] for none)")
	}
	out := []string{}
	seen := map[string]bool{}
	for i, e := range n.Content {
		if e.Kind != yaml.ScalarNode || !notifyTypeRE.MatchString(cloudevent.FullType(e.Value)) {
			return DefaultNotify(), fmt.Errorf("notify[%d]: %q is not an event type (approval.requested, cnfs.x.y; no globs)", i, e.Value)
		}
		t := cloudevent.NormalShort(e.Value)
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out, nil
}
