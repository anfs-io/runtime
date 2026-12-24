package space

import (
	"errors"
	"fmt"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Landing (agents/04): a rule's land: is the steps that follow a run that ends with commits, in
// this order; anfsd.approvals says who answers each (person, the default, or auto: anfsd itself, on
// the record). What the file says is not what is in force: anfsd keeps the policy the person last
// accepted (internal/land), and a change in the file is itself an approval only a person at a
// terminal gives.
const (
	StepMerge   = "merge"
	StepInstall = "install"
	StepPush    = "push"
	// StepPolicy is the approval of a change to a space's anfsd.approvals (never in land:)
	StepPolicy = "policy"
)

// Steps are land:'s steps, in the order they follow a run.
var Steps = []string{StepMerge, StepInstall, StepPush}

// Who answers a step.
const (
	PolicyPerson = "person"
	PolicyAuto   = "auto"
)

// Approvals is anfsd.approvals with every step set: step -> person|auto.
type Approvals map[string]string

// DefaultApprovals is all person: what a space without anfsd.approvals (or with an invalid one) has,
// and what anfsd accepts for a space it sees for the first time.
func DefaultApprovals() Approvals {
	a := Approvals{}
	for _, s := range Steps {
		a[s] = PolicyPerson
	}
	return a
}

// String is the canonical form, the steps in order: merge=person,install=person,push=person.
func (a Approvals) String() string {
	parts := make([]string, 0, len(Steps))
	for _, s := range Steps {
		v := a[s]
		if v == "" {
			v = PolicyPerson
		}
		parts = append(parts, s+"="+v)
	}
	return strings.Join(parts, ",")
}

// Tightens: a is b or stricter, no step auto that b has person (a step unset is person). A
// policy only tightened needs no consent (anfs-30w1u): anfsd puts it in force without asking.
func (a Approvals) Tightens(b Approvals) bool {
	for _, s := range Steps {
		if a[s] == PolicyAuto && b[s] != PolicyAuto {
			return false
		}
	}
	return true
}

// ParseApprovals reads the canonical form back (a policy file's values).
func ParseApprovals(s string) (Approvals, error) {
	a := DefaultApprovals()
	for _, kv := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || !isStep(k) || (v != PolicyPerson && v != PolicyAuto) {
			return DefaultApprovals(), fmt.Errorf("approvals %q: step=person|auto, comma-separated", s)
		}
		a[k] = v
	}
	return a, nil
}

func isStep(s string) bool {
	for _, x := range Steps {
		if x == s {
			return true
		}
	}
	return false
}

func stepIndex(s string) int {
	for i, x := range Steps {
		if x == s {
			return i
		}
	}
	return -1
}

// parseApprovals: a map of steps to person|auto; anything else makes it invalid (all person)
func parseApprovals(n *yaml.Node) (Approvals, error) {
	a := DefaultApprovals()
	if n == nil {
		return a, nil
	}
	if n.Kind != yaml.MappingNode {
		return DefaultApprovals(), errors.New("anfsd.approvals: is a map of steps (merge, install, push) to person or auto")
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i].Value, n.Content[i+1]
		if !isStep(k) {
			return DefaultApprovals(), fmt.Errorf("anfsd.approvals: %q is not a step (merge, install, push)", k)
		}
		if v.Kind != yaml.ScalarNode || (v.Value != PolicyPerson && v.Value != PolicyAuto) {
			return DefaultApprovals(), fmt.Errorf("anfsd.approvals.%s: %q is person or auto", k, v.Value)
		}
		a[k] = v.Value
	}
	return a, nil
}

// checkLand: steps of Steps, merge first, each once, in Steps' order; a job to land; verify:
// required (the check anfsd runs before it asks), and only with land:
func checkLand(r *Route, land, verify []string, env Env) error {
	if len(land) == 0 {
		if len(verify) > 0 {
			return errors.New("verify: is land:'s check: a rule without land: has none")
		}
		return nil
	}
	last := -1
	for _, s := range land {
		i := stepIndex(s)
		switch {
		case i < 0:
			return fmt.Errorf("land: %q is not a step (merge, install, push)", s)
		case i <= last:
			return fmt.Errorf("land: %s is named twice or out of order (merge, install, push)", s)
		}
		last = i
	}
	if land[0] != StepMerge {
		return fmt.Errorf("land: starts with merge (%s follows a merge)", land[0])
	}
	if r.Job == nil {
		return errors.New("land: needs a job (with job: none there is nothing to merge)")
	}
	if len(verify) == 0 || strings.TrimSpace(verify[0]) == "" {
		return errors.New("land: needs verify: (the check anfsd runs in the job before it asks, e.g. [anfs, work, run, \"{{job}}\", kernel, --, packages/anfs/tests/all])")
	}
	for _, a := range verify {
		if err := checkTemplate(a, "verify", true); err != nil {
			return err
		}
	}
	if strings.Contains(verify[0], "{{") {
		return errors.New("verify: its program is not a template")
	}
	if !strings.HasPrefix(verify[0], "/") {
		if err := env.lookPath(verify[0]); err != nil {
			return fmt.Errorf("verify: %s is not on anfsd's PATH", verify[0])
		}
	}
	r.Land, r.Verify = append([]string(nil), land...), append([]string(nil), verify...)
	return nil
}
