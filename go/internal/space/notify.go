package space

import (
	"fmt"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"go.yaml.in/yaml/v3"
)

// Notifications (anfs-hgiui decisions 8 and 12; anfs-gptfs Q33 b): anfsd.routes are the notify
// routes, anfsd's own: an entry is an event the person is told of, through anfs notification send on the host
// that delivers (anfsd's notify sink; the hub, for its leaves' events too). None is on by default:
// a space turns on what it wants. A route that wakes the coordinator is agm's (agm.routes).
//
//	anfsd:
//	  routes:
//	    - {on: approval.requested, notify: person}
//	    - {name: kernel-failures, on: {type: tests.failed, subject: "anfs/kernel"}, notify: person}
//
// on: is a wake: rule's (a glob on the short type, subject:, data:, space:), and may name anfsd's
// own run.* (run.failed is worth telling). notify: is person, the only one for now; name: is
// optional (routes[<i>]); enabled: false keeps it, off. A rule that is not valid is a warning of
// the space (Warnings) and tells no one. Every entry is in NotifyRoutes with its status (ok,
// disabled, invalid and why: anfs bus route list); the enabled and valid in NotifyRules.

// Person is notify:'s one value.
const Person = "person"

// NotifyRule is one notify: rule.
type NotifyRule struct {
	Name    string
	Enabled bool
	On      On
	Space   *Space
	// Status is ok, disabled or invalid (Reason why)
	Status string
	Reason string
}

type rawNotify struct {
	Name    string    `yaml:"name"`
	Enabled *bool     `yaml:"enabled"`
	On      yaml.Node `yaml:"on"`
	Notify  string    `yaml:"notify"`
}

// rule is the wake: rule's matching, for the same on:
func (n *NotifyRule) rule() *Route { return &Route{On: n.On, Space: n.Space} }

// Matches says whether the event is one the rule tells the person of (Rule.Matches).
func (n *NotifyRule) Matches(e cloudevent.Event, spacePath string) bool {
	return n.rule().Matches(e, spacePath)
}

// FilterSubject is the NATS subject the rule needs (Rule.FilterSubject).
func (n *NotifyRule) FilterSubject() string { return n.rule().FilterSubject() }

// parseNotifyRoutes reads anfsd.routes: each a notify route; one that wakes the coordinator is
// agm's now (agm.routes, anfs-gptfs Q33 b), refused and shown among the space's routes as invalid
func (s *Space) parseNotifyRoutes(n *yaml.Node) {
	if n == nil {
		return
	}
	if n.Kind != yaml.SequenceNode {
		s.Warnings = append(s.Warnings, "anfsd.routes: is a list of notify routes (it notifies no one)")
		return
	}
	for i, e := range n.Content {
		if notifyRule(e) {
			s.parseNotifyRule(e, i)
			continue
		}
		name, ok := nameOf(e)
		if !ok {
			name = fmt.Sprintf("anfsd.routes[%d]", i)
		}
		s.Routes = append(s.Routes, &Route{Name: name, Space: s, Enabled: true, Status: StatusInvalid,
			Reason: "anfsd.routes are the notify routes: a route that wakes the coordinator is agm.routes now (move it there: agm route list reads it)"})
	}
}

// nameOf: a route's name:, when it has one
func nameOf(n *yaml.Node) (string, bool) {
	if n.Kind != yaml.MappingNode {
		return "", false
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == "name" && n.Content[i+1].Kind == yaml.ScalarNode && n.Content[i+1].Value != "" {
			return n.Content[i+1].Value, true
		}
	}
	return "", false
}

func (s *Space) parseNotifyRule(n *yaml.Node, i int) {
	name := fmt.Sprintf("routes[%d]", i)
	var r *NotifyRule
	err := func() error {
		var raw rawNotify
		if err := strictDecode(n, &raw); err != nil {
			return err
		}
		if raw.Name != "" {
			if !ruleNameRE.MatchString(raw.Name) {
				return fmt.Errorf("name %q: a-z, 0-9 and -", raw.Name)
			}
			name = raw.Name
		}
		if raw.Notify != Person {
			return fmt.Errorf("notify: %q is person (the only one for now)", raw.Notify)
		}
		on, err := parseOn(&raw.On, false)
		if err != nil {
			return err
		}
		r = &NotifyRule{Name: name, Enabled: raw.Enabled == nil || *raw.Enabled, On: on, Space: s, Status: StatusOK}
		for _, o := range s.NotifyRoutes {
			if o.Name == r.Name {
				return fmt.Errorf("rule %s is named twice in this space", r.Name)
			}
		}
		if s.Err != nil {
			return s.Err
		}
		if r.Enabled {
			s.NotifyRules = append(s.NotifyRules, r)
		} else {
			r.Status = StatusDisabled
		}
		return nil
	}()
	if err != nil {
		s.Warnings = append(s.Warnings, fmt.Sprintf("%s: %v (it notifies no one)", name, err))
		if r == nil {
			r = &NotifyRule{Name: name, Space: s}
		}
		r.Status, r.Reason = StatusInvalid, err.Error()
	}
	s.NotifyRoutes = append(s.NotifyRoutes, r)
}
