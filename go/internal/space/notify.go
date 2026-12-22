package space

import (
	"errors"
	"fmt"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"go.yaml.in/yaml/v3"
)

// Notifications (anfs-hgiui decisions 8 and 12): a rules: entry with notify: and no wake: is an
// event the person is told of, through anfs notify on the host that delivers (anfsd's notify
// sink; the hub, for its leaves' events too). None is on by default: a space turns on what it
// wants.
//
//	rules:
//	  - {on: approval.requested, notify: person}
//	  - {name: kernel-reports, on: {type: report.created, data: {package: "anfs/*"}}, notify: person}
//
// on: is a wake: rule's (a glob on the short type, subject:, data:, space:), and may name anfsd's
// own run.* (run.failed is worth telling). notify: is person, the only one for now; name: is
// optional (rules[<i>]); enabled: false keeps it, off. A rule that is not valid is a warning of
// the space (Warnings) and tells no one.

// Person is notify:'s one value.
const Person = "person"

// NotifyRule is one notify: rule.
type NotifyRule struct {
	Name    string
	Enabled bool
	On      On
	Space   *Space
}

type rawNotify struct {
	Name    string    `yaml:"name"`
	Enabled *bool     `yaml:"enabled"`
	On      yaml.Node `yaml:"on"`
	Notify  string    `yaml:"notify"`
}

// rule is the wake: rule's matching, for the same on:
func (n *NotifyRule) rule() *Rule { return &Rule{On: n.On, Space: n.Space} }

// Matches says whether the event is one the rule tells the person of (Rule.Matches).
func (n *NotifyRule) Matches(e cloudevent.Event, spacePath string) bool {
	return n.rule().Matches(e, spacePath)
}

// FilterSubject is the NATS subject the rule needs (Rule.FilterSubject).
func (n *NotifyRule) FilterSubject() string { return n.rule().FilterSubject() }

func (s *Space) parseNotifyRule(n *yaml.Node, i int) {
	name := fmt.Sprintf("rules[%d]", i)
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
		on, err := parseOn(&raw.On, "rules", false)
		if err != nil {
			return err
		}
		r := &NotifyRule{Name: name, Enabled: raw.Enabled == nil || *raw.Enabled, On: on, Space: s}
		for _, o := range s.NotifyRules {
			if o.Name == r.Name {
				return fmt.Errorf("rule %s is named twice in this space", r.Name)
			}
		}
		if s.Err != nil {
			return s.Err
		}
		if r.Enabled {
			s.NotifyRules = append(s.NotifyRules, r)
		}
		return nil
	}()
	if err != nil {
		s.Warnings = append(s.Warnings, fmt.Sprintf("%s: %v (it notifies no one)", name, err))
	}
}

// errOldNotify is the top-level notify: list before anfs-hgiui, not read
var errOldNotify = errors.New("notify: is not read: a notification is a rule, rules: - {on: <event type>, notify: person}")
