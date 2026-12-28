package land

import (
	"fmt"
	"strings"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
	"github.com/anfs-io/runtime/go/internal/space"
	"github.com/nats-io/nats.go/jetstream"
)

// The inbox on the bus (anfs-1e99h): agm message answer writes message.answered (an approval's
// approve or refuse, an unhandled run's dismiss) and agm message send --ask writes message.sent of
// kind approval, each into the event log; anfsd ships them and its durable consumer anfsd-inbox
// gives them to HandleLine. A line is acted on only when it is this host's, no run wrote it (no
// actorrun: anfsd stamps a run's lines), its actor is not a claim (no actorclaimed) and is not
// anfsd. What is refused is logged, never acted on.

// InboxConsumer is the inbox's durable consumer.
const InboxConsumer = "anfsd-inbox"

// The types the inbox takes.
const (
	TypeAnswered = "io.anfs.message.answered"
	TypeSent     = "io.anfs.message.sent"
)

// InboxConfig is the inbox consumer's configuration: every scope's message.answered and
// message.sent (a note's too: HandleLine leaves what is not the inbox's).
func InboxConfig() jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:        InboxConsumer,
		Description:    "anfsd's inbox: answers and asks from agm message",
		FilterSubjects: []string{"anfs.*.anfs.message.answered", "anfs.*.anfs.message.sent"},
		DeliverPolicy:  jetstream.DeliverNewPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        2 * time.Minute,
		MaxAckPending:  16,
	}
}

// HandleLine acts on one event of the inbox's subjects. An error is a line that is not an event;
// what is not the inbox's, or is refused, is nil (refusals logged).
func (l *Lander) HandleLine(line []byte) error {
	ev, err := cloudevent.Parse(line)
	if err != nil {
		return err
	}
	if ev.Foreign(l.Host) {
		return nil
	}
	kind := ev.Data["kind"]
	switch {
	case ev.Type == TypeAnswered && (kind == "approval" || kind == "unhandled"):
	case ev.Type == TypeSent && kind == "approval":
	default:
		return nil // a note's or a report's: agm's own
	}
	if why := untrusted(ev); why != "" {
		l.logf("inbox: %s %s refused: %s", ev.Short(), ev.Subject, why)
		return nil
	}
	if ev.Type == TypeSent {
		l.ask(ev)
		return nil
	}
	ans := &Answer{Verb: ev.Data["verb"], Actor: ev.Actor, Via: ev.Data["via"], Reason: ev.Data["reason"],
		Through: ev.Data["through"], Terminal: ev.Data["terminal"] == "true", At: ev.Time, Event: ev.ID}
	if kind == "unhandled" {
		err = l.Dismiss(ev.Subject, ans)
	} else {
		err = l.Answer(ev.Subject, ans)
	}
	if err != nil {
		l.logf("inbox: %s of %s by %s refused: %v", ans.Verb, ev.Subject, ans.Actor, err)
	}
	return nil
}

// untrusted: why a line may not answer or ask, or ""
func untrusted(ev cloudevent.Event) string {
	switch {
	case ev.ActorRun != "":
		return "run " + ev.ActorRun + " wrote it: a run cannot answer"
	case ev.ActorClaimed != "":
		return "its actor " + ev.ActorClaimed + " is a claim"
	case ev.Actor == actorAnfsd || !cloudevent.ValidActor(ev.Actor):
		return fmt.Sprintf("actor %q: <kind>[:<name>], not anfsd", ev.Actor)
	case !cloudevent.ValidID(ev.Subject):
		return "its subject is not an id (a UUIDv7)"
	}
	return ""
}

// ask: an approval asked for a job worked in by hand, its id the event's subject (agm's), in the
// space it was asked from (the event's scope). One that cannot be asked is approval.failed
// (reason invalid), so the asker hears why.
func (l *Lander) ask(ev cloudevent.Event) {
	if _, err := l.Store.Load(ev.Subject); err == nil {
		return // asked already (the line delivered again)
	}
	repos := strings.Fields(ev.Data["repos"])
	step, job := ev.Data["step"], ev.Data["job"]
	sid, spath := ev.Scope, ev.SpacePath
	if step != space.StepMerge && step != space.StepInstall && step != space.StepPush {
		l.askFailed(ev, fmt.Sprintf("%q: merge, install or push", step))
		return
	}
	a, err := l.RequestManual(ev.Subject, step, job, ev.Data["job_dir"], repos, ev.Actor, sid, spath)
	if err != nil {
		l.askFailed(ev, err.Error())
		return
	}
	l.Summary.Poke()
	l.logf("inbox: %s of %s asked by %s: approval %s", a.Step, a.Job, ev.Actor, a.ID)
}

func (l *Lander) askFailed(ev cloudevent.Event, why string) {
	l.logf("inbox: the ask %s by %s refused: %s", ev.Subject, ev.Actor, why)
	l.emitEvent(ev.Scope, ev.SpacePath, "approval.failed", ev.Subject, nil, map[string]string{
		"step": ev.Data["step"], "job": ev.Data["job"], "reason": "invalid", "detail": why})
}
