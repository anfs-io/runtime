package kv

// The pause (anfs-1e99h Q3): dispatch's kill switch is current state on the bus, never a file. A
// key PauseKey in an owner's bucket: agm's (agm dispatch pause and agm dispatch resume, the person's), anfsd's own
// (the breaker; an older anfsd's flag file moved by anfsd migrate). Each value is a Pause; the
// newest by its since is what holds, a pause winning a tie.
//
// Fail closed: dispatch runs only when the view is Ready and the newest pause there says it is
// not paused. NATS away, a bucket unread, no pause key anywhere, or one that cannot be read: paused.

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"time"
)

// PauseKey is the pause's key, in any owner's bucket.
const PauseKey = "dispatch.pause"

// Pause is a pause key's value: {"paused":true,"since":"2026-12-24T01:02:03Z","by":"shell:t","reason":"..."}.
type Pause struct {
	Paused bool   `json:"paused"`
	Since  string `json:"since"`
	By     string `json:"by"`
	Reason string `json:"reason,omitempty"`
}

// Line is the pause as one line: since <time> by <who>: <why> (the flag file's form).
func (p Pause) Line() string {
	r := p.Reason
	if r == "" {
		r = "paused"
	}
	return fmt.Sprintf("since %s by %s: %s", p.Since, p.By, r)
}

// ParsePause reads a pause key's value; its since must be a time (RFC 3339).
func ParsePause(b []byte) (Pause, time.Time, error) {
	var p Pause
	if err := json.Unmarshal(b, &p); err != nil {
		return p, time.Time{}, err
	}
	t, err := time.Parse(time.RFC3339, p.Since)
	if err != nil {
		return p, time.Time{}, fmt.Errorf("since is no time: %q", p.Since)
	}
	if p.By == "" {
		return p, t, fmt.Errorf("by is empty")
	}
	return p, t, nil
}

// Newest is the pause that holds of these entries (the newest by since, a pause winning a tie)
// and its bucket; an entry that cannot be read is an error naming its bucket.
func Newest(es []Entry) (Pause, string, error) {
	var best Pause
	var bestT time.Time
	bucket := ""
	for _, e := range es {
		p, t, err := ParsePause(e.Value)
		if err != nil {
			return Pause{}, e.Bucket, fmt.Errorf("%s's %s cannot be read: %v", e.Bucket, PauseKey, err)
		}
		if bucket == "" || t.After(bestT) || (t.Equal(bestT) && p.Paused && !best.Paused) {
			best, bestT, bucket = p, t, e.Bucket
		}
	}
	return best, bucket, nil
}

// Paused is "" while dispatch may run, else why it may not: the pause's line, or why the state
// cannot be read (fail closed).
func (v *View) Paused() string {
	if ok, why := v.Ready(); !ok {
		return "the bus's state cannot be read (" + why + "): dispatch fails closed"
	}
	es := v.Get(PauseKey)
	if len(es) == 0 {
		return "no " + PauseKey + " on the bus: dispatch fails closed until agm dispatch resume"
	}
	p, _, err := Newest(es)
	if err != nil {
		return err.Error() + ": dispatch fails closed"
	}
	if p.Paused {
		return p.Line()
	}
	return ""
}

// Pause writes a pause into anfsd's own bucket (the breaker): since now, by by, why.
func (v *View) Pause(by, why string) error {
	return PutPause(context.Background(), v, Pause{Paused: true, Since: Now(), By: by, Reason: why})
}

// putter is what PutPause writes through: a View, or anfsd migrate's connection
type putter interface {
	Put(ctx context.Context, key string, value []byte) error
}

// PutPause writes p as anfsd's own pause.
func PutPause(ctx context.Context, w putter, p Pause) error {
	b, err := json.Marshal(p)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return w.Put(ctx, PauseKey, b)
}

// Now is the time a pause is stamped with (UTC, seconds: agm's too).
func Now() string { return time.Now().UTC().Format("2006-01-02T15:04:05Z") }

var flagLine = regexp.MustCompile(`^since (\S+) by (\S+): (.*)$`)

// FromFlag is the pause an older anfsd's flag file says (its first line: since <time> by <who>:
// <why>); a line of another form is the reason, since now, by anfsd migrate.
func FromFlag(line string) Pause {
	if m := flagLine.FindStringSubmatch(line); m != nil {
		if _, err := time.Parse(time.RFC3339, m[1]); err == nil {
			return Pause{Paused: true, Since: m[1], By: m[2], Reason: m[3]}
		}
	}
	if line == "" {
		line = "paused"
	}
	return Pause{Paused: true, Since: Now(), By: "anfsd-migrate", Reason: line}
}
