package kv

import "strings"

// Requests (anfs-1e99h Q7): what a tool asks of anfsd is a key in the tool's own bucket, named for
// the command that asks it and this host: <noun>.<verb>.<host>.<id> (session.create: a headless
// session for an event after all, agm session create --event; session.remove: one stopped, agm
// session remove). A request waits on the bus while anfsd is down and is acted on at its start.
// anfsd acts on each once and answers it with the same key in its own bucket (what it did); the
// asker removes its key once the answer is there, and anfsd its answer once the key is gone.
const (
	SessionCreate = "session.create."
	SessionRemove = "session.remove."
)

// RequestPrefix starts the keys of host's requests of a kind (SessionCreate, SessionRemove).
func RequestPrefix(kind, host string) string { return kind + host + "." }

// Pending is every request under prefix in a bucket but anfsd's own that anfsd has not answered
// (no key of the same name in Own), oldest key first (their ids are UUIDv7s or run ids, which sort
// by time).
func Pending(r Reader, prefix string) []Entry {
	answered := map[string]bool{}
	var asked []Entry
	for _, e := range r.Prefix(prefix) {
		if e.Bucket == Own {
			answered[e.Key] = true
			continue
		}
		asked = append(asked, e)
	}
	var out []Entry
	seen := map[string]bool{}
	for _, e := range asked {
		if answered[e.Key] || seen[e.Key] {
			continue
		}
		seen[e.Key] = true
		out = append(out, e)
	}
	return out
}

// Stale is anfsd's answers under prefix whose request is gone from every other bucket: the asker
// read them, so anfsd removes them.
func Stale(r Reader, prefix string) []string {
	asked := map[string]bool{}
	var answers []string
	for _, e := range r.Prefix(prefix) {
		if e.Bucket == Own {
			answers = append(answers, e.Key)
		} else {
			asked[e.Key] = true
		}
	}
	var out []string
	for _, k := range answers {
		if !asked[k] {
			out = append(out, k)
		}
	}
	return out
}

// RequestID is a request key's last token (the request's id, or the run's).
func RequestID(key string) string { return key[strings.LastIndexByte(key, '.')+1:] }
