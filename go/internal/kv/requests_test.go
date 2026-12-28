package kv

import (
	"sort"
	"strings"
	"testing"
)

// entries is a Reader over a list
type entries []Entry

func (es entries) Get(key string) []Entry {
	var out []Entry
	for _, e := range es {
		if e.Key == key {
			out = append(out, e)
		}
	}
	return out
}

func (es entries) Prefix(prefix string) []Entry {
	var out []Entry
	for _, e := range es {
		if strings.HasPrefix(e.Key, prefix) {
			out = append(out, e)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Bucket != out[j].Bucket {
			return out[i].Bucket < out[j].Bucket
		}
		return out[i].Key < out[j].Key
	})
	return out
}

// a request is pending until anfsd's own bucket answers it; another host's is not this one's; an
// answer whose request is gone is stale
func TestRequests(t *testing.T) {
	p := RequestPrefix(SessionCreate, "h")
	r := entries{
		{Bucket: "agm", Key: p + "02"}, {Bucket: "agm", Key: p + "01"}, {Bucket: "agm", Key: p + "03"},
		{Bucket: Own, Key: p + "02"}, {Bucket: Own, Key: p + "09"},
		{Bucket: "agm", Key: RequestPrefix(SessionCreate, "other") + "04"},
		{Bucket: "agm", Key: RequestPrefix(SessionRemove, "h") + "05"},
	}
	var got []string
	for _, e := range Pending(r, p) {
		got = append(got, RequestID(e.Key))
	}
	if strings.Join(got, " ") != "01 03" {
		t.Errorf("pending %v", got)
	}
	if s := Stale(r, p); len(s) != 1 || s[0] != p+"09" {
		t.Errorf("stale %v", s)
	}
}
