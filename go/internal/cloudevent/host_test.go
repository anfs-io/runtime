package cloudevent

import (
	"strings"
	"testing"
	"time"
)

func TestHostName(t *testing.T) {
	for raw, want := range map[string]string{
		"mbp2": "mbp2", "Roberts-MacBook-Pro.local": "roberts-macbook-pro", " MINI ": "mini",
		"my_host": "my-host", "-x-": "x", "...": "", "": "", strings.Repeat("a", 70): strings.Repeat("a", 63),
	} {
		if got := HostName(raw); got != want {
			t.Errorf("HostName(%q) = %q, want %q", raw, got, want)
		}
	}
}

// Line writes host after spacepath (the canonical order), from New.Host or LocalHost; Parse reads
// it; a bad one is refused (host.form); Foreign is another host's
func TestLineHost(t *testing.T) {
	defer func(h string) { LocalHost = h }(LocalHost)
	LocalHost = "mini"
	at := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	l, ev, err := Line(New{Scope: "tkj76y3nfx", Type: "report.created", Subject: "r-1", Actor: "shell:rob", SpacePath: "anfs-dev"}, at)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Host != "mini" || !strings.Contains(string(l), `"spacepath":"anfs-dev","host":"mini","anfsv":1`) || Noncanonical(l) {
		t.Errorf("%s", l)
	}
	if _, ev, _ = Line(New{Type: "source.updated", Actor: "anfsd", Host: "mbp2"}, at); ev.Host != "mbp2" {
		t.Errorf("New.Host: %q", ev.Host)
	}
	LocalHost = ""
	if l, ev, _ = Line(New{Type: "source.updated", Actor: "anfsd"}, at); ev.Host != "" || strings.Contains(string(l), "host\":") {
		t.Errorf("no host: %s", l)
	}
	if _, _, err := Line(New{Type: "source.updated", Actor: "anfsd", Host: "MBP2"}, at); err == nil {
		t.Error("an upper-case host written")
	}
	bad := strings.Replace(string(l), `"anfsv":1`, `"host":"a.b","anfsv":1`, 1)
	if _, err := Parse([]byte(bad)); Rule(err) != "host.form" {
		t.Errorf("host a.b: %v", err)
	}
	for _, c := range []struct {
		ev, here string
		foreign  bool
	}{{"mbp2", "mini", true}, {"mini", "mini", false}, {"", "mini", false}, {"mbp2", "", false}} {
		if got := (Event{Host: c.ev}).Foreign(c.here); got != c.foreign {
			t.Errorf("event %q here %q: foreign %v", c.ev, c.here, got)
		}
	}
}
