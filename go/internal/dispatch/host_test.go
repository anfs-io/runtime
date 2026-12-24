package dispatch

import (
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
)

// spec 0.50.0: a report created on another host (its host extension names it) starts nothing here,
// though the hub's stream holds it; this host's, and one with no host (before the host extension), do
func TestForeignHostStartsNothing(t *testing.T) {
	r := newRig(t, spaceYML)
	r.d.Host = "mini"
	line := func(host, subject string) []byte {
		l, _, err := cloudevent.Line(cloudevent.New{Scope: sid, Type: "report.created", Subject: subject, Actor: "shell:me", Host: host,
			Data: map[string]string{"to": "file", "package": "core/pcm", "title": "It broke"}}, r.now.Add(-time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	if ds, err := r.d.Handle(line("mbp2", "r-20261023-7")); err != nil || len(ds) != 0 {
		t.Errorf("another host's report: %v %s", err, actions(ds))
	}
	if ds, err := r.d.Handle(line("mini", "r-20261023-8")); err != nil || actions(ds) != "fix-core-report:submitted" {
		t.Errorf("this host's report: %v %s", err, actions(ds))
	}
	// matched (held: the space's one run is the one above)
	if ds, err := r.d.Handle(filed(t, r, "r-20261023-9", "shell:me", time.Minute)); err != nil || len(ds) != 1 {
		t.Errorf("a report with no host: %v %s", err, actions(ds))
	}
}
