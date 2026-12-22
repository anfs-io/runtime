package hooks

import (
	"bufio"
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
)

// GlitchTip 6.2.0's general webhook, as apps/alerts/webhooks.py builds it (a ProjectAlert with
// tags_to_add [trace_id])
const glitchTipBody = `{"text":"GlitchTip Alert","attachments":[{"title":"Anfs::TelemetryTestError: A test error","title_link":"http://localhost:8000/anfs/issues/7","text":"app.rb in test_error!","image_url":null,"color":"#e52b50","fields":[{"title":"Project","value":"anfs-ui","short":true},{"title":"Environment","value":"local","short":true},{"title":"Release","value":"anfs-ui@0.51.0-dev.4","short":false},{"title":"Trace_id","value":"0b058ff3b04f70f79087e01c1e1c349f","short":false}],"mrkdown_in":["text"]}]}`

// Grafana 11's webhook contact point (one alert of a rule on the spanmetrics)
const grafanaBody = `{"receiver":"anfs","status":"firing","alerts":[{"status":"firing","labels":{"alertname":"anfs-ui slow route","service_name":"anfs-ui","url_path":"/admin/telemetry/test-slow","grafana_folder":"anfs"},"annotations":{"summary":"p95 over 1 s"},"startsAt":"2026-12-22T10:00:00Z","endsAt":"0001-01-01T00:00:00Z","generatorURL":"http://localhost:8080/alerting/grafana/anfs-slow/view","fingerprint":"a1b2c3d4e5f60718","valueString":"[ var='p95' value=2.04 ]"}],"groupLabels":{},"commonLabels":{},"externalURL":"http://localhost:8080/"}`

func spooled(t *testing.T, events string) []cloudevent.Event {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(events, "machine", "*.jsonl"))
	var out []cloudevent.Event
	for _, f := range files {
		b, _ := os.ReadFile(f)
		sc := bufio.NewScanner(bytes.NewReader(b))
		for sc.Scan() {
			e, err := cloudevent.Parse(sc.Bytes())
			if err != nil {
				t.Fatalf("an invalid line: %v: %s", err, sc.Text())
			}
			out = append(out, e)
		}
	}
	return out
}

func receiver(t *testing.T) (*Receiver, string) {
	dir := t.TempDir()
	r := &Receiver{Events: filepath.Join(dir, "events"), State: filepath.Join(dir, "state", "hooks")}
	tok, err := Token(r.State)
	if err != nil {
		t.Fatal(err)
	}
	return r, tok
}

func post(r *Receiver, path, body string) int {
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
	return w.Code
}

func TestGlitchTipIssueIsErrorCreated(t *testing.T) {
	r, tok := receiver(t)
	if c := post(r, "/hooks/glitchtip/"+tok, glitchTipBody); c != http.StatusAccepted {
		t.Fatalf("code %d", c)
	}
	evs := spooled(t, r.Events)
	if len(evs) != 1 {
		t.Fatalf("%d events", len(evs))
	}
	e := evs[0]
	if e.Type != "io.anfs.error.created" || e.Subject != "glitchtip:anfs/issues/7" || e.Actor != "glitchtip" || e.Source != "/anfs/machine" {
		t.Errorf("event %s %s %s %s", e.Type, e.Subject, e.Actor, e.Source)
	}
	want := map[string]string{"service": "anfs-ui", "issue": "http://localhost:8000/anfs/issues/7", "trace_id": "0b058ff3b04f70f79087e01c1e1c349f",
		"environment": "local", "release": "anfs-ui@0.51.0-dev.4", "culprit": "app.rb in test_error!", "fingerprint": "glitchtip:anfs/issues/7"}
	for k, v := range want {
		if e.Data[k] != v {
			t.Errorf("%s = %q, want %q", k, e.Data[k], v)
		}
	}
}

func TestGrafanaAlertIsTelemetryAlert(t *testing.T) {
	r, tok := receiver(t)
	if c := post(r, "/hooks/grafana/"+tok, grafanaBody); c != http.StatusAccepted {
		t.Fatalf("code %d", c)
	}
	evs := spooled(t, r.Events)
	if len(evs) != 1 || evs[0].Type != "io.anfs.telemetry.alert" || evs[0].Subject != "grafana:a1b2c3d4e5f60718" {
		t.Fatalf("events %+v", evs)
	}
	d := evs[0].Data
	if d["service"] != "anfs-ui" || d["route"] != "/admin/telemetry/test-slow" || d["status"] != "firing" ||
		d["link"] != "http://localhost:8080/alerting/grafana/anfs-slow/view" || d["alert"] != "anfs-ui slow route" {
		t.Errorf("data %v", d)
	}
}

func TestDedupedByFingerprint(t *testing.T) {
	r, tok := receiver(t)
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	r.Now = func() time.Time { return now }
	if c := post(r, "/hooks/grafana/"+tok, grafanaBody); c != http.StatusAccepted {
		t.Fatalf("first %d", c)
	}
	if c := post(r, "/hooks/grafana/"+tok, grafanaBody); c != http.StatusOK {
		t.Errorf("a repeat: %d, want 200", c)
	}
	// resolved is a change: written; firing again too
	if c := post(r, "/hooks/grafana/"+tok, strings.ReplaceAll(grafanaBody, `"firing"`, `"resolved"`)); c != http.StatusAccepted {
		t.Errorf("resolved: %d", c)
	}
	// a new receiver reads seen.json: still a repeat of resolved
	r2 := &Receiver{Events: r.Events, State: r.State, Now: r.Now}
	if c := post(r2, "/hooks/grafana/"+tok, strings.ReplaceAll(grafanaBody, `"firing"`, `"resolved"`)); c != http.StatusOK {
		t.Errorf("after a restart: %d, want 200", c)
	}
	// after the window: written again
	now = now.Add(25 * time.Hour)
	if c := post(r2, "/hooks/grafana/"+tok, strings.ReplaceAll(grafanaBody, `"firing"`, `"resolved"`)); c != http.StatusAccepted {
		t.Errorf("after the window: %d", c)
	}
	if n := len(spooled(t, r.Events)); n != 3 {
		t.Errorf("%d events, want 3", n)
	}
}

func TestRefused(t *testing.T) {
	r, tok := receiver(t)
	for path, want := range map[string]int{
		"/hooks/glitchtip/" + strings.Repeat("0", 64): http.StatusNotFound,
		"/hooks/other/" + tok:                         http.StatusNotFound,
		"/hooks/glitchtip":                            http.StatusNotFound,
		"/":                                           http.StatusNotFound,
	} {
		if c := post(r, path, glitchTipBody); c != want {
			t.Errorf("%s: %d, want %d", path, c, want)
		}
	}
	if c := post(r, "/hooks/glitchtip/"+tok, `{"text":"x","attachments":[]}`); c != http.StatusBadRequest {
		t.Errorf("no issue: %d", c)
	}
	if c := post(r, "/hooks/grafana/"+tok, `not json`); c != http.StatusBadRequest {
		t.Errorf("not JSON: %d", c)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/hooks/glitchtip/"+tok, nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET: %d", w.Code)
	}
	if n := len(spooled(t, r.Events)); n != 0 {
		t.Errorf("%d events written", n)
	}
}

func TestTokenAndURL(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "hooks")
	a, err := Token(dir)
	if err != nil || len(a) != 64 {
		t.Fatalf("token %q %v", a, err)
	}
	if b, _ := Token(dir); b != a {
		t.Error("a second token")
	}
	if fi, _ := os.Stat(filepath.Join(dir, "token")); fi.Mode().Perm() != 0o600 {
		t.Errorf("mode %v", fi.Mode().Perm())
	}
	u, err := URL(dir, "grafana", ContainerHost, 4319)
	if err != nil || u != "http://host.containers.internal:4319/hooks/grafana/"+a {
		t.Errorf("url %q %v", u, err)
	}
	if _, err := URL(dir, "other", ContainerHost, 4319); err == nil {
		t.Error("an unknown source")
	}
}

func TestLongValuesFit(t *testing.T) {
	r, tok := receiver(t)
	long := strings.Repeat("é", 2000)
	body := strings.Replace(glitchTipBody, "app.rb in test_error!", long, 1)
	body = strings.Replace(body, "Anfs::TelemetryTestError: A test error", long, 1)
	if c := post(r, "/hooks/glitchtip/"+tok, body); c != http.StatusAccepted {
		t.Fatalf("code %d", c)
	}
	if e := spooled(t, r.Events); len(e) != 1 || len(e[0].Data["title"]) > maxValue+len("…") {
		t.Errorf("events %d", len(e))
	}
}
