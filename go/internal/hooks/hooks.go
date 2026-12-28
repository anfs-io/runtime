// Package hooks receives the webhooks of this machine's own services and writes each as an event
// in the machine scope of the event log (cloudevent.Append, as the podman follower does), so the
// shipper puts it on the bus: GlitchTip's alerts (a new issue) as io.anfs.error.created, Grafana's
// alert notifications as io.anfs.telemetry.alert. A doorbell, not the truth: an event carries what
// identifies the problem (the service, the route, the issue's or the alert's link, the trace id,
// a fingerprint) and an agent reads the rest from GlitchTip and Grafana.
//
// It listens on 127.0.0.1:<ANFS_ANFSD_HOOKS_PORT> only. A container reaches it at
// host.containers.internal (the host's loopback, macOS and Linux), which any container can, so
// every path carries this machine's token: POST /hooks/<source>/<token>, the token 32 random bytes
// made on first use in $ANFS_ANFSD_STATE_HOME/hooks/token (0600). URL gives a source's whole address,
// for the service that posts (GlitchTip's bind, Grafana's contact point): never logged.
//
// Deduped by fingerprint: an issue's link (glitchtip), Grafana's alert fingerprint and its status
// (grafana). The same fingerprint is written again only when its status changed (an alert resolved,
// then firing) or after Window (24 h); the last seen are kept in $ANFS_ANFSD_STATE_HOME/hooks/seen.json.
// At most Rate posts a second (the rest answered 429), a body at most 1 MiB.
package hooks

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
)

// Sources are the services it takes posts from, and the event type each becomes.
var Sources = map[string]string{
	"glitchtip": "error.created",
	"grafana":   "telemetry.alert",
}

// ContainerHost is how a container on this machine reaches the host's loopback.
const ContainerHost = "host.containers.internal"

const (
	maxBody  = 1 << 20
	maxValue = 240 // bytes of one data value: an event is at most 4096 (cloudevent.Max)
)

// Receiver is the server. The zero values are the daemon's: 24 h, 10 posts a second.
type Receiver struct {
	Events string // the spool: $XDG_STATE_HOME/anfs/events
	State  string // $ANFS_ANFSD_STATE_HOME/hooks: token, seen.json
	Logf   func(string, ...any)
	Window time.Duration
	Rate   float64
	Now    func() time.Time

	once    sync.Once
	mu      sync.Mutex
	seen    map[string]Seen
	limiter *rate.Limiter
	token   string
}

// Seen is one fingerprint's last event.
type Seen struct {
	Status string `json:"status,omitempty"`
	At     string `json:"at"`
}

func (r *Receiver) defaults() error {
	var err error
	r.once.Do(func() {
		if r.Window == 0 {
			r.Window = 24 * time.Hour
		}
		if r.Rate == 0 {
			r.Rate = 10
		}
		if r.Now == nil {
			r.Now = time.Now
		}
		if r.Logf == nil {
			r.Logf = func(string, ...any) {}
		}
		r.limiter = rate.NewLimiter(rate.Limit(r.Rate), int(r.Rate))
		r.seen = map[string]Seen{}
		if b, e := os.ReadFile(filepath.Join(r.State, "seen.json")); e == nil {
			_ = json.Unmarshal(b, &r.seen)
		}
		r.token, err = Token(r.State)
	})
	return err
}

// Token is this machine's token, made on first use (0600 in a 0700 directory).
func Token(state string) (string, error) {
	file := filepath.Join(state, "token")
	if b, err := os.ReadFile(file); err == nil {
		if t := strings.TrimSpace(string(b)); len(t) == 64 {
			return t, nil
		}
	}
	if err := os.MkdirAll(state, 0o700); err != nil {
		return "", err
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	t := hex.EncodeToString(buf)
	tmp := file + ".tmp"
	if err := os.WriteFile(tmp, []byte(t+"\n"), 0o600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, file); err != nil {
		return "", err
	}
	return t, nil
}

// URL is a source's address for a service on host (ContainerHost for a container) and port.
func URL(state, source, host string, port int) (string, error) {
	if _, ok := Sources[source]; !ok {
		return "", fmt.Errorf("no source %q (glitchtip, grafana)", source)
	}
	t, err := Token(state)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("http://%s/hooks/%s/%s", net.JoinHostPort(host, fmt.Sprint(port)), source, t), nil
}

// Serve listens on 127.0.0.1:port until stop is closed.
func (r *Receiver) Serve(port int, stop <-chan struct{}) error {
	if err := r.defaults(); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", fmt.Sprint(port)))
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: r, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second}
	go func() { <-stop; srv.Close() }()
	r.Logf("hooks: listening on %s (glitchtip, grafana)", ln.Addr())
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// ServeHTTP answers POST /hooks/<source>/<token>: 202 with the events written, 200 when every
// one was a repeat; 404 for any other path or a wrong token (the same answer: nothing to probe).
func (r *Receiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if err := r.defaults(); err != nil {
		http.Error(w, "no token", http.StatusInternalServerError)
		return
	}
	parts := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	if len(parts) != 3 || parts[0] != "hooks" || Sources[parts[1]] == "" ||
		subtle.ConstantTimeCompare([]byte(parts[2]), []byte(r.token)) != 1 {
		http.NotFound(w, req)
		return
	}
	if req.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if !r.limiter.Allow() {
		http.Error(w, "too many", http.StatusTooManyRequests)
		return
	}
	body, err := io.ReadAll(io.LimitReader(req.Body, maxBody+1))
	if err != nil || len(body) > maxBody {
		http.Error(w, "body over 1 MiB", http.StatusRequestEntityTooLarge)
		return
	}
	source := parts[1]
	evs, err := Parse(source, body)
	if err != nil {
		r.Logf("hooks: %s: refused: %v", source, err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	written := 0
	for _, e := range evs {
		if !r.fresh(e) {
			continue
		}
		if _, err := cloudevent.Append(r.Events, cloudevent.New{Scope: "machine", Type: Sources[source],
			Subject: e.Subject, Actor: source, Data: e.Data, Time: r.Now()}); err != nil {
			r.Logf("hooks: %s %s not recorded: %v", Sources[source], e.Subject, err)
			continue
		}
		written++
	}
	r.save()
	if written == 0 {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// fresh says whether e is new: its fingerprint unseen, its status changed, or last seen Window ago
func (r *Receiver) fresh(e Event) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	fp, status, now := e.Data["fingerprint"], e.Data["status"], r.Now()
	if last, ok := r.seen[fp]; ok && last.Status == status {
		if at, err := time.Parse(time.RFC3339, last.At); err == nil && now.Sub(at) < r.Window {
			return false
		}
	}
	r.seen[fp] = Seen{Status: status, At: now.UTC().Format(time.RFC3339)}
	return true
}

// save writes seen.json, without the fingerprints older than twice the window
func (r *Receiver) save() {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.Now()
	for fp, s := range r.seen {
		if at, err := time.Parse(time.RFC3339, s.At); err != nil || now.Sub(at) > 2*r.Window {
			delete(r.seen, fp)
		}
	}
	b, _ := json.Marshal(r.seen)
	tmp := filepath.Join(r.State, "seen.json.tmp")
	if os.WriteFile(tmp, append(b, '\n'), 0o600) == nil {
		os.Rename(tmp, filepath.Join(r.State, "seen.json"))
	}
}

// Event is one post's event: its subject and data (flat strings, as anfs's own).
type Event struct {
	Subject string
	Data    map[string]string
}

// Parse turns a source's post into events.
func Parse(source string, body []byte) ([]Event, error) {
	switch source {
	case "glitchtip":
		return parseGlitchTip(body)
	case "grafana":
		return parseGrafana(body)
	}
	return nil, fmt.Errorf("no source %q", source)
}

// GlitchTip's general webhook (Slack-compatible): one attachment per issue, its title, its link
// (the issue's page: the fingerprint), its culprit, and fields (Project, Environment, Release,
// Server Name, and the tags the alert adds: trace_id).
type glitchTipPost struct {
	Text        string `json:"text"`
	Attachments []struct {
		Title     string `json:"title"`
		TitleLink string `json:"title_link"`
		Text      string `json:"text"`
		Fields    []struct {
			Title string `json:"title"`
			Value string `json:"value"`
		} `json:"fields"`
	} `json:"attachments"`
}

func parseGlitchTip(body []byte) ([]Event, error) {
	var p glitchTipPost
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, fmt.Errorf("not GlitchTip's webhook JSON: %v", err)
	}
	var out []Event
	for _, a := range p.Attachments {
		link, err := url.Parse(a.TitleLink)
		if a.TitleLink == "" || err != nil || (link.Scheme != "http" && link.Scheme != "https") {
			continue
		}
		data := map[string]string{"source": "glitchtip", "issue": a.TitleLink, "title": a.Title,
			"culprit": a.Text, "fingerprint": "glitchtip:" + strings.Trim(link.Path, "/")}
		for _, f := range a.Fields {
			switch strings.ToLower(strings.ReplaceAll(f.Title, " ", "_")) {
			case "project":
				data["service"] = f.Value
			case "environment":
				data["environment"] = f.Value
			case "release":
				data["release"] = f.Value
			case "trace_id":
				data["trace_id"] = f.Value
			}
		}
		out = append(out, Event{Subject: data["fingerprint"], Data: clip(data)})
	}
	if len(out) == 0 {
		return nil, errors.New("no issue in the post (attachments with a title_link)")
	}
	return out, nil
}

// Grafana's webhook contact point: alerts, each with its status, labels (alertname and the
// query's: service_name, url_path, http_response_status_code), annotations, fingerprint and links.
type grafanaPost struct {
	Alerts []struct {
		Status       string            `json:"status"`
		Labels       map[string]string `json:"labels"`
		Annotations  map[string]string `json:"annotations"`
		Fingerprint  string            `json:"fingerprint"`
		StartsAt     string            `json:"startsAt"`
		GeneratorURL string            `json:"generatorURL"`
		ValueString  string            `json:"valueString"`
	} `json:"alerts"`
}

func parseGrafana(body []byte) ([]Event, error) {
	var p grafanaPost
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, fmt.Errorf("not Grafana's webhook JSON: %v", err)
	}
	var out []Event
	for _, a := range p.Alerts {
		if a.Fingerprint == "" {
			continue
		}
		data := map[string]string{"source": "grafana", "status": a.Status, "alert": a.Labels["alertname"],
			"service": a.Labels["service_name"], "route": a.Labels["url_path"],
			"status_code": a.Labels["http_response_status_code"], "summary": a.Annotations["summary"],
			"value": a.ValueString, "link": a.GeneratorURL, "since": a.StartsAt,
			"fingerprint": "grafana:" + a.Fingerprint}
		out = append(out, Event{Subject: data["fingerprint"], Data: clip(data)})
	}
	if len(out) == 0 {
		return nil, errors.New("no alert in the post (alerts with a fingerprint)")
	}
	return out, nil
}

// clip drops the empty values and cuts each to maxValue bytes (on a rune), so an event fits
func clip(d map[string]string) map[string]string {
	keys := make([]string, 0, len(d))
	for k := range d {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := map[string]string{}
	for _, k := range keys {
		v := strings.TrimSpace(d[k])
		if v == "" {
			continue
		}
		if len(v) > maxValue {
			cut := maxValue
			for cut > 0 && !utf8RuneStart(v[cut]) {
				cut--
			}
			v = v[:cut] + "…"
		}
		out[k] = v
	}
	return out
}

func utf8RuneStart(b byte) bool { return b&0xC0 != 0x80 }
