// Package config is anfsd's configuration: the XDG paths it reads and writes, its settings
// (anfsd.local.env, then anfsd.env; the environment wins), and how it reaches NATS (the port and
// the anfsd user's password that anfs/nats keeps in its STATE).
//
// The settings files are read as the kernel's lib/anfs/paths.sh reads them (anfs_conf_read): NAME=value
// lines, blanks and # comments skipped, a leading "export " allowed, one pair of matching quotes
// stripped, and one expansion: a value that is exactly ~, or starts with ~/, has that ~ replaced
// by $HOME. Nothing else is expanded and nothing is run.
package config

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/anfs-io/runtime/go/internal/cloudevent"
)

// Paths are where anfsd's files are, from HOME and the XDG variables.
type Paths struct {
	Home      string
	Config    string // $XDG_CONFIG_HOME/anfsd
	State     string // $XDG_STATE_HOME/anfsd: cursors.json, anfsd.pid, anfsd.log (macOS), runs/, podman.json
	Runs      string // $XDG_STATE_HOME/anfsd/runs: one directory per run (02b)
	Events    string // $XDG_STATE_HOME/anfs/events: the spool (lib/anfs/events.sh writes it)
	NatsState string // $XDG_STATE_HOME/nats: port, users/anfsd (anfs/nats writes them)
	// Landing (04): the approvals' records and the policies in force (anfsd's), the sources'
	// clones ($ANFS_DATA_HOME/sources) and ppm's trackers ($PPM_STATE_HOME/installed)
	Approvals string // $XDG_STATE_HOME/anfsd/approvals
	Policy    string // $XDG_STATE_HOME/anfsd/policy
	// InboxSummary (06b): what waits on the person per space, for the kernel's claude hook
	InboxSummary string // $XDG_STATE_HOME/anfsd/inbox/summary.json
	// Paused is dispatch's pause flag (agm pause; the breaker): no run starts while it is
	Paused string // $XDG_STATE_HOME/anfsd/paused
	// Agents is the long-running agents' state (agm's contract): <space id>/<role>/, each with
	// agm's up and down markers, anfsd's state.json, agm's agent.json, spend.jsonl and out.log
	Agents       string // $XDG_STATE_HOME/anfsd/agents
	Sources      string
	PpmInstalled string
	// the toolkit API's (anfs/anfs's lib/anfs/rpc.sh writes them): token.read, token.write, port
	AnfsRPC string // $ANFS_STATE_HOME/rpc ($XDG_STATE_HOME/anfs/rpc)
	// its unix sockets on Linux: rpc.sock (read), rpc-write.sock (write)
	RPCSockets string // $XDG_RUNTIME_DIR/anfs (/run/user/<uid>/anfs)
}

// Settings are anfsd.env's values.
type Settings struct {
	StreamMaxAge   time.Duration // ANFSD_STREAM_MAX_AGE (90d)
	StreamMaxBytes int64         // ANFSD_STREAM_MAX_BYTES (1GiB)
	// ANFSD_STAGING_MAX_BYTES (16MiB): each of a hub's staging streams, one per device
	// (bus.StreamSettings.StagingMaxBytes)
	StagingMaxBytes int64
	DupWindow       time.Duration // ANFSD_DUP_WINDOW (24h)
	ShipRate        float64       // ANFSD_SHIP_RATE (100 events/s per scope)
	ShipBurst       int           // ANFSD_SHIP_BURST (1000)
	MaxRuns         int           // ANFSD_MAX_RUNS (2): runs at once on this machine
	Podman          bool          // ANFSD_PODMAN (on): follow podman events into the machine scope
	RunEventsMax    int           // ANFSD_RUN_EVENTS_MAX (1000): lines a run's spool may put in the log
	ClaudeBare      bool          // ANFSD_CLAUDE_BARE (off): claude --bare (ANTHROPIC_API_KEY or apiKeyHelper only)
	// The toolkit API (anfs-rgori, internal/rpc): ANFSD_RPC (on) serves it; ANFSD_RPC_MAX (16)
	// runs at once; ANFSD_RPC_PORT the macOS port (empty: $ANFS_STATE_HOME/rpc/port, else 47100)
	RPC     bool
	RPCMax  int
	RPCPort int
	// Notify is false for the old ANFSD_NOTIFY=off, read for a while (anfs-hgiui: notifications
	// are anfs notify's, ANFS_NOTIFY and ANFS_NOTIFY_CMD in anfs.env); Warnings say so
	Notify   bool
	Warnings []string
	// HooksPort is ANFSD_HOOKS_PORT (empty: off): the loopback port of the receiver of this
	// machine's services' webhooks (GlitchTip's alerts, Grafana's), internal/hooks
	HooksPort int
	// The kill switches (anfs-f03d): this machine's spend ceiling over 24 h in USD (ANFSD_DAILY_USD,
	// 20; off: none), the runs failing in a row that pause dispatch (ANFSD_BREAKER, 3; off: none),
	// and how runs start (ANFSD_RUN_UNITS: process, or systemd on Linux: transient units)
	DailyUSD   float64
	BreakAfter int
	RunUnits   string
	// The long-running agents (agm up; internal/resident): ANFSD_AGENTS (on; off: none starts, and
	// those running stop), the supervision's tick (ANFSD_AGENTS_TICK, 10s) and the agm program
	// (ANFSD_AGM, agm), which a rule's job: runs too (agm work new|path|env)
	Agents     bool
	AgentsTick time.Duration
	Agm        string
	// Schedule is ANFSD_SCHEDULE (on; off: no package's scheduled command runs): packages'
	// meta.schedule, internal/schedule (anfs-qn379)
	Schedule bool
	// Watch is ANFSD_WATCH (on; off: anfsd runs no agm session watch): internal/sessionwatch,
	// agm's sessions' lifecycle on this machine (anfs-k61py)
	Watch bool
}

// Nats is how anfsd connects: the URL from anfs/nats's port file, the anfsd user and its password.
type Nats struct {
	URL      string
	User     string
	Password string
	// Link is how this host's NATS joins others' (link.env, which anfs/nats renders beside
	// server.conf): alone (none), a hub gathering its devices' shared spaces, or a leaf of the
	// hubs it joined
	Link Link
}

// Link is ~/.local/state/nats/link.env (spec 0.50.0, "Several hosts, one bus"): anfs/nats writes
// it from nats.env with server.conf, so anfsd and NATS never disagree. Absent: alone.
//
//	ANFS_NATS_ROLE=alone|hub|leaf
//	ANFS_NATS_DOMAIN=<this host>       the JetStream domain, this host's name (hub and leaf)
//	ANFS_NATS_SOURCES=<host> <host>    hub: the devices whose ANFS the hub's ANFS sources
//	ANFS_NATS_HUB_DOMAIN=<host>        leaf: its first joined hub's domain (what notify names)
//
// A host reaches a hub only through a device's join (the kernel's dvm: a join names a hub and the
// spaces shared through it), which filters the bus by space, both ways; a host may be the hub of
// some and a leaf in others:
//
//	ANFS_NATS_SOURCE_SPACES=<host>=<id>,<id> ...   hub: a source host's join, only these spaces'
//	                                               subjects (anfs.<id>.>) sourced from it
//	ANFS_NATS_HUBS=<hub>=<id>,<id> ...             hub or leaf: the hubs this host joined, each
//	                                               recorded for its spaces only, one consumer per
//	                                               space (the hub's account for this host
//	                                               imports no other)
//
// A source without spaces is not sourced, a hub without spaces not recorded: nothing passes
// whole (anfs-u8krt's clean cut: no shared-password leaves).
type Link struct {
	Role      string   // "alone", "hub", "leaf"
	Domain    string   // this host's JetStream domain ("" alone)
	Sources   []string // hub: the devices' domains
	HubDomain string   // leaf: the hub's domain
	Host      string   // this host's name as anfs/nats resolved it (ANFS_NATS_HOST; any role)
	// SourceSpaces: hub: a source host's shared spaces (its join); a host not in it is not
	// sourced
	SourceSpaces map[string][]string
	// Hubs: the hubs this host joined and the spaces of each join (hub or leaf)
	Hubs []Hub
}

// Hub is one join of this host's: the hub's domain and the spaces shared through it.
type Hub struct {
	Domain string
	Spaces []string
}

// parseSpaces reads "<host>=<id>,<id> <host>=<id>" (a host once, an id a space's)
func parseSpaces(f, key, v string) ([]Hub, error) {
	var out []Hub
	seen := map[string]bool{}
	for _, w := range strings.Fields(v) {
		h, ids, ok := strings.Cut(w, "=")
		if !ok || !cloudevent.HostRE.MatchString(h) || seen[h] {
			return nil, fmt.Errorf("%s: %s: %q is not <host>=<space id>,... (a host once)", f, key, w)
		}
		seen[h] = true
		hub := Hub{Domain: h}
		for _, id := range strings.Split(ids, ",") {
			if !cloudevent.SpaceRE.MatchString(id) {
				return nil, fmt.Errorf("%s: %s: %q is not a space's id", f, key, id)
			}
			hub.Spaces = append(hub.Spaces, id)
		}
		out = append(out, hub)
	}
	return out, nil
}

// Config is all of it.
type Config struct {
	Paths    Paths
	Settings Settings
	Nats     Nats
	Host     string // Host
}

// Defaults are the built-in values (anfsd.env documents them).
func Defaults() Settings {
	return Settings{
		StreamMaxAge:    90 * 24 * time.Hour,
		StreamMaxBytes:  1 << 30,
		StagingMaxBytes: 16 << 20,
		DupWindow:       24 * time.Hour,
		ShipRate:        100,
		ShipBurst:       1000,
		MaxRuns:         2,
		Podman:          true,
		RunEventsMax:    1000,
		Notify:          true,
		DailyUSD:        20,
		BreakAfter:      3,
		RunUnits:        "process",
		Agents:          true,
		AgentsTick:      10 * time.Second,
		Agm:             "agm",
		RPC:             true,
		RPCMax:          16,
		Schedule:        true,
		Watch:           true,
	}
}

// PathsFrom computes the paths from an environment lookup.
func PathsFrom(getenv func(string) string) (Paths, error) {
	home := getenv("HOME")
	if home == "" {
		return Paths{}, errors.New("HOME is not set")
	}
	xdg := func(name, def string) string {
		if v := getenv(name); v != "" {
			return v
		}
		return filepath.Join(home, def)
	}
	cfg := xdg("XDG_CONFIG_HOME", ".config")
	state := xdg("XDG_STATE_HOME", ".local/state")
	data := xdg("XDG_DATA_HOME", ".local/share")
	p := Paths{
		Home:      home,
		Config:    filepath.Join(cfg, "anfsd"),
		State:     filepath.Join(state, "anfsd"),
		Events:    filepath.Join(state, "anfs", "events"),
		NatsState: filepath.Join(state, "nats"),
	}
	if v := getenv("ANFSD_CONFIG_HOME"); v != "" {
		p.Config = v
	}
	if v := getenv("ANFSD_STATE_HOME"); v != "" {
		p.State = v
	}
	p.Runs = filepath.Join(p.State, "runs")
	p.Approvals = filepath.Join(p.State, "approvals")
	p.Policy = filepath.Join(p.State, "policy")
	p.InboxSummary = filepath.Join(p.State, "inbox", "summary.json")
	p.Paused = filepath.Join(p.State, "paused")
	p.Agents = filepath.Join(p.State, "agents")
	p.Sources = filepath.Join(data, "anfs", "sources")
	if v := getenv("ANFS_DATA_HOME"); v != "" {
		p.Sources = filepath.Join(v, "sources")
	}
	p.AnfsRPC = filepath.Join(state, "anfs", "rpc")
	if v := getenv("ANFS_STATE_HOME"); v != "" {
		p.AnfsRPC = filepath.Join(v, "rpc")
	}
	p.RPCSockets = filepath.Join("/run/user", strconv.Itoa(os.Getuid()), "anfs")
	if v := getenv("XDG_RUNTIME_DIR"); v != "" {
		p.RPCSockets = filepath.Join(v, "anfs")
	}
	p.PpmInstalled = filepath.Join(state, "ppm", "installed")
	if v := getenv("PPM_STATE_HOME"); v != "" {
		p.PpmInstalled = filepath.Join(v, "installed")
	}
	return p, nil
}

// Load reads everything: the paths, the settings files under the environment, and NATS's port and
// the anfsd password. A missing port or password file is an error that names the file.
func Load() (*Config, error) {
	p, err := PathsFrom(os.Getenv)
	if err != nil {
		return nil, err
	}
	vals, err := ReadSettings(p, os.LookupEnv)
	if err != nil {
		return nil, err
	}
	s, err := ParseSettings(vals)
	if err != nil {
		return nil, err
	}
	n, err := ReadNats(p)
	if err != nil {
		return nil, err
	}
	return &Config{Paths: p, Settings: s, Nats: n, Host: Host(os.Getenv, n.Link, os.Hostname)}, nil
}

// ReadSettings returns the ANFSD_* values in effect: the environment, then anfsd.local.env, then
// anfsd.env. A file that is missing is empty.
func ReadSettings(p Paths, lookup func(string) (string, bool)) (map[string]string, error) {
	out := map[string]string{}
	for _, f := range []string{filepath.Join(p.Config, "anfsd.local.env"), filepath.Join(p.Config, "anfsd.env")} {
		vals, err := ReadEnvFile(f, p.Home)
		if err != nil {
			return nil, err
		}
		for k, v := range vals {
			if _, ok := out[k]; !ok {
				out[k] = v
			}
		}
	}
	for _, k := range settingNames {
		if v, ok := lookup(k); ok {
			out[k] = expandTilde(v, p.Home)
		}
	}
	return out, nil
}

var settingNames = []string{
	"ANFSD_STREAM_MAX_AGE", "ANFSD_STREAM_MAX_BYTES", "ANFSD_STAGING_MAX_BYTES", "ANFSD_DUP_WINDOW", "ANFSD_SHIP_RATE", "ANFSD_SHIP_BURST", "ANFSD_MAX_RUNS", "ANFSD_PODMAN", "ANFSD_HOOKS_PORT",
	"ANFSD_RUN_EVENTS_MAX", "ANFSD_CLAUDE_BARE", "ANFSD_NOTIFY", "ANFSD_NOTIFY_CMD",
	"ANFSD_RPC", "ANFSD_RPC_MAX", "ANFSD_RPC_PORT",
}

var nameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// ReadEnvFile reads one NAME=value file (see the package comment). A missing file is empty.
func ReadEnvFile(path, home string) (map[string]string, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		name, val, ok := strings.Cut(line, "=")
		if !ok || !nameRE.MatchString(name) {
			continue
		}
		if len(val) >= 2 && (val[0] == '"' || val[0] == '\'') && val[len(val)-1] == val[0] {
			val = val[1 : len(val)-1]
		}
		if _, seen := out[name]; !seen {
			out[name] = expandTilde(val, home)
		}
	}
	return out, sc.Err()
}

func expandTilde(v, home string) string {
	if v == "~" {
		return home
	}
	if strings.HasPrefix(v, "~/") {
		return home + v[1:]
	}
	return v
}

// ParseSettings turns the values into Settings over the defaults; a value that does not parse is
// an error naming it.
func ParseSettings(vals map[string]string) (Settings, error) {
	s := Defaults()
	var err error
	if v := vals["ANFSD_STREAM_MAX_AGE"]; v != "" {
		if s.StreamMaxAge, err = ParseDuration(v); err != nil {
			return s, fmt.Errorf("ANFSD_STREAM_MAX_AGE=%s: %w", v, err)
		}
	}
	if v := vals["ANFSD_STREAM_MAX_BYTES"]; v != "" {
		if s.StreamMaxBytes, err = ParseSize(v); err != nil {
			return s, fmt.Errorf("ANFSD_STREAM_MAX_BYTES=%s: %w", v, err)
		}
	}
	if v := vals["ANFSD_STAGING_MAX_BYTES"]; v != "" {
		if s.StagingMaxBytes, err = ParseSize(v); err != nil || s.StagingMaxBytes <= 0 {
			return s, fmt.Errorf("ANFSD_STAGING_MAX_BYTES=%s: a size (16MiB, 64MiB)", v)
		}
	}
	if v := vals["ANFSD_DUP_WINDOW"]; v != "" {
		if s.DupWindow, err = ParseDuration(v); err != nil {
			return s, fmt.Errorf("ANFSD_DUP_WINDOW=%s: %w", v, err)
		}
	}
	if v := vals["ANFSD_SHIP_RATE"]; v != "" {
		if s.ShipRate, err = strconv.ParseFloat(v, 64); err != nil || s.ShipRate <= 0 {
			return s, fmt.Errorf("ANFSD_SHIP_RATE=%s: a positive number of events a second", v)
		}
	}
	if v := vals["ANFSD_SHIP_BURST"]; v != "" {
		if s.ShipBurst, err = strconv.Atoi(v); err != nil || s.ShipBurst < 1 {
			return s, fmt.Errorf("ANFSD_SHIP_BURST=%s: a positive whole number", v)
		}
	}
	if v := vals["ANFSD_MAX_RUNS"]; v != "" {
		if s.MaxRuns, err = strconv.Atoi(v); err != nil || s.MaxRuns < 1 {
			return s, fmt.Errorf("ANFSD_MAX_RUNS=%s: a positive whole number", v)
		}
	}
	if v := vals["ANFSD_RUN_EVENTS_MAX"]; v != "" {
		if s.RunEventsMax, err = strconv.Atoi(v); err != nil || s.RunEventsMax < 1 {
			return s, fmt.Errorf("ANFSD_RUN_EVENTS_MAX=%s: a positive whole number", v)
		}
	}
	switch v := vals["ANFSD_DAILY_USD"]; v {
	case "":
	case "off":
		s.DailyUSD = 0
	default:
		if s.DailyUSD, err = strconv.ParseFloat(v, 64); err != nil || s.DailyUSD <= 0 {
			return s, fmt.Errorf("ANFSD_DAILY_USD=%s: a positive number of USD, or off", v)
		}
	}
	switch v := vals["ANFSD_BREAKER"]; v {
	case "":
	case "off":
		s.BreakAfter = 0
	default:
		if s.BreakAfter, err = strconv.Atoi(v); err != nil || s.BreakAfter < 1 {
			return s, fmt.Errorf("ANFSD_BREAKER=%s: a positive whole number of runs, or off", v)
		}
	}
	switch v := vals["ANFSD_RUN_UNITS"]; v {
	case "", "process":
	case "systemd":
		if runtime.GOOS != "linux" {
			return s, fmt.Errorf("ANFSD_RUN_UNITS=systemd: Linux only (this is %s)", runtime.GOOS)
		}
		s.RunUnits = v
	default:
		return s, fmt.Errorf("ANFSD_RUN_UNITS=%s: process or systemd", v)
	}
	switch v := vals["ANFSD_CLAUDE_BARE"]; v {
	case "", "off":
	case "on":
		s.ClaudeBare = true
	default:
		return s, fmt.Errorf("ANFSD_CLAUDE_BARE=%s: on or off", v)
	}
	if v := vals["ANFSD_HOOKS_PORT"]; v != "" && v != "off" {
		if s.HooksPort, err = strconv.Atoi(v); err != nil || s.HooksPort < 1 || s.HooksPort > 65535 {
			return s, fmt.Errorf("ANFSD_HOOKS_PORT=%s: a port (1-65535), or off", v)
		}
	}
	switch v := vals["ANFSD_RPC"]; v {
	case "", "on":
	case "off":
		s.RPC = false
	default:
		return s, fmt.Errorf("ANFSD_RPC=%s: on or off", v)
	}
	if v := vals["ANFSD_RPC_MAX"]; v != "" {
		if s.RPCMax, err = strconv.Atoi(v); err != nil || s.RPCMax < 1 || s.RPCMax > 256 {
			return s, fmt.Errorf("ANFSD_RPC_MAX=%s: runs at once (1-256)", v)
		}
	}
	if v := vals["ANFSD_RPC_PORT"]; v != "" {
		if s.RPCPort, err = strconv.Atoi(v); err != nil || s.RPCPort < 1 || s.RPCPort > 65535 {
			return s, fmt.Errorf("ANFSD_RPC_PORT=%s: a port (1-65535)", v)
		}
	}
	switch v := vals["ANFSD_AGENTS"]; v {
	case "", "on":
	case "off":
		s.Agents = false
	default:
		return s, fmt.Errorf("ANFSD_AGENTS=%s: on or off", v)
	}
	if v := vals["ANFSD_AGENTS_TICK"]; v != "" {
		if s.AgentsTick, err = ParseDuration(v); err != nil || s.AgentsTick < time.Second {
			return s, fmt.Errorf("ANFSD_AGENTS_TICK=%s: a duration of a second or more (10s)", v)
		}
	}
	if v := vals["ANFSD_AGM"]; v != "" {
		s.Agm = v
	}
	switch v := vals["ANFSD_SCHEDULE"]; v {
	case "", "on":
	case "off":
		s.Schedule = false
	default:
		return s, fmt.Errorf("ANFSD_SCHEDULE=%s: on or off", v)
	}
	switch v := vals["ANFSD_WATCH"]; v {
	case "", "on":
	case "off":
		s.Watch = false
	default:
		return s, fmt.Errorf("ANFSD_WATCH=%s: on or off", v)
	}
	switch v := vals["ANFSD_PODMAN"]; v {
	case "", "on":
	case "off":
		s.Podman = false
	default:
		return s, fmt.Errorf("ANFSD_PODMAN=%s: on or off", v)
	}
	// the old names (before anfs-hgiui): ANFSD_NOTIFY=off still turns the sink off, with a
	// warning; ANFSD_NOTIFY_CMD is not read (ANFS_NOTIFY_CMD runs a shell command, the text in
	// its environment)
	switch v := vals["ANFSD_NOTIFY"]; v {
	case "":
	case "off":
		s.Notify = false
		s.Warnings = append(s.Warnings, "ANFSD_NOTIFY=off is read for a while: the switch is ANFS_NOTIFY=off in anfs.local.env (anfs config set ANFS_NOTIFY=off)")
	default:
		s.Warnings = append(s.Warnings, "ANFSD_NOTIFY is not read: the switch is ANFS_NOTIFY in anfs.local.env")
	}
	if vals["ANFSD_NOTIFY_CMD"] != "" {
		s.Warnings = append(s.Warnings, "ANFSD_NOTIFY_CMD is not read: anfs notify runs ANFS_NOTIFY_CMD (anfs.local.env; sh, the text in ANFS_NOTIFY_TITLE and ANFS_NOTIFY_MESSAGE)")
	}
	return s, nil
}

// LoadLocal is Load without NATS: the paths and the settings (anfsd rules, match).
func LoadLocal() (*Config, error) {
	p, err := PathsFrom(os.Getenv)
	if err != nil {
		return nil, err
	}
	vals, err := ReadSettings(p, os.LookupEnv)
	if err != nil {
		return nil, err
	}
	s, err := ParseSettings(vals)
	if err != nil {
		return nil, err
	}
	return &Config{Paths: p, Settings: s}, nil
}

var daysRE = regexp.MustCompile(`^([0-9]+)d$`)

// ParseDuration takes Go's durations (24h, 90m) and days (90d).
func ParseDuration(v string) (time.Duration, error) {
	if m := daysRE.FindStringSubmatch(v); m != nil {
		n, err := strconv.Atoi(m[1])
		if err != nil {
			return 0, err
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, errors.New("a duration: 90d, 24h, 30m")
	}
	return d, nil
}

var sizeRE = regexp.MustCompile(`^([0-9]+)(B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)?$`)

// ParseSize takes bytes with an optional unit: 1GiB, 512MiB, 2GB, 1048576.
func ParseSize(v string) (int64, error) {
	m := sizeRE.FindStringSubmatch(v)
	if m == nil {
		return 0, errors.New("a size: 1GiB, 512MiB, 2GB, or bytes")
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return 0, err
	}
	mult := map[string]int64{"": 1, "B": 1, "KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12,
		"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40}[m[2]]
	return n * mult, nil
}

// ReadNats reads anfs/nats's STATE: port (the client port) and users/anfsd (the password).
func ReadNats(p Paths) (Nats, error) {
	port, err := readTrim(filepath.Join(p.NatsState, "port"))
	if err != nil {
		return Nats{}, fmt.Errorf("NATS's port: %w (ppm install anfs/nats)", err)
	}
	if _, err := strconv.Atoi(port); err != nil {
		return Nats{}, fmt.Errorf("NATS's port file %s holds %q, not a port", filepath.Join(p.NatsState, "port"), port)
	}
	pw, err := readTrim(filepath.Join(p.NatsState, "users", "anfsd"))
	if err != nil {
		return Nats{}, fmt.Errorf("the anfsd user's password: %w (ppm install anfs/nats)", err)
	}
	link, err := ReadLink(p)
	if err != nil {
		return Nats{}, err
	}
	return Nats{URL: "nats://127.0.0.1:" + port, User: "anfsd", Password: pw, Link: link}, nil
}

// ReadLink reads link.env (Link); a missing file is alone. A value that is not a host's name is an
// error naming the file: anfsd would source or record from the wrong place.
func ReadLink(p Paths) (Link, error) {
	f := filepath.Join(p.NatsState, "link.env")
	v, err := ReadEnvFile(f, p.Home)
	if err != nil {
		return Link{}, err
	}
	l := Link{Role: v["ANFS_NATS_ROLE"], Domain: v["ANFS_NATS_DOMAIN"], HubDomain: v["ANFS_NATS_HUB_DOMAIN"], Host: v["ANFS_NATS_HOST"]}
	if l.Role == "" {
		l.Role = "alone"
	}
	if l.Host != "" && !cloudevent.HostRE.MatchString(l.Host) {
		return Link{}, fmt.Errorf("%s: ANFS_NATS_HOST: %q is not a host's name", f, l.Host)
	}
	for _, h := range strings.Fields(v["ANFS_NATS_SOURCES"]) {
		if !cloudevent.HostRE.MatchString(h) {
			return Link{}, fmt.Errorf("%s: ANFS_NATS_SOURCES: %q is not a host's name", f, h)
		}
		l.Sources = append(l.Sources, h)
	}
	bad := func(k, h string) error { return fmt.Errorf("%s: %s: %q is not a host's name", f, k, h) }
	ss, err := parseSpaces(f, "ANFS_NATS_SOURCE_SPACES", v["ANFS_NATS_SOURCE_SPACES"])
	if err != nil {
		return Link{}, err
	}
	for _, h := range ss {
		if l.SourceSpaces == nil {
			l.SourceSpaces = map[string][]string{}
		}
		l.SourceSpaces[h.Domain] = h.Spaces
	}
	if l.Hubs, err = parseSpaces(f, "ANFS_NATS_HUBS", v["ANFS_NATS_HUBS"]); err != nil {
		return Link{}, err
	}
	switch l.Role {
	case "alone":
		l.Domain, l.Sources, l.HubDomain, l.SourceSpaces, l.Hubs = "", nil, "", nil, nil
	case "hub":
		if !cloudevent.HostRE.MatchString(l.Domain) {
			return Link{}, bad("ANFS_NATS_DOMAIN", l.Domain)
		}
		l.HubDomain = ""
		// a join's source host is a source, whether or not ANFS_NATS_SOURCES names it
		for _, h := range ss {
			if !slices.Contains(l.Sources, h.Domain) {
				l.Sources = append(l.Sources, h.Domain)
			}
		}
	case "leaf":
		if !cloudevent.HostRE.MatchString(l.Domain) {
			return Link{}, bad("ANFS_NATS_DOMAIN", l.Domain)
		}
		if !cloudevent.HostRE.MatchString(l.HubDomain) {
			return Link{}, bad("ANFS_NATS_HUB_DOMAIN", l.HubDomain)
		}
		l.Sources, l.SourceSpaces = nil, nil
	default:
		return Link{}, fmt.Errorf("%s: ANFS_NATS_ROLE=%q (alone, hub or leaf)", f, l.Role)
	}
	return l, nil
}

// Host is this host's name, the host extension anfsd's own events carry and the one dispatch
// and the report sink act for (spec 0.50.0): ANFS_HOST, else the host link.env names (anfs/nats
// writes ANFS_NATS_HOST: ANFS_HOST as anfs's settings have it), else its domain, else the
// OS's host name; each as cloudevent.HostName makes it (the kernel's events.sh does the same).
func Host(getenv func(string) string, link Link, osHost func() (string, error)) string {
	if h := cloudevent.HostName(getenv("ANFS_HOST")); h != "" {
		return h
	}
	if link.Host != "" {
		return link.Host
	}
	if link.Domain != "" {
		return link.Domain
	}
	if n, err := osHost(); err == nil {
		return cloudevent.HostName(n)
	}
	return ""
}

func readTrim(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}
