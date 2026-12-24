package config

import (
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestPathsAndSettings(t *testing.T) {
	home := t.TempDir()
	env := map[string]string{"HOME": home}
	p, err := PathsFrom(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if p.Events != filepath.Join(home, ".local/state/anfs/events") || p.State != filepath.Join(home, ".local/state/anfsd") ||
		p.NatsState != filepath.Join(home, ".local/state/nats") || p.Config != filepath.Join(home, ".config/anfsd") {
		t.Fatalf("paths: %+v", p)
	}
	env["XDG_STATE_HOME"] = filepath.Join(home, "st")
	p2, _ := PathsFrom(func(k string) string { return env[k] })
	if p2.Events != filepath.Join(home, "st/anfs/events") {
		t.Errorf("XDG_STATE_HOME: %s", p2.Events)
	}
	// agm's jobs: XDG's, beside the sources (no ANFS_WORK_HOME: a standard)
	env["ANFS_WORK_HOME"] = "/elsewhere"
	if p.Work != filepath.Join(home, ".local/share/anfs/work") {
		t.Errorf("Work: %s", p.Work)
	}
	env["XDG_DATA_HOME"] = filepath.Join(home, "d")
	if p4, _ := PathsFrom(func(k string) string { return env[k] }); p4.Work != filepath.Join(home, "d/anfs/work") || p4.Sources != filepath.Join(home, "d/anfs/sources") {
		t.Errorf("XDG_DATA_HOME: %s, %s", p4.Work, p4.Sources)
	}
	env["ANFS_DATA_HOME"] = "/x/data"
	if p4, _ := PathsFrom(func(k string) string { return env[k] }); p4.Work != "/x/data/work" {
		t.Errorf("ANFS_DATA_HOME: %s", p4.Work)
	}
	delete(env, "ANFS_WORK_HOME")
	delete(env, "XDG_DATA_HOME")
	delete(env, "ANFS_DATA_HOME")
	// the toolkit API's tokens and port (anfs/anfs writes them), its Linux sockets
	if p.AnfsRPC != filepath.Join(home, ".local/state/anfs/rpc") || p2.AnfsRPC != filepath.Join(home, "st/anfs/rpc") {
		t.Errorf("AnfsRPC: %s, %s", p.AnfsRPC, p2.AnfsRPC)
	}
	env["ANFS_STATE_HOME"], env["XDG_RUNTIME_DIR"] = "/x/anfs", "/run/user/7"
	if p3, _ := PathsFrom(func(k string) string { return env[k] }); p3.AnfsRPC != "/x/anfs/rpc" || p3.RPCSockets != "/run/user/7/anfs" {
		t.Errorf("ANFS_STATE_HOME, XDG_RUNTIME_DIR: %s, %s", p3.AnfsRPC, p3.RPCSockets)
	}
	delete(env, "ANFS_STATE_HOME")
	delete(env, "XDG_RUNTIME_DIR")

	// shipped file, then the local one wins, then the environment
	os.MkdirAll(p.Config, 0o755)
	os.WriteFile(filepath.Join(p.Config, "anfsd.env"), []byte("# settings\n#ANFSD_SHIP_RATE=100\nANFSD_STREAM_MAX_AGE=30d\nexport ANFSD_SHIP_BURST='50'\nANFSD_DUP_WINDOW=2h\n"), 0o644)
	os.WriteFile(filepath.Join(p.Config, "anfsd.local.env"), []byte("ANFSD_DUP_WINDOW=\"3h\"\nANFSD_STREAM_MAX_BYTES=512MiB\nANFSD_STAGING_MAX_BYTES=32MiB\nANFSD_MAX_RUNS=3\nANFSD_PODMAN=off\nANFSD_RUN_EVENTS_MAX=50\nANFSD_CLAUDE_BARE=on\nANFSD_NOTIFY=off\nANFSD_NOTIFY_CMD=ntfy  send -t {{title}} {{message}}\nANFSD_DAILY_USD=7.5\nANFSD_BREAKER=off\nANFSD_AGENTS=off\nANFSD_AGENTS_TICK=1m\nANFSD_AGM=/opt/agm\nANFSD_RPC=off\nANFSD_RPC_MAX=4\nANFSD_RPC_PORT=47999\nANFSD_SCHEDULE=off\nANFSD_WATCH=off\n"), 0o644)
	vals, err := ReadSettings(p, func(k string) (string, bool) {
		if k == "ANFSD_SHIP_RATE" {
			return "7", true
		}
		return "", false
	})
	if err != nil {
		t.Fatal(err)
	}
	s, err := ParseSettings(vals)
	if err != nil {
		t.Fatal(err)
	}
	want := Settings{StreamMaxAge: 30 * 24 * time.Hour, StreamMaxBytes: 512 << 20, StagingMaxBytes: 32 << 20, DupWindow: 3 * time.Hour, ShipRate: 7, ShipBurst: 50, MaxRuns: 3, Podman: false, RunEventsMax: 50, ClaudeBare: true,
		Notify: false, DailyUSD: 7.5, BreakAfter: 0, RunUnits: "process",
		Agents: false, AgentsTick: time.Minute, Agm: "/opt/agm", RPC: false, RPCMax: 4, RPCPort: 47999}
	// the old names (anfs-hgiui): ANFSD_NOTIFY=off still off, both said
	if len(s.Warnings) != 2 || !strings.Contains(s.Warnings[0], "ANFS_NOTIFY=off") || !strings.Contains(s.Warnings[1], "ANFSD_NOTIFY_CMD is not read") {
		t.Errorf("warnings %q", s.Warnings)
	}
	s.Warnings = nil
	if !reflect.DeepEqual(s, want) {
		t.Errorf("settings %+v, want %+v", s, want)
	}
	if d := Defaults(); d.StreamMaxAge != 90*24*time.Hour || d.StreamMaxBytes != 1<<30 || d.StagingMaxBytes != 16<<20 || d.DupWindow != 24*time.Hour || d.ShipRate != 100 || d.ShipBurst != 1000 || d.MaxRuns != 2 || !d.Podman || d.RunEventsMax != 1000 || d.ClaudeBare || !d.Notify || d.Warnings != nil ||
		d.DailyUSD != 20 || d.BreakAfter != 3 || d.RunUnits != "process" ||
		!d.Agents || d.AgentsTick != 10*time.Second || d.Agm != "agm" || !d.RPC || d.RPCMax != 16 || d.RPCPort != 0 || !d.Schedule || !d.Watch {
		t.Errorf("defaults %+v", d)
	}
	for k, v := range map[string]string{"ANFSD_AGENTS": "maybe", "ANFSD_AGENTS_TICK": "10ms", "ANFSD_RPC": "yes", "ANFSD_RPC_MAX": "0", "ANFSD_RPC_PORT": "70000", "ANFSD_SCHEDULE": "sometimes", "ANFSD_WATCH": "yes"} {
		if _, err := ParseSettings(map[string]string{k: v}); err == nil || !strings.Contains(err.Error(), k) {
			t.Errorf("%s=%s: %v", k, v, err)
		}
	}
	if _, err := ParseSettings(map[string]string{"ANFSD_STREAM_MAX_BYTES": "lots"}); err == nil {
		t.Error("a bad size parsed")
	}
	for _, v := range []string{"lots", "0"} {
		if _, err := ParseSettings(map[string]string{"ANFSD_STAGING_MAX_BYTES": v}); err == nil || !strings.Contains(err.Error(), "ANFSD_STAGING_MAX_BYTES") {
			t.Errorf("ANFSD_STAGING_MAX_BYTES=%s: %v", v, err)
		}
	}
	if _, err := ParseSettings(map[string]string{"ANFSD_SHIP_RATE": "0"}); err == nil {
		t.Error("a zero rate parsed")
	}
	if _, err := ParseSettings(map[string]string{"ANFSD_MAX_RUNS": "0"}); err == nil {
		t.Error("no runs at all parsed")
	}
	if _, err := ParseSettings(map[string]string{"ANFSD_RUN_EVENTS_MAX": "-1"}); err == nil {
		t.Error("ANFSD_RUN_EVENTS_MAX=-1 parsed")
	}
	if _, err := ParseSettings(map[string]string{"ANFSD_CLAUDE_BARE": "yes"}); err == nil {
		t.Error("ANFSD_CLAUDE_BARE=yes parsed (on or off)")
	}
	if _, err := ParseSettings(map[string]string{"ANFSD_PODMAN": "no"}); err == nil {
		t.Error("ANFSD_PODMAN=no parsed (on or off)")
	}
	// the webhook receiver (internal/hooks): off unless a port
	if d := Defaults(); d.HooksPort != 0 {
		t.Error("hooks on by default")
	}
	if s, err := ParseSettings(map[string]string{"ANFSD_HOOKS_PORT": "4319"}); err != nil || s.HooksPort != 4319 {
		t.Errorf("ANFSD_HOOKS_PORT=4319: %d %v", s.HooksPort, err)
	}
	for _, v := range []string{"0", "70000", "x"} {
		if _, err := ParseSettings(map[string]string{"ANFSD_HOOKS_PORT": v}); err == nil {
			t.Errorf("ANFSD_HOOKS_PORT=%s parsed", v)
		}
	}
	if s, err := ParseSettings(map[string]string{"ANFSD_NOTIFY": "on"}); err != nil || !s.Notify || len(s.Warnings) != 1 {
		t.Errorf("ANFSD_NOTIFY=on: %+v %v (not read, said)", s, err)
	}
	// the kill switches and units (anfs-f03d)
	for k, v := range map[string]string{"ANFSD_DAILY_USD": "0", "ANFSD_BREAKER": "-2", "ANFSD_RUN_UNITS": "docker"} {
		if _, err := ParseSettings(map[string]string{k: v}); err == nil {
			t.Errorf("%s=%s parsed", k, v)
		}
	}
	if s, err := ParseSettings(map[string]string{"ANFSD_DAILY_USD": "off", "ANFSD_BREAKER": "5"}); err != nil || s.DailyUSD != 0 || s.BreakAfter != 5 {
		t.Errorf("%+v %v", s, err)
	}
	_, err = ParseSettings(map[string]string{"ANFSD_RUN_UNITS": "systemd"})
	if (runtime.GOOS == "linux") != (err == nil) {
		t.Errorf("ANFSD_RUN_UNITS=systemd on %s: %v", runtime.GOOS, err)
	}
	if p.Paused != filepath.Join(home, ".local/state/anfsd/paused") {
		t.Errorf("paused %s", p.Paused)
	}
	if p.Runs != filepath.Join(home, ".local/state/anfsd/runs") {
		t.Errorf("runs %s", p.Runs)
	}
}

func TestReadNats(t *testing.T) {
	home := t.TempDir()
	p, _ := PathsFrom(func(k string) string { return map[string]string{"HOME": home}[k] })
	if _, err := ReadNats(p); err == nil {
		t.Fatal("no port file: no error")
	}
	os.MkdirAll(filepath.Join(p.NatsState, "users"), 0o700)
	os.WriteFile(filepath.Join(p.NatsState, "port"), []byte("47222\n"), 0o600)
	os.WriteFile(filepath.Join(p.NatsState, "users", "anfsd"), []byte("abc123\n"), 0o600)
	n, err := ReadNats(p)
	if err != nil {
		t.Fatal(err)
	}
	if n.URL != "nats://127.0.0.1:47222" || n.User != "anfsd" || n.Password != "abc123" {
		t.Errorf("%+v", n)
	}
}

func TestEnvFileTilde(t *testing.T) {
	d := t.TempDir()
	f := filepath.Join(d, "x.env")
	os.WriteFile(f, []byte("A=~/bin\nB=~\nC=x~/y\nD=$HOME/z\n"), 0o644)
	v, err := ReadEnvFile(f, "/h")
	if err != nil {
		t.Fatal(err)
	}
	if v["A"] != "/h/bin" || v["B"] != "/h" || v["C"] != "x~/y" || v["D"] != "$HOME/z" {
		t.Errorf("%v", v)
	}
}
