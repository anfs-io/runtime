package supervise

// Runs as transient systemd units (anfs-3cvx decision 4, anfs-f03d). On Linux, with
// ANFS_ANFSD_RUN_UNITS=systemd, a run is started by `systemd-run --user --wait` as the unit
// anfs-run-<run id>: the whole tree the agent starts (subagents, tools) is one cgroup that a
// stop or a timeout kills as a whole (KillMode=control-group), RuntimeMaxSec backs anfsd's own
// timer, and the name finds the run again. The systemd-run client is the child anfsd waits on
// (its pid recorded and adopted as before); the unit's environment is the run's, passed with
// --setenv (a --user unit inherits nothing of the client's), its output appended to out.log by
// systemd, stdin null. macOS, and ANFS_ANFSD_RUN_UNITS=process (the default), keep process groups.
//
// The next step (anfs-xfuc) is caps (MemoryMax, CPUQuota, TasksMax) and the system service under
// a dedicated user; nothing here assumes the --user manager beyond --user itself.

import (
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// UnitsSystemd is ANFS_ANFSD_RUN_UNITS=systemd.
const UnitsSystemd = "systemd"

// UnitName is a run's unit: anfs-run-<run id>.service.
func UnitName(id string) string { return "anfs-run-" + id + ".service" }

// UnitArgv is the systemd-run command line that starts argv as the run's unit.
func UnitArgv(systemdRun, unit, cwd string, env []string, outLog string, timeout, grace time.Duration, argv []string) []string {
	secs := func(d time.Duration) string { return strconv.Itoa(int((d + time.Second - 1) / time.Second)) }
	a := []string{systemdRun, "--user", "--unit=" + unit, "--collect", "--quiet", "--wait",
		"--service-type=exec", "--working-directory=" + cwd,
		"-p", "KillMode=control-group",
		"-p", "TimeoutStopSec=" + secs(grace),
		"-p", "RuntimeMaxSec=" + secs(timeout+grace),
		"-p", "StandardInput=null",
		"-p", "StandardOutput=append:" + outLog,
		"-p", "StandardError=append:" + outLog,
	}
	for _, kv := range env {
		if strings.Contains(kv, "=") {
			a = append(a, "--setenv="+kv)
		}
	}
	return append(append(a, "--"), argv...)
}

// unitClientEnv: the systemd-run client's own environment, what it needs to reach the user
// manager (none of it reaches the unit)
func unitClientEnv(env []string) []string {
	var out []string
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "PATH", "HOME", "USER", "LOGNAME", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS", "LANG":
			out = append(out, kv)
		}
	}
	return out
}

// killRun signals a run: its unit's every process (systemctl --user kill), or its process group
func (s *Supervisor) killRun(r *Record, sig syscall.Signal) {
	if r.Unit == "" {
		syscall.Kill(-r.Pgid, sig)
		return
	}
	name := map[syscall.Signal]string{syscall.SIGTERM: "SIGTERM", syscall.SIGKILL: "SIGKILL"}[sig]
	if name == "" {
		name = strconv.Itoa(int(sig))
	}
	c := exec.Command(s.Systemctl, "--user", "kill", "--kill-whom=all", "--signal="+name, r.Unit)
	c.Env = unitClientEnv(s.Env)
	if out, err := c.CombinedOutput(); err != nil {
		s.Logf("run %s: systemctl kill %s %s: %v %s", r.ID, name, r.Unit, err, strings.TrimSpace(string(out)))
	}
}

// budgetFor: what the harness may spend in this attempt (--max-budget-usd): the allowance the
// gate left it, else the rule's budget
func budgetFor(r *Record) float64 {
	if r.BudgetLeft > 0 {
		return r.BudgetLeft
	}
	return r.BudgetUSD
}
