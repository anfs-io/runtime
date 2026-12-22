package supervise

// The kill switches (anfs-f03d; anfs-3cvx decision 7: in anfsd, no proxy). Checked by the
// scheduler before every start, so they hold runs back without dropping them:
//
//   - the pause flag: a file (ANFSD_STATE_HOME/paused, one line: who paused and why). While it
//     is there no run starts; what is queued waits. agm pause writes it, resume removes
//     it and sends SIGHUP (a reload wakes the scheduler). The circuit breaker writes it too.
//   - the circuit breaker: BreakAfter runs failing in a row on this machine (exit, timeout, spawn,
//     job) pause dispatch. A completed run resets the count; so does a resume.
//   - the budget per event: what every run of one event cost (retries and redispatches included:
//     claude's --max-budget-usd counts only its own process) is summed; a run whose event has
//     spent its rule's budget_usd is rejected (budget), and a run that starts gets only what is
//     left as its --max-budget-usd.
//   - the daily ceiling: the spend of the last 24 h on this machine, plus what the working runs may
//     still spend (their budget), plus what the next run may spend, stays under DailyUSD; else
//     nothing starts until older spend rolls out of the window.
//
// What a run cost is its harness's own figure (claude's total_cost_usd, harness.UsageOf); a run
// with a budget whose harness said nothing (killed before its result) is charged its whole
// allowance (cost_estimated), so an unknown never counts as free.

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/anfs-io/runtime/go/internal/harness"
)

// Day is the daily ceiling's window.
const Day = 24 * time.Hour

// OtherSpendCheck is how often a scheduler held by the ceiling looks again when OtherSpend counts
// (that spend's age is not the ledger's)
var OtherSpendCheck = 10 * time.Minute

type spend struct {
	at    time.Time
	event string
	usd   float64
}

// Paused is the pause flag's line ("" when dispatch is not paused).
func (s *Supervisor) Paused() string {
	if s.PauseFile == "" {
		return ""
	}
	b, err := os.ReadFile(s.PauseFile)
	if err != nil {
		return ""
	}
	line := strings.TrimSpace(strings.SplitN(string(b), "\n", 2)[0])
	if line == "" {
		line = "paused"
	}
	return line
}

// Pause writes the pause flag (unless it is there): since <time> by <who>: <why>.
func (s *Supervisor) Pause(by, why string) bool {
	if s.PauseFile == "" || s.Paused() != "" {
		return false
	}
	os.MkdirAll(filepath.Dir(s.PauseFile), 0o700)
	line := fmt.Sprintf("since %s by %s: %s\n", now(), by, why)
	if err := os.WriteFile(s.PauseFile, []byte(line), 0o600); err != nil {
		s.Logf("dispatch: the pause flag not written: %v", err)
		return false
	}
	s.Logf("dispatch paused by %s: %s", by, why)
	return true
}

// spent: what the event's runs cost; daySpent: this machine's spend since t (s.mu held)
func (s *Supervisor) spent(event string) float64 {
	var sum float64
	for _, e := range s.ledger {
		if e.event == event {
			sum += e.usd
		}
	}
	return sum
}

func (s *Supervisor) daySpent(t time.Time) float64 {
	var sum float64
	if s.OtherSpend != nil {
		sum = s.OtherSpend(t)
	}
	for _, e := range s.ledger {
		if !e.at.Before(t) {
			sum += e.usd
		}
	}
	return sum
}

// reserved: what the working runs may still spend (their allowance at start; s.mu held)
func (s *Supervisor) reserved() float64 {
	var sum float64
	for _, v := range s.inflight {
		sum += v
	}
	return sum
}

// Spend is this machine's spend in the last 24 h, what the working runs may still spend, and the
// ceiling (0: none): anfs bus status's dispatch row, through anfsd's log and run records.
func (s *Supervisor) Spend() (day, reserved, ceiling float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.daySpent(time.Now().Add(-Day)), s.reserved(), s.DailyUSD
}

// gate is the scheduler's check before it starts r (s.mu held): "" to start it; "wait" to start
// nothing more now (paused, or the ceiling), r staying queued; "budget" with why to reject it.
func (s *Supervisor) gate(r *Record) (verdict, why string) {
	if p := s.Paused(); p != "" {
		if s.saidPaused != p {
			s.saidPaused = p
			s.Logf("dispatch paused (%s): %d runs wait", p, len(s.queue))
		}
		s.wasPaused = true
		return "wait", p
	}
	if s.wasPaused {
		s.wasPaused, s.saidPaused, s.fails = false, "", 0
		s.Logf("dispatch resumed")
	}
	allow := 0.0
	if r.BudgetUSD > 0 {
		spent := s.spent(r.Event)
		if spent >= r.BudgetUSD-0.005 {
			return "budget", fmt.Sprintf("the event's runs spent %.2f USD of budget_usd %.2f", spent, r.BudgetUSD)
		}
		allow = r.BudgetUSD - spent
	}
	if s.DailyUSD > 0 {
		day := s.daySpent(time.Now().Add(-Day))
		if day+s.reserved()+allow > s.DailyUSD {
			why := fmt.Sprintf("daily ceiling %.2f USD: %.2f spent in 24 h, %.2f held by working runs, %.2f for run %s", s.DailyUSD, day, s.reserved(), allow, r.ID)
			if s.saidCeiling != r.ID {
				s.saidCeiling = r.ID
				s.Logf("dispatch waits: %s", why)
			}
			s.wakeWhenSpendAges()
			return "wait", why
		}
	}
	r.BudgetLeft = allow
	return "", ""
}

// wakeWhenSpendAges: the scheduler runs again when the oldest spend in the window leaves it
func (s *Supervisor) wakeWhenSpendAges() {
	cut := time.Now().Add(-Day)
	var oldest time.Time
	for _, e := range s.ledger {
		if !e.at.Before(cut) && (oldest.IsZero() || e.at.Before(oldest)) {
			oldest = e.at
		}
	}
	if s.ceilingTimer != nil {
		return
	}
	wait := time.Until(oldest.Add(Day)) + time.Second
	switch {
	case !oldest.IsZero() && (s.OtherSpend == nil || wait < OtherSpendCheck):
	case s.OtherSpend != nil:
		// the long-running agents' spend ages out of the window too: look again in a while
		wait = OtherSpendCheck
	default:
		return
	}
	s.ceilingTimer = time.AfterFunc(wait, func() {
		s.mu.Lock()
		s.ceilingTimer = nil
		s.mu.Unlock()
		s.signal()
	})
}

// charge: what the attempt that just ended cost (its harness's figure, else its whole allowance
// when it had one), added to the run and the ledger
func (s *Supervisor) charge(r *Record) {
	u := harness.UsageOf(r.Harness, s.outputFrom(r, r.OutFrom))
	usd, err := strconv.ParseFloat(u.CostUSD, 64)
	switch {
	case err == nil && usd >= 0:
	case r.BudgetLeft > 0:
		usd, r.CostEstimated = r.BudgetLeft, true
	default:
		usd = 0
	}
	s.mu.Lock()
	delete(s.inflight, r.ID)
	if usd > 0 {
		r.CostUSD += usd
		s.ledger = append(s.ledger, spend{at: time.Now(), event: r.Event, usd: usd})
	}
	s.mu.Unlock()
	s.writeSpend()
}

// SpendState is dispatch.json: this machine's spend in the last 24 h, what the working runs may still
// spend, and the ceiling (0: none), as anfsd last counted them (anfs bus status's dispatch row)
type SpendState struct {
	DayUSD      float64 `json:"day_usd"`
	ReservedUSD float64 `json:"reserved_usd"`
	CeilingUSD  float64 `json:"ceiling_usd"`
	At          string  `json:"at"`
}

// writeSpend writes SpendFile (temp file and rename), at start, when a run starts and when one
// is charged
func (s *Supervisor) writeSpend() {
	if s.SpendFile == "" {
		return
	}
	day, reserved, ceiling := s.Spend()
	b, _ := json.Marshal(SpendState{DayUSD: round4(day), ReservedUSD: round4(reserved), CeilingUSD: ceiling, At: now()})
	tmp := s.SpendFile + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err == nil {
		err = os.Rename(tmp, s.SpendFile)
		if err != nil {
			s.Logf("dispatch: %s not written: %v", s.SpendFile, err)
		}
	}
}

func round4(f float64) float64 { return math.Round(f*10000) / 10000 }

// breaker counts the failures in a row, and pauses dispatch at BreakAfter
func (s *Supervisor) breaker(r *Record, state, reason string) {
	if s.BreakAfter <= 0 {
		return
	}
	s.mu.Lock()
	switch {
	case state == Completed:
		s.fails = 0
	case state == Failed && (reason == "exit" || reason == "timeout" || reason == "spawn" || reason == "job"):
		s.fails++
	}
	n := s.fails
	s.mu.Unlock()
	if n >= s.BreakAfter {
		if s.Pause("anfsd", fmt.Sprintf("breaker: %d runs failed in a row, the last %s (%s, %s); agm resume", n, r.ID, r.Rule, reason)) {
			s.mu.Lock()
			s.fails = 0
			s.mu.Unlock()
		}
	}
}

// outputFrom: out.log from offset on (one attempt's output), its last 4 MiB
func (s *Supervisor) outputFrom(r *Record, off int64) []byte {
	f, err := os.Open(filepath.Join(s.Store.RunDir(r.ID), "out.log"))
	if err != nil {
		return nil
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil
	}
	if st.Size()-off > 4<<20 {
		off = st.Size() - 4<<20
	}
	if off > 0 {
		f.Seek(off, 0)
	}
	b := make([]byte, st.Size()-off)
	n, _ := io.ReadFull(f, b)
	return b[:n]
}

// ledgerFrom: the spend the records hold (Open)
func ledgerFrom(recs []*Record) []spend {
	var out []spend
	for _, r := range recs {
		if r.CostUSD <= 0 {
			continue
		}
		at, err := time.Parse(time.RFC3339, r.Ended)
		if err != nil {
			if at, err = time.Parse(time.RFC3339, r.Started); err != nil {
				at = time.Now()
			}
		}
		out = append(out, spend{at: at, event: r.Event, usd: r.CostUSD})
	}
	return out
}
