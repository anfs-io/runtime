package dsmd

import (
	"strings"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/dsmd/dsmdtest"
)

// budget_test: lifeboat's budgets that are dsmd's (its section 11, keel Q4) as failures: a cold
// start with a current index answers its first read in under 1 s; an outside change is visible
// in under 1 s. Best of three (a loaded machine's one slow run is not dsmd's).

func best(t *testing.T, n int, f func() time.Duration) time.Duration {
	t.Helper()
	var min time.Duration
	for i := 0; i < n; i++ {
		d := f()
		if i == 0 || d < min {
			min = d
		}
	}
	return min
}

func TestBudgetColdStart(t *testing.T) {
	b := dsmdtest.Get(t)
	dsmdtest.Run(t, b.Env, b.Dir, "dsm", "index", "--store", b.ID) // the index current
	took := best(t, 3, func() time.Duration {
		t0 := time.Now()
		srv := &Server{Eng: newEngine(t, b, nil)}
		mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","type":"items","where":"state=ready"}`)
		return time.Since(t0)
	})
	t.Logf("cold start to the first answer: %s", took.Round(time.Millisecond))
	if took > time.Second {
		t.Fatalf("cold start %s: the budget is 1 s", took.Round(time.Millisecond))
	}
}

func TestBudgetOutsideChangeVisible(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	loaded(t, e, b)
	file, title := anItem(t, b)
	q := `{"store":"` + b.ID + `","type":"items","keys":"title"}`
	n := 0
	took := best(t, 3, func() time.Duration {
		n++
		mark := " (visible " + strings.Repeat("!", n) + ")"
		retitle(t, b, file, title, title+mark)
		return eventually(t, 5*time.Second, func() bool {
			res, err := call(t, srv, "dsm.record.list", q)
			return err == nil && strings.Contains(string(res), mark)
		})
	})
	t.Logf("an outside change visible in %s", took.Round(time.Millisecond))
	if took > time.Second {
		t.Fatalf("an outside change visible in %s: the budget is 1 s", took.Round(time.Millisecond))
	}
}
