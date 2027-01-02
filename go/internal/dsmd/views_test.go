package dsmd

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anfs-io/runtime/go/internal/dsmd/dsmdtest"
)

// views_test: dsm's declared views over the snapshot (contract 5: its item engine's
// commands/item-views.sql, rows itm_list_json) equal the same SQL run by dsm over the index on
// disk (dsm record list --sql of the view's file, then SELECT json FROM its rows ORDER BY n) on
// every item; --where over the rows' JSON (the ids of a preload, a state) and --keys picked from
// them; and dsm record list --view dsm --json itself.

// dsmView is the view tool declares, as the box's dsm view list gives it (the test fails without)
func dsmView(t *testing.T, b *dsmdtest.Box, tool string) View {
	t.Helper()
	var vs []View
	if err := json.Unmarshal([]byte(dsmdtest.Run(t, b.Env, b.Dir, "dsm", "view", "list", "--json")), &vs); err != nil {
		t.Fatal(err)
	}
	for _, v := range vs {
		if v.Tool == tool {
			return v
		}
	}
	t.Fatalf("dsm view list: no view %s", tool)
	return View{}
}

// viaSQL is the view's rows as dsm's --sql prints them (a row's json a line), as one array
func viaSQL(t *testing.T, b *dsmdtest.Box, v View) []json.RawMessage {
	t.Helper()
	sql, err := os.ReadFile(v.File)
	if err != nil {
		t.Fatal(err)
	}
	f := filepath.Join(t.TempDir(), "q.sql")
	if err := os.WriteFile(f, append(sql, []byte("\nSELECT json FROM "+v.Rows+" ORDER BY n;\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	out := dsmdtest.Run(t, b.Env, b.Dir, "dsm", "record", "list", "--store", b.ID, "--sql", f)
	var rows []json.RawMessage
	for _, l := range strings.Split(strings.TrimRight(out, "\n"), "\n") {
		if l != "" {
			rows = append(rows, json.RawMessage(l))
		}
	}
	return rows
}

func rowsOf(t *testing.T, raw json.RawMessage) []json.RawMessage {
	t.Helper()
	var rows []json.RawMessage
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("rows: %v: %.200s", err, raw)
	}
	return rows
}

func sameRows(t *testing.T, what string, got, want []json.RawMessage) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d rows, dsm's %d", what, len(got), len(want))
	}
	for i := range got {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("%s: row %d differs\n dsmd: %.400s\n dsm:  %.400s", what, i, got[i], want[i])
		}
	}
}

func TestViewsEqualTheSQLOnEveryItem(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	want := viaSQL(t, b, dsmView(t, b, "dsm"))
	if len(want) == 0 {
		t.Fatal("the view has no rows")
	}
	got := rowsOf(t, mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","view":"dsm"}`))
	sameRows(t, "every item", got, want)

	// a preload's ids, in the view's order
	var ids []string
	var pick []json.RawMessage
	byState := map[string][]json.RawMessage{}
	for i, r := range want {
		var o struct {
			ID    string  `json:"id"`
			State *string `json:"state"`
		}
		_ = json.Unmarshal(r, &o)
		if i%7 == 0 {
			ids = append(ids, o.ID)
			pick = append(pick, r)
		}
		if o.State != nil {
			byState[*o.State] = append(byState[*o.State], r)
		}
	}
	got = rowsOf(t, mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","view":"dsm","where":"id=`+strings.Join(ids, ",")+`"}`))
	sameRows(t, "a preload's ids", got, pick)
	got = rowsOf(t, mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","view":"dsm","where":["state=ready"]}`))
	sameRows(t, "state=ready", got, byState["ready"])
	// keys: those of each row only
	got = rowsOf(t, mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","view":"dsm","keys":"id,state"}`))
	if len(got) != len(want) {
		t.Fatalf("keys: %d rows", len(got))
	}
	var o map[string]any
	_ = json.Unmarshal(got[0], &o)
	if len(o) != 2 || o["id"] == nil {
		t.Fatalf("keys id,state: %s", got[0])
	}

	// dsm record list --view dsm --json itself, on every item: --where (a scalar, a list's one
	// value, KEY=, two ANDed, true as 1, a glob-looking value matched as it is) and --keys (in the
	// order asked, a missing key null, a key twice, none: {})
	idw := "id=" + strings.Join(ids, ",")
	for _, c := range []struct {
		where []string
		keys  string
	}{
		{nil, ""},
		{[]string{idw}, ""},
		{[]string{"state=ready"}, ""},
		{[]string{"state=ready,draft"}, ""},
		{[]string{"tags=fleet"}, ""},
		{[]string{"tags=fleet,toolkit"}, ""},
		{[]string{"unit_id="}, ""},
		{[]string{"tags="}, ""},
		{[]string{"needs="}, ""},
		{[]string{"state=ready", "tags=fleet"}, ""},
		{[]string{"tags=fleet", "unit_id="}, ""},
		{[]string{"blocked=1"}, ""},
		{[]string{"blocked=true"}, ""},
		{[]string{"merged=0"}, ""},
		{[]string{"id=" + ids[0][:len(ids[0])-1] + "*"}, ""},
		{[]string{"state=re?dy,[d]raft"}, ""},
		{[]string{"title=*"}, ""},
		{nil, "id,state,blocked"},
		{nil, "state,id,nope"},
		{nil, "id,id"},
		{nil, ","},
		{[]string{"state=ready", "tags="}, "id,tags,unit_id,nope"},
	} {
		p := map[string]any{"store": b.ID, "view": "dsm"}
		args := []string{"record", "list", "--store", b.ID, "--view", "dsm"}
		if c.where != nil {
			p["where"] = c.where
			for _, w := range c.where {
				args = append(args, "--where", w)
			}
		}
		if c.keys != "" {
			p["keys"] = c.keys
			args = append(args, "--keys", c.keys)
		}
		pj, _ := json.Marshal(p)
		want := toolJSON(t, b, nil, args...)
		equal(t, string(pj), mustCall(t, srv, "dsm.record.list", string(pj)), want)
		t.Logf("%s: %d rows, equal", pj, len(rowsOf(t, want)))
	}
}

// A kind's view (a package's meta.dsm.view kinds: dsm.units, dsm document list --kind unit's
// rows; anfs-a58qo) answered as dsm record list --view dsm.units --json answers it: every unit, and
// a preload's units by --where id=.
func TestAKindsViewEqualsTheTools(t *testing.T) {
	b := dsmdtest.Get(t)
	dsmView(t, b, "dsm.units")
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	want := toolJSON(t, b, nil, "record", "list", "--store", b.ID, "--view", "dsm.units")
	rows := rowsOf(t, want)
	if len(rows) == 0 {
		t.Fatal("the store has no units")
	}
	equal(t, "every unit", mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","view":"dsm.units"}`), want)
	var units []string
	for i, r := range rows {
		var o struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(r, &o)
		if i%3 == 0 && o.ID != "" {
			units = append(units, o.ID)
		}
	}
	if len(units) == 0 {
		t.Fatalf("the units' rows have no id: %.200s", rows[0])
	}
	w := "id=" + strings.Join(units, ",")
	want = toolJSON(t, b, nil, "record", "list", "--store", b.ID, "--view", "dsm.units", "--where", w)
	equal(t, w, mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","view":"dsm.units","where":["`+w+`"]}`), want)
	t.Logf("%d units, %d by %s: equal", len(rows), len(rowsOf(t, want)), w)
}
