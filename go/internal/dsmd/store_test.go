package dsmd

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/anfs-io/runtime/go/internal/dsmd/dsmdtest"
)

// store_test: a store loaded from dsm's index answers as the tool does: its version, its
// records by each filter dsmd takes (types, front matter values, ids in bulk, keys), its
// questions, the stores; every other shape is not answered here (69).

func TestLoadVersionIsDsms(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	info, err := e.Resolve(context.Background(), b.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	s, err := e.Store(context.Background(), info)
	if err != nil {
		t.Fatal(err)
	}
	sn, release, err := s.Snap()
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var idx struct {
		Result struct {
			Version string `json:"version"`
			Records int    `json:"records"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(b.DsmJSON(t, "index", "--store", b.ID)), &idx); err != nil {
		t.Fatal(err)
	}
	if sn.Version != idx.Result.Version || sn.Records != idx.Result.Records {
		t.Fatalf("version %s (%d records), dsm's %s (%d)", sn.Version, sn.Records, idx.Result.Version, idx.Result.Records)
	}
}

func TestResolveAsTheToolsName(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	ctx := context.Background()
	for _, n := range [][2]string{{b.ID, ""}, {b.Label, ""}, {"sandbox/technical/docs", ""}, {"", "sandbox/technical"}} {
		info, err := e.Resolve(ctx, n[0], n[1])
		if err != nil || info.ID != b.ID {
			t.Fatalf("%v: %v %v", n, info.ID, err)
		}
	}
	if _, err := e.Resolve(ctx, "nope", ""); !errors.Is(err, ErrNoStore) {
		t.Fatalf("nope: %v", err)
	}
	var u unequal
	if _, err := e.Resolve(ctx, b.ID, "sandbox/technical"); !errors.As(err, &u) {
		t.Fatalf("both: %v", err)
	}
}

func TestListEqualsTheTool(t *testing.T) {
	b := dsmdtest.Get(t)
	srv := &Server{Eng: newEngine(t, b, nil)}
	var ids []string
	if err := json.Unmarshal(mustCall(t, srv, "dsm.record.list", `{"store":"`+b.ID+`","type":"items","keys":"id"}`), &[]any{}); err != nil {
		t.Fatal(err)
	}
	var rows []struct{ ID string }
	_ = json.Unmarshal(toolJSON(t, b, nil, "record", "list", "--store", b.ID, "--type=items"), &rows)
	for i := 0; i < len(rows) && i < 30; i += 3 {
		ids = append(ids, rows[i].ID)
	}
	idList := strings.Join(ids, ",")
	cases := []struct {
		params string
		args   []string
	}{
		{`{"store":"` + b.ID + `"}`, nil},
		{`{"store":"` + b.Label + `","type":"items"}`, []string{"--type=items"}},
		{`{"space":"sandbox/technical","type":["item","unit"]}`, []string{"--type=item", "--type=unit"}},
		{`{"store":"` + b.ID + `","type":"items,units","where":"state=ready,active"}`, []string{"--type=items,units", "--where=state=ready,active"}},
		{`{"store":"` + b.ID + `","where":["state=draft","unit_id=ui"]}`, []string{"--where=state=draft", "--where=unit_id=ui"}},
		{`{"store":"` + b.ID + `","where":"tags="}`, []string{"--where=tags="}},
		{`{"store":"` + b.ID + `","where":"id=` + idList + `"}`, []string{"--where=id=" + idList}},
		{`{"store":"` + b.ID + `","keys":"state,title,blocked_by_ids"}`, []string{"--keys=state,title,blocked_by_ids"}},
		{`{"store":"` + b.ID + `","type":"item","keys":"body,state"}`, []string{"--type=item", "--keys=body,state"}},
		{`{"store":"` + b.ID + `","keys":"nothere"}`, []string{"--keys=nothere"}},
		{`{"store":"` + b.ID + `","where":"state=nothere"}`, []string{"--where=state=nothere"}},
		// each place a field is kept (schema.go): a list, a list of ids, a map, a list of maps,
		// a unit's (its kind's table), a key no type declares, an extension key
		{`{"store":"` + b.ID + `","where":"tags=fleet,toolkit"}`, []string{"--where=tags=fleet,toolkit"}},
		{`{"store":"` + b.ID + `","where":["blocked_by_ids=","needs=person"]}`, []string{"--where=blocked_by_ids=", "--where=needs=person"}},
		{`{"store":"` + b.ID + `","where":"generated="}`, []string{"--where=generated="}},
		{`{"store":"` + b.ID + `","where":"refs="}`, []string{"--where=refs="}},
		{`{"store":"` + b.ID + `","type":"units","where":"state=active,done"}`, []string{"--type=units", "--where=state=active,done"}},
		{`{"store":"` + b.ID + `","where":"nothere="}`, []string{"--where=nothere="}},
		{`{"store":"` + b.ID + `","where":"x-nothere=1"}`, []string{"--where=x-nothere=1"}},
		{`{"store":"` + b.ID + `","keys":"generated,refs,tags,needs"}`, []string{"--keys=generated,refs,tags,needs"}},
	}
	for _, c := range cases {
		got := mustCall(t, srv, "dsm.record.list", c.params)
		equal(t, c.params, got, toolJSON(t, b, nil, append([]string{"record", "list", "--store", b.ID}, c.args...)...))
	}
	// the records' links: the ui's address as dsm reads it (the environment over its settings)
	env := dsmdtest.SetEnv(b.Env, "ANFS_DSM_UI_URL", "http://ui.example.invalid/")
	srvU := &Server{Eng: newEngine(t, b, func(e *Engine) { e.Env = env })}
	got := mustCall(t, srvU, "dsm.record.list", `{"store":"`+b.ID+`","type":"units"}`)
	want := toolJSON(t, b, env, "record", "list", "--store", b.ID, "--type=units")
	equal(t, "with the ui's address", got, want)
	if !strings.Contains(string(got), `http://ui.example.invalid/sandbox/technical/units/`) {
		t.Fatalf("no links: %.200s", got)
	}
}

func TestNotAnsweredHere(t *testing.T) {
	b := dsmdtest.Get(t)
	srv := &Server{Eng: newEngine(t, b, nil)}
	s := `"store":"` + b.ID + `"`
	for _, p := range []string{`{}`, `{"store":"nope"}`, `{` + s + `,"space":"sandbox/technical"}`, `{` + s + `,"up":true}`,
		`{` + s + `,"at":"HEAD~1"}`, `{` + s + `,"sql":"x.sql"}`, `{` + s + `,"limit":"5"}`, `{` + s + `,"sort":"id"}`,
		`{` + s + `,"title":"x*"}`, `{` + s + `,"dir":"/tmp"}`, `{` + s + `,"keys":"git"}`, `{` + s + `,"keys":"items:body"}`,
		`{` + s + `,"type":"nope"}`, `{` + s + `,"type":"it*"}`, `{` + s + `,"where":"bad"}`, `{` + s + `,"where":"state=a,,b"}`,
		`{` + s + `,"store":1}`, `{` + s + `,"view":"nope"}`, `{` + s + `,"view":"dsm","type":"items"}`} {
		if _, e := call(t, srv, "dsm.record.list", p); e == nil || e.Code != CodeUnavailable {
			t.Errorf("%s: %v, want 69", p, e)
		}
	}
	for _, m := range []string{"dsm.record.show", "dsm.record.resolve", "dsm.store.show", "dsm.index"} {
		if _, e := call(t, srv, m, `{`+s+`,"ref":"x"}`); e == nil || e.Code != CodeUnavailable {
			t.Errorf("%s: %v, want 69", m, e)
		}
	}
	for _, p := range []string{`{` + s + `,"state":"nope"}`, `{` + s + `,"id":"nope"}`, `{` + s + `,"id":"x:y"}`} {
		if _, e := call(t, srv, "dsm.question.list", p); e == nil || e.Code != CodeUnavailable {
			t.Errorf("question %s: %v, want 69", p, e)
		}
	}
}

func TestQuestionsEqualTheTool(t *testing.T) {
	b := dsmdtest.Get(t)
	srv := &Server{Eng: newEngine(t, b, nil)}
	all := mustCall(t, srv, "dsm.question.list", `{"store":"`+b.ID+`"}`)
	equal(t, "every question", all, toolJSON(t, b, nil, "question", "list", "--store", b.ID))
	var qs []struct {
		RecordID string `json:"record_id"`
	}
	_ = json.Unmarshal(all, &qs)
	if len(qs) == 0 {
		t.Skip("the store has no questions")
	}
	id := qs[len(qs)-1].RecordID
	equal(t, "a record's", mustCall(t, srv, "dsm.question.list", `{"store":"`+b.ID+`","id":"`+id+`"}`),
		toolJSON(t, b, nil, "question", "list", "--store", b.ID, id))
	equal(t, "by state", mustCall(t, srv, "dsm.question.list", `{"space":"sandbox/technical","state":"open,answered"}`),
		toolJSON(t, b, nil, "question", "list", "--space", "sandbox/technical", "--state", "open,answered"))
}

func TestStoresEqualTheTool(t *testing.T) {
	b := dsmdtest.Get(t)
	srv := &Server{Eng: newEngine(t, b, nil)}
	equal(t, "every store", mustCall(t, srv, "dsm.store.list", `{}`), toolJSON(t, b, nil, "store", "list"))
	equal(t, "one", mustCall(t, srv, "dsm.store.list", `{"store":"`+b.Label+`"}`), toolJSON(t, b, nil, "store", "list", "--store", b.Label))
	org := &Server{Eng: newEngine(t, b, func(e *Engine) { e.Scope = Scope{Kind: "organisation"} })}
	if _, e := call(t, org, "dsm.store.list", `{}`); e == nil || e.Code != CodeUnavailable {
		t.Fatalf("every store in scope organisation: %v, want 69", e)
	}
	if _, e := call(t, srv, "dsm.store.list", `{"kind":"docs"}`); e == nil || e.Code != CodeUnavailable {
		t.Fatalf("a filter: %v, want 69", e)
	}
}

func TestIndexListGivesTheVersions(t *testing.T) {
	b := dsmdtest.Get(t)
	e := newEngine(t, b, nil)
	srv := &Server{Eng: e}
	// not loaded yet: absent (its load started), never waited for
	var v struct {
		Versions map[string]string `json:"versions"`
	}
	_ = json.Unmarshal(mustCall(t, srv, "dsm.index.list", `{"stores":["`+b.Label+`"]}`), &v)
	info, _ := e.Resolve(context.Background(), b.ID, "")
	if _, err := e.Store(context.Background(), info); err != nil {
		t.Fatal(err)
	}
	_ = json.Unmarshal(mustCall(t, srv, "dsm.index.list", `{"stores":["`+b.Label+`","sandbox/technical","nope"],"up":true}`), &v)
	var idx struct {
		Result struct {
			Version string `json:"version"`
		} `json:"result"`
	}
	_ = json.Unmarshal([]byte(b.DsmJSON(t, "index", "--store", b.ID)), &idx)
	if v.Versions[b.Label] != idx.Result.Version || v.Versions["sandbox/technical"] != idx.Result.Version {
		t.Fatalf("versions %v, dsm's %s", v.Versions, idx.Result.Version)
	}
	if _, ok := v.Versions["nope"]; ok || len(v.Versions) != 2 {
		t.Fatalf("versions %v: one store, named twice", v.Versions)
	}
}
