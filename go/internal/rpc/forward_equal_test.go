package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anfs-io/runtime/go/internal/dsmd"
	"github.com/anfs-io/runtime/go/internal/dsmd/dsmdtest"
)

// forward_equal_test, the down test (keel's "How a read flows"): the store engine's reads through
// anfsd answer the same with dsmd up (forwarded, then kept) and down (the tool's run), and as the
// tool's own --json; on dsmdtest's sandbox of a store copy (DSMD_TEST_STORE; skipped without),
// the real dsm and anfs's method table there, the table's served-by and cache declarations as
// the kernel's (contract 1) added to it here until the kernel's branch emits them.

func TestMain(m *testing.M) {
	code := m.Run()
	dsmdtest.Cleanup()
	os.Exit(code)
}

func TestForwardEqualsTheTool(t *testing.T) {
	b := dsmdtest.Get(t)
	dir := t.TempDir()
	sock := filepath.Join(shortTemp(t), "d", "dsmd.sock")
	// the sandbox's own method table, with contract 1's declarations
	var table map[string]any
	if err := json.Unmarshal([]byte(dsmdtest.Run(t, b.Env, b.Dir, "anfs", "__rpctable")), &table); err != nil {
		t.Fatal(err)
	}
	served := map[string]bool{"dsm.record.list": true, "dsm.record.show": true, "dsm.record.resolve": true,
		"dsm.index": true, "dsm.store.list": true, "dsm.store.show": true, "dsm.question.list": true}
	for _, m := range table["discover"].(map[string]any)["methods"].([]any) {
		mm := m.(map[string]any)
		if served[mm["name"].(string)] {
			mm["x-anfs-served-by"] = "dsmd"
			mm["x-anfs-cache"] = "store"
		}
	}
	table["servers"] = map[string]any{"dsmd": map[string]any{"socket": sock}}
	table["watch"] = []any{}
	tb, _ := json.Marshal(table)
	os.WriteFile(filepath.Join(dir, "table.json"), tb, 0o644)
	os.WriteFile(filepath.Join(dir, "anfs"), []byte(fakeAnfs), 0o755)
	srv := &Server{Anfs: filepath.Join(dir, "anfs"), Env: append(append([]string(nil), b.Env...), "DIR="+dir),
		Timeout: 60 * time.Second, Tmp: dir, Logf: t.Logf, CheckEvery: time.Hour}
	if err := srv.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	if srv.table.Methods["dsm.record.list"].ServedBy != "dsmd" {
		t.Fatal("dsm.record.list is not served by dsmd in the table")
	}
	// dsmd up, its scope host
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	eng := &dsmd.Engine{Env: b.Env, Scope: dsmd.Scope{Kind: "host"}, Logf: t.Logf}
	eng.Start(ctx)
	defer eng.Close()
	closeL, err := (&dsmd.Server{Eng: eng}).Listen(ctx, sock)
	if err != nil {
		t.Fatal(err)
	}
	reqs := []struct {
		method, params string
		args           []string
	}{
		{"dsm.record.list", `{"store":"` + b.ID + `"}`, []string{"record", "list", "--store=" + b.ID}},
		{"dsm.record.list", `{"store":"` + b.Label + `","type":"items","where":["state=ready,active"],"keys":"title,state,unit_id"}`,
			[]string{"record", "list", "--store=" + b.Label, "--type=items", "--where=state=ready,active", "--keys=title,state,unit_id"}},
		{"dsm.record.list", `{"space":"sandbox/technical","type":"units"}`, []string{"record", "list", "--space=sandbox/technical", "--type=units"}},
		{"dsm.question.list", `{"store":"` + b.ID + `","state":"open,answered"}`, []string{"question", "list", "--store=" + b.ID, "--state=open,answered"}},
		{"dsm.store.list", `{"store":"` + b.ID + `"}`, []string{"store", "list", "--store=" + b.ID}},
	}
	// wim's view, once the box's dsm has --view (the kernel's contract 5)
	if _, err := dsmdtest.Try(b.Env, b.Dir, "dsm", "view", "list", "--json"); err == nil {
		reqs = append(reqs, struct {
			method, params string
			args           []string
		}{"dsm.record.list", `{"store":"` + b.ID + `","view":"wim","where":["state=ready,draft","tags="],"keys":"id,state,nope"}`,
			[]string{"record", "list", "--store=" + b.ID, "--view=wim", "--where=state=ready,draft", "--where=tags=", "--keys=id,state,nope"}})
	} else {
		t.Log("dsm has no --view yet: no view read")
	}
	ask := func(i int, method, params string) string {
		out := (&fixture{srv: srv}).serve(t, "read", req(i, method, params))
		if len(out) != 1 {
			t.Fatalf("%s %s: %d lines", method, params, len(out))
		}
		return resultOf(t, out[0])
	}
	// the store loaded first (a forward never waits past its timeout for a first load)
	if info, err := eng.Resolve(ctx, b.ID, ""); err != nil {
		t.Fatal(err)
	} else if _, err := eng.Store(ctx, info); err != nil {
		t.Fatal(err)
	}
	up := make([]string, len(reqs))
	for i, r := range reqs {
		up[i] = ask(i, r.method, r.params)
	}
	st := srv.Stats()
	if st.Forwarded != int64(len(reqs)) || st.ForwardRefused != 0 {
		t.Fatalf("stats with dsmd up: %+v", st)
	}
	// the same again: kept by version
	for i, r := range reqs {
		if again := ask(i, r.method, r.params); again != up[i] {
			t.Fatalf("%s %s: kept answer differs", r.method, r.params)
		}
	}
	if st := srv.Stats(); st.CacheHits != int64(len(reqs)) {
		t.Fatalf("stats after the same reads: %+v", st)
	}
	// dsmd down: the tool's runs, the same answers; and the tool's own --json
	closeL()
	cancel()
	os.Remove(sock)
	for i, r := range reqs {
		down := ask(100+i, r.method, r.params)
		if down != up[i] {
			t.Fatalf("%s %s: dsmd's answer is not the tool's\n up:   %.300s\n down: %.300s", r.method, r.params, up[i], down)
		}
		want := bytes.TrimSpace([]byte(dsmdtest.Run(t, b.Env, b.Dir, "dsm", append(r.args, "--json")...)))
		if !bytes.Equal([]byte(down), want) {
			t.Fatalf("%s %s: anfsd's run is not the tool's --json", r.method, r.params)
		}
	}
	if st := srv.Stats(); st.ForwardRefused != int64(len(reqs)) {
		t.Fatalf("stats with dsmd down: %+v", st)
	}
}
