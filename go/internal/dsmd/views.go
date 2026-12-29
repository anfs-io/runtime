package dsmd

import (
	"context"
	"os"
	"regexp"
	"strings"
)

// The tools' declared views over the index (keel's contract 5, lifeboat Q2 b): a tool's SQL
// (wim's views.sql: its rules) and the view whose rows a list gives (wim_list_json: columns n, id,
// json). `dsm record list --view <tool>` runs it over the index on disk; dsmd runs the same SQL
// over its snapshot, read at start from `dsm view list --json` and again when a file changes, so
// dsm.record.list {view: <tool>} answers equal: the view's rows' objects in n's order, --where
// and --keys over each row's JSON.

// View is one declared view, as dsm view list --json gives it.
type View struct {
	Tool    string `json:"tool"`
	Package string `json:"package"`
	File    string `json:"file"` // the SQL's absolute path
	Rows    string `json:"rows"` // the view whose rows the list gives
}

type viewSet struct {
	views  []View
	sql    map[string]string
	stamps map[string]stamp
}

var reIdent = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func (v *viewSet) stale() bool {
	for p, s := range v.stamps {
		if stampOf(p) != s {
			return true
		}
	}
	return false
}

// view is the tool's declared view and its SQL; read again when its file changed or the tool
// declares none yet (a package installed since).
func (e *Engine) view(ctx context.Context, tool string) (View, string, error) {
	e.viewMu.Lock()
	defer e.viewMu.Unlock()
	for again := false; ; again = true {
		if e.views == nil || again || e.views.stale() {
			vs, err := e.loadViews(ctx)
			if err != nil {
				return View{}, "", err
			}
			e.views = vs
		}
		for _, v := range e.views.views {
			if v.Tool == tool {
				return v, e.views.sql[v.File], nil
			}
		}
		if again {
			return View{}, "", unequal("view " + tool + ": no tool declares it here")
		}
	}
}

func (e *Engine) loadViews(ctx context.Context) (*viewSet, error) {
	var vs []View
	var err error
	if e.Views != nil {
		vs, err = e.Views(ctx)
	} else if err = e.dsm(ctx, &vs, "view", "list"); err != nil {
		// a dsm with no views: none declared (every view read is the tool's)
		vs, err = nil, nil
	}
	if err != nil {
		return nil, err
	}
	set := &viewSet{sql: map[string]string{}, stamps: map[string]stamp{}}
	for _, v := range vs {
		if v.Tool == "" || !reIdent.MatchString(v.Rows) {
			continue
		}
		st := stampOf(v.File)
		b, err := os.ReadFile(v.File)
		if err != nil {
			continue
		}
		set.stamps[v.File] = st
		set.sql[v.File] = string(b)
		set.views = append(set.views, v)
	}
	return set, nil
}

// ViewQuery is a dsm.record.list {view: <tool>}: --where and --keys over the view's rows' JSON.
type ViewQuery struct {
	Tool  string
	Where []Where
	Keys  []string
}

// ViewList is dsm record list --view <tool> --json's array over the snapshot.
func (s *Store) ViewList(ctx context.Context, sn *Snapshot, q ViewQuery) (string, error) {
	v, script, err := s.eng.view(ctx, q.Tool)
	if err != nil {
		return "", err
	}
	i := s.Info()
	url := "NULL"
	if b := uiBase(s.eng.url(), i); b != "" {
		url = sqlQ(b)
	}
	pre := "CREATE TEMP TABLE dsm_params(key TEXT PRIMARY KEY, value TEXT);\nINSERT INTO dsm_params VALUES ('source', " +
		sqlQ(i.Source+"/") + "), ('store', " + sqlQ(i.Label) + "), ('url', " + url + ");\n" + script
	w := "1"
	for _, c := range q.Where {
		w += " AND " + c.cond("v.json")
	}
	obj := "v.json"
	if len(q.Keys) > 0 {
		in := make([]string, len(q.Keys))
		for i, k := range q.Keys {
			in[i] = sqlQ(k)
		}
		obj = "json((SELECT json_group_object(key, value) FROM json_each(v.json) WHERE key IN (" + strings.Join(in, ", ") + ")))"
	}
	sel := "SELECT '[' || coalesce(group_concat(o, ','), '') || ']' FROM (SELECT " + obj + " AS o FROM " + v.Rows +
		" v WHERE " + w + " ORDER BY v.n)"
	return sn.Cached(cacheKey("view", pre, sel), func() (string, error) {
		var out string
		err := sn.With(func(c *Conn) error {
			if err := c.Exec(pre); err != nil {
				return err
			}
			var e error
			out, e = c.Value(sel)
			return e
		})
		return out, err
	})
}
