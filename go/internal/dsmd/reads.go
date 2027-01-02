package dsmd

import (
	"regexp"
	"strings"
)

// The store engine's reads over a snapshot: dsm's own SQL over the same schema (records.sh's
// _rec_list_sql and _rec_list_query, qa.sh's _qa_rows; the fields' places schema.go's), its JSON made by SQLite as dsm's is, so a
// result is dsm's result. Every option a read takes here is checked as dsm checks it; one that
// dsm would refuse, or that dsm reads in a way not done here, is not answered here (69): the
// tool's run answers it, its error the tool's.

func sqlQ(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// a front matter key as dsm takes one (--where, --keys)
var reKey = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]*$`)

// a record type's word: no blank, no glob (dsm expands its --type words unquoted)
var reWord = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]*$`)

// Where is one --where: a front matter key and its values (none: the key holds none).
type Where struct {
	Key    string
	Values []string
}

// ParseWhere is a --where's line as dsm reads it (key=v[,v...], key=: none); not answered here
// for a line dsm refuses or splits its own way (a newline, an empty value).
func ParseWhere(line string) (Where, error) {
	k, vs, ok := strings.Cut(line, "=")
	if !ok || !reKey.MatchString(k) || strings.ContainsAny(line, "\n\r") {
		return Where{}, unequal("where " + line + ": not key=value[,value...] as dsm reads it")
	}
	w := Where{Key: k}
	if vs == "" {
		return w, nil
	}
	for _, v := range strings.Split(vs, ",") {
		if v == "" {
			return Where{}, unequal("where " + line + ": an empty value")
		}
		w.Values = append(w.Values, v)
	}
	return w, nil
}

// ParseKeys is a --keys value as dsm reads it: its front matter keys, and body. git, text, files
// and a type's own (<type>:<key>) are not answered here.
func ParseKeys(v string) (keys []string, body bool, err error) {
	if strings.ContainsAny(v, " \t\n\r*?[") {
		return nil, false, unequal("keys " + v + ": not as dsm splits it")
	}
	for _, k := range strings.Split(v, ",") {
		switch {
		case k == "":
		case k == "body":
			body = true
		case k == "git", k == "text", k == "files", strings.Contains(k, ":"):
			return nil, false, unequal("keys " + k + ": the tool's")
		case !reKey.MatchString(k):
			return nil, false, unequal("keys " + k + ": no front matter key")
		default:
			keys = append(keys, k)
		}
	}
	return keys, body, nil
}

// ListQuery is a dsm.record.list dsmd answers: dsm record list --json's --type, --where, --keys.
type ListQuery struct {
	Types []string // the record types (dsm's names, already checked)
	Where []Where
	Keys  []string // only these front matter keys in fields
	Body  bool     // its body too
}

// TypesOf is --type's words (a type or its noun, comma lists) as the record types dsm keeps:
// dsm's check (a word that is none is dsm's usage error: not answered here).
func (sn *Snapshot) TypesOf(words []string) ([]string, error) {
	var out []string
	for _, w := range words {
		for _, t := range strings.FieldsFunc(w, func(r rune) bool { return r == ',' || r == '\n' }) {
			if !reWord.MatchString(t) {
				return nil, unequal("type " + t + ": not as dsm reads it")
			}
			got := ""
			for _, k := range sn.rules.Kinds {
				if k.Kind == t {
					got = k.Kind
				}
			}
			if got == "" {
				for _, k := range sn.rules.Kinds {
					if k.Noun == t {
						got = k.Kind
					}
				}
			}
			if got == "" {
				return nil, unequal("type " + t + ": no record type dsm keeps here")
			}
			out = append(out, got)
		}
	}
	return out, nil
}

// uiBase is the base of the store's records' links (format.sh's _fmt_ui_base): the ui's address,
// then the store's space (its organisation's for a store of none, admin for a source's).
func uiBase(url string, i StoreInfo) string {
	if url == "" {
		return ""
	}
	b := strings.TrimSuffix(url, "/")
	switch sp := i.SpaceID(); {
	case strings.Contains(i.SourceID, "/") && sp != "":
		return b + "/" + sp
	case strings.Contains(i.SourceID, "/"):
		o, _, _ := strings.Cut(i.SourceID, "/")
		return b + "/" + o
	}
	return b + "/admin"
}

func (q ListQuery) sql(sn *Snapshot, src, store, base string) (string, error) {
	w := "1"
	if len(q.Types) > 0 {
		in := make([]string, len(q.Types))
		for i, t := range q.Types {
			in[i] = sqlQ(t)
		}
		w += " AND r.type IN (" + strings.Join(in, ", ") + ")"
	} else {
		// the documents are records of the index too, listed by dsm document list
		w += " AND r.type <> 'docs'"
	}
	for _, c := range q.Where {
		if sn.spec == nil && c.Key != "id" {
			return "", unequal("where " + c.Key + ": no spec of the records' tables to read it by")
		}
		w += " AND " + sn.spec.whereSQL("r", c)
	}
	fields := "json((SELECT rf.fields FROM record_fields rf WHERE rf.path = r.path))"
	if len(q.Keys) > 0 {
		in := make([]string, len(q.Keys))
		for i, k := range q.Keys {
			in[i] = sqlQ(k)
		}
		// json(): a scalar subquery's value keeps no JSON subtype in every build (modernc's 3.54.1
		// drops it, Apple's 3.54.0 keeps it), so the object would be nested as a string
		fields = "json((SELECT json_group_object(e.key, e.value) FROM record_fields rf, json_each(rf.fields) e WHERE rf.path = r.path AND e.key IN (" + strings.Join(in, ", ") + ")))"
	}
	links := "(SELECT json_group_object(field, json(ts)) FROM (SELECT field, json_group_array(target_id) AS ts FROM (SELECT field, target_id FROM record_links l WHERE l.path = r.path ORDER BY field, position) GROUP BY field))"
	url := "NULL"
	if base != "" {
		url = sqlQ(base) + " || '/' || r.type || '/' || r.id"
	}
	body := ""
	if q.Body {
		body = ", 'body', CASE WHEN 1 THEN r.body END"
	}
	return `SELECT '[' || coalesce(group_concat(o, ','), '') || ']' FROM (SELECT json_object('id', r.id, 'type', r.type, 'name', r.name, 'title', r.title,
  'path', ` + sqlQ(src) + ` || r.path, 'url', ` + url + `, 'store', ` + sqlQ(store) + `, 'fields', ` + fields + `,
  'markers', json(r.markers), 'done_tasks_count', r.done_tasks_count, 'tasks_count', r.tasks_count, 'links', json(COALESCE(` + links + `, '{}')),
  'commit', r.commit_sha, 'blob', r.blob_sha, 'file', r.path` + body + `) AS o
  FROM records r WHERE ` + w + ` ORDER BY r.path)`, nil
}

// List is dsm record list --json's array over the snapshot.
func (s *Store) List(sn *Snapshot, q ListQuery) (string, error) {
	i := s.Info()
	sql, err := q.sql(sn, i.Source+"/", i.Label, uiBase(s.eng.url(), i))
	if err != nil {
		return "", err
	}
	return sn.Cached(cacheKey("list", sql), func() (string, error) {
		var out string
		err := sn.With(func(c *Conn) (e error) { out, e = c.Value(sql); return })
		return out, err
	})
}

// HasID is whether a record of the snapshot has the id.
func (sn *Snapshot) HasID(id string) bool {
	var n string
	_ = sn.With(func(c *Conn) (e error) { n, e = c.Value("SELECT count(*) FROM records WHERE id = ?1", id); return })
	return n != "" && n != "0"
}

// QuestionStates are dsm question list --state's words (qa.sh's QA_STATES).
var QuestionStates = []string{"open", "answered", "discuss", "withdrawn"}

// Questions is dsm question list --json's array over the snapshot (qa.sh's _qa_rows): of record
// id when given, of states when given.
func (s *Store) Questions(sn *Snapshot, id string, states []string) (string, error) {
	where := ""
	if id != "" {
		where += " AND q.record_id = " + sqlQ(id)
	}
	if len(states) > 0 {
		in := make([]string, len(states))
		for i, st := range states {
			in[i] = sqlQ(st)
		}
		where += " AND q.state IN (" + strings.Join(in, ", ") + ")"
	}
	if sn.spec == nil {
		return "", unequal("questions: no spec of the records' tables to read their records' state and unit by")
	}
	base := "NULL"
	if b := uiBase(s.eng.url(), s.Info()); b != "" {
		base = sqlQ(b + "/")
	}
	sql := `SELECT COALESCE(json_group_array(json(r)), '[]') FROM (
  SELECT json_object('record_id', q.record_id, 'record_type', i.type, 'title', NULLIF(i.title, ''),
    'item_state', NULLIF(CAST(` + sn.roleSQL("i", "state") + ` AS TEXT), ''), 'unit_id', NULLIF(CAST(` + sn.roleSQL("i", "unit") + ` AS TEXT), ''),
    'url', ` + base + ` || i.type || '/' || q.record_id, 'file', q.path, 'round', q.round, 'id', q.label,
    'prompt', q.prompt, 'kind', q.kind, 'options', json(q.options), 'state', q.state, 'value', json(q.value),
    'note', q.note, 'asked_by', q.asked_by, 'session_id', q.session_id, 'asked_at', q.asked_at,
    'answered_by', q.answered_by, 'answered_at', q.answered_at, 'fields', json((SELECT rf.fields FROM record_fields rf WHERE rf.path = i.path))) AS r
  FROM questions q JOIN records i ON i.path = (SELECT min(path) FROM records WHERE id = q.record_id)
  WHERE 1` + where + `
  ORDER BY COALESCE(q.asked_at, ''), q.record_id, CAST(substr(q.label, 2) AS INTEGER), q.path, q.position)`
	return sn.Cached(cacheKey("questions", sql), func() (string, error) {
		var out string
		err := sn.With(func(c *Conn) (e error) { out, e = c.Value(sql); return })
		return out, err
	})
}

// url is the ui's address as dsm reads it ("" none).
func (e *Engine) url() string {
	if c := e.cat.Load(); c != nil {
		return c.url
	}
	return ""
}
