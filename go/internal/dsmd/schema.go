package dsmd

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// The index's schema as dsmd's SQL is written for it (lagoon, 0vboz2fc0k): dsm's IDX_SCHEMA
// (index.sh), the index's internal_metadata schema_version. A snapshot of an index of any other
// schema is never loaded (its reads are the tool's, the log says why), so a dsm whose index moved
// ahead is never answered from SQL written for the one before; schema_test pins it against the
// dsm the tests run.
const IndexSchema = "21"

// The records' tables dsm makes from the store's schemas (index/schema.sh, spigot Q13): no front
// matter kept as JSON; a record's fields are the view record_fields' (one JSON object a record),
// a field's place is its type's table (a value's column, a list's or map's entries table) as the
// spec dsm built the index from says. dsm keeps the spec in its cache beside the index,
// schema-<key>.json, the key in the index's internal_metadata types ("schemas <key>"): the same
// file dsm's own reads take the fields' places from (_idx_field_loc), read once per snapshot.

// spec is dsm's records' tables spec (_IDX_SPEC_JQ's): the fields' places it reads alone.
type spec struct {
	Types []specType `json:"types"`
}

type specType struct {
	Type     string    `json:"type"`
	Declared []string  `json:"declared"`
	Table    specTable `json:"table"`
	Kinds    []struct {
		Kind  string    `json:"kind"`
		Table specTable `json:"table"`
	} `json:"kinds"`
}

type specTable struct {
	Name string `json:"name"`
	Sing string `json:"sing"`
	Cols []struct {
		F string `json:"f"`
		K string `json:"k"`
	} `json:"cols"`
	Children []struct {
		T string `json:"t"`
		V string `json:"v"`
		F string `json:"f"`
		K string `json:"k"`
	} `json:"children"`
}

// fieldLoc is where a field of a schema type is kept (_idx_field_loc's QL_*): its table, its
// class (s a value, l a list, m a map, o a list of maps), a list's or map's entries table, its
// column naming the record and a list's value column.
type fieldLoc struct {
	Table, Class, Child, Key, Value string
}

// rules is what dsm index --json says of the record types dsm keeps (its rules' kinds, in dsm's
// order): each type's noun, the fields its roles read and its schema type.
type rules struct {
	Kinds []ruleKind `json:"kinds"`
}

type ruleKind struct {
	Kind  string            `json:"kind"`
	Noun  string            `json:"noun"`
	Roles map[string]string `json:"roles"`
	Quire *struct {
		Type string `json:"type"`
	} `json:"quire"`
}

// schemaKey is the spec's key from the index's types metadata ("" none).
func schemaKey(types string) string {
	for _, l := range strings.Split(types, "\n") {
		if k, ok := strings.CutPrefix(l, "schemas "); ok {
			return strings.TrimSpace(k)
		}
	}
	return ""
}

var reSpecKey = regexp.MustCompile(`^[0-9a-f]+$`)

// loadSpec is the spec beside the index db (nil: there is none to read; its reads that need it
// are the tool's).
func loadSpec(db, key string) *spec {
	if db == "" || !reSpecKey.MatchString(key) {
		return nil
	}
	b, err := os.ReadFile(filepath.Join(filepath.Dir(db), "schema-"+key+".json"))
	if err != nil {
		return nil
	}
	var s spec
	if json.Unmarshal(b, &s) != nil || len(s.Types) == 0 {
		return nil
	}
	return &s
}

// loc is where field f of schema type q is kept (ok false: the type has no such field).
func (s *spec) loc(q, f string) (fieldLoc, bool) {
	var out fieldLoc
	ok := false
	for _, ty := range s.Types {
		if ty.Type != q {
			continue
		}
		tables := []specTable{ty.Table}
		for _, k := range ty.Kinds {
			tables = append(tables, k.Table)
		}
		// dsm's places, each table's values then its entries, the last found kept
		for _, t := range tables {
			for _, c := range t.Cols {
				if c.K == "s" && c.F == f {
					out, ok = fieldLoc{Table: t.Name, Class: "s"}, true
				}
			}
			for _, c := range t.Children {
				if c.F == f {
					out, ok = fieldLoc{Table: t.Name, Class: c.K, Child: c.T, Key: t.Sing + "_id", Value: c.V}, true
				}
			}
		}
	}
	return out, ok
}

func sqlID(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// fieldSQL is record alias a's value of field f of schema type q (_idx_field_sql): a value's
// column, a list's or a map's JSON; NULL when the type has no such field.
func (s *spec) fieldSQL(a, q, f string) string {
	l, ok := s.loc(q, f)
	if !ok {
		return "NULL"
	}
	if l.Class == "s" {
		return "(SELECT " + sqlID(f) + " FROM " + sqlID(l.Table) + " WHERE id = " + a + ".id)"
	}
	return "json_extract((SELECT fields FROM record_fields WHERE path = " + a + ".path), " + sqlQ(`$."`+f+`"`) + ")"
}

// whereSQL is whether record alias a has field w.Key holding one of its values (none: the field
// missing, empty or []), whatever its type (_idx_where_sql): on the fields' tables.
func (s *spec) whereSQL(a string, w Where) string {
	in := make([]string, len(w.Values))
	for i, v := range w.Values {
		in[i] = sqlQ(v)
	}
	vals := strings.Join(in, ", ")
	f := w.Key
	if f == "id" {
		if vals != "" {
			return "(" + a + ".id IN (" + vals + "))"
		}
		return "(COALESCE(" + a + ".id, '') = '')"
	}
	var out []string
	for _, ty := range s.Types {
		l, ok := s.loc(ty.Type, f)
		if !ok {
			continue
		}
		switch {
		case l.Class == "s" && vals != "":
			out = append(out, a+".id IN (SELECT id FROM "+sqlID(l.Table)+" WHERE "+sqlID(f)+" IN ("+vals+"))")
		case l.Class == "s":
			out = append(out, a+".id IN (SELECT id FROM "+sqlID(l.Table)+" WHERE COALESCE("+sqlID(f)+", '') <> '')")
		case vals == "":
			out = append(out, a+".id IN (SELECT id FROM "+sqlID(l.Table)+" WHERE "+sqlID(f+"_count")+" > 0)")
		case l.Class == "l":
			out = append(out, a+".id IN (SELECT "+sqlID(l.Key)+" FROM "+sqlID(l.Child)+" WHERE "+sqlID(l.Value)+" IN ("+vals+"))")
		default:
			out = append(out, a+".id IN (SELECT "+sqlID(l.Key)+" FROM "+sqlID(l.Child)+" WHERE value IN ("+vals+"))")
		}
	}
	// a field no type declares: an extension key (x-), else none holds it
	if len(out) == 0 && strings.HasPrefix(f, "x-") {
		if vals != "" {
			out = append(out, a+".id IN (SELECT record_id FROM x_keys WHERE key = "+sqlQ(f)+" AND value IN ("+vals+"))")
		} else {
			out = append(out, a+".id IN (SELECT record_id FROM x_keys WHERE key = "+sqlQ(f)+" AND COALESCE(value, '') <> '')")
		}
	}
	c := "0"
	if len(out) > 0 {
		c = strings.Join(out, " OR ")
	}
	if vals == "" {
		return "NOT (" + c + ")"
	}
	return "(" + c + ")"
}

var (
	reRoleField = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	reRoleType  = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
)

// roleSQL is record alias a's field its type reads as role (_rec_role_sql): by its type, the
// field the type's role names, NULL for a type with none.
func (sn *Snapshot) roleSQL(a, role string) string {
	var out strings.Builder
	for _, k := range sn.rules.Kinds {
		f := k.Roles[role]
		if !reRoleField.MatchString(f) || !reRoleType.MatchString(k.Kind) {
			continue
		}
		q := ""
		if k.Quire != nil {
			q, _, _ = strings.Cut(k.Quire.Type, "/")
		}
		fmt.Fprintf(&out, " WHEN '%s' THEN %s", k.Kind, sn.spec.fieldSQL(a, q, f))
	}
	if out.Len() == 0 {
		return "NULL"
	}
	return "CASE " + a + ".type" + out.String() + " END"
}
