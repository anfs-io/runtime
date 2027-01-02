package dsmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/anfs-io/runtime/go/internal/dsmd/dsmdtest"
)

// schema_test: dsmd's SQL is written for one schema of dsm's index (IndexSchema). The dsm the
// tests run builds its index of that schema, and says so in its source (IDX_SCHEMA): when dsm's
// index moves ahead this fails, and dsmd's reads are brought up to it before IndexSchema is moved
// (reads.go, schema.go, views.go). An index of another schema is never loaded.

func TestIndexSchemaIsDsms(t *testing.T) {
	b := dsmdtest.Get(t)
	var idx struct {
		Result struct {
			DB string `json:"db"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(b.DsmJSON(t, "index", "--store", b.ID)), &idx); err != nil {
		t.Fatal(err)
	}
	img, err := LoadFile(idx.Result.DB)
	if err != nil {
		t.Fatal(err)
	}
	defer img.Free()
	c, err := OpenImage(img)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	v, err := c.Value("SELECT value FROM internal_metadata WHERE key = 'schema_version'")
	if err != nil {
		t.Fatal(err)
	}
	if v != IndexSchema {
		t.Fatalf("dsm's index is of schema %s, dsmd's reads are written for %s: bring them up to it, then IndexSchema", v, IndexSchema)
	}
	// and dsm's source says the same (index/index.sh's IDX_SCHEMA, beside the dsm the box runs)
	dsm := strings.TrimSpace(dsmdtest.Run(t, b.Env, b.Dir, "bash", "-c", "command -v dsm"))
	real, err := filepath.EvalSymlinks(dsm)
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.ReadFile(filepath.Join(filepath.Dir(real), "..", "lib", "anfs", "tools", "dsm", "index", "index.sh"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^IDX_SCHEMA=(\S+)$`).FindSubmatch(src)
	if m == nil || string(m[1]) != IndexSchema {
		t.Fatalf("dsm's IDX_SCHEMA is %q, dsmd's reads are written for %s", m, IndexSchema)
	}
}

func TestAnIndexOfAnotherSchemaIsNotLoaded(t *testing.T) {
	for _, v := range []string{"20", "22", ""} {
		c, err := OpenMemory()
		if err != nil {
			t.Fatal(err)
		}
		sql := "CREATE TABLE internal_metadata(key TEXT PRIMARY KEY, value TEXT); CREATE TABLE records(path TEXT, type TEXT);"
		if v != "" {
			sql += "INSERT INTO internal_metadata VALUES ('schema_version', '" + v + "');"
		}
		if err := c.Exec(sql); err != nil {
			t.Fatal(err)
		}
		img, err := c.Serialize()
		c.Close()
		if err != nil {
			t.Fatal(err)
		}
		e := &Engine{}
		sn, err := newSnapshot(e, img, "", rules{})
		if err == nil {
			sn.retire()
			t.Fatalf("schema %q: loaded", v)
		}
		if !strings.Contains(err.Error(), "dsmd's reads are written for "+IndexSchema) {
			t.Fatalf("schema %q: %v", v, err)
		}
		img.Free()
	}
}
