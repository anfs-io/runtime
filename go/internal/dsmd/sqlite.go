package dsmd

// The few calls of SQLite's C API dsmd needs, through modernc.org/sqlite's lib (SQLite translated
// to Go: no cgo, CGO_ENABLED=0 as runtime's release builds; lifeboat Q12 a): open, a script run
// with its rows printed as the sqlite3 shell's list mode prints them, the backup of the index
// file into memory, and serialize and deserialize, which make a snapshot one block of bytes that
// every reader's connection opens read-only and shares (the quire-orm spike's, read only: no
// writable copy until dsmd's writes, after zinc). Its FTS5, JSON and math functions are compiled
// in. Each Conn holds its own libc.TLS (modernc's per-thread state), used by one goroutine at a
// time as the Conn is.

import (
	"errors"
	"fmt"
	"strings"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

// Null is an arg bound as SQL NULL.
const Null = "\x00null\x00"

// US is the unit separator a row's columns are printed with (dsm record list --sql's).
const US = "\x1f"

// Conn is one SQLite connection; a Conn is used by one goroutine at a time.
type Conn struct {
	tls *libc.TLS
	db  uintptr
}

// Image is a database as one block of SQLite-allocated bytes (sqlite3_serialize's), immutable once
// made: a snapshot's, every reader's connection opened on it read-only.
type Image struct {
	p uintptr
	n int64
}

// Size is the image's bytes.
func (im *Image) Size() int64 { return im.n }

// Free gives the bytes back (after every connection on it is closed).
func (im *Image) Free() {
	if im.p != 0 {
		tls := libc.NewTLS()
		sqlite3.Xsqlite3_free(tls, im.p)
		tls.Close()
		im.p = 0
	}
}

func (c *Conn) err(rc int32) error {
	if c.db != 0 {
		return fmt.Errorf("sqlite: %s", libc.GoString(sqlite3.Xsqlite3_errmsg(c.tls, c.db)))
	}
	return fmt.Errorf("sqlite: %s", libc.GoString(sqlite3.Xsqlite3_errstr(c.tls, rc)))
}

// cstr is s as a C string, freed by the caller (libc.Xfree).
func (c *Conn) cstr(s string) uintptr {
	p, err := libc.CString(s)
	if err != nil {
		panic(err) // out of memory
	}
	return p
}

func open(name string, flags int32) (*Conn, error) {
	c := &Conn{tls: libc.NewTLS()}
	z := c.cstr(name)
	defer libc.Xfree(c.tls, z)
	pdb := c.tls.Alloc(8)
	defer c.tls.Free(8)
	rc := sqlite3.Xsqlite3_open_v2(c.tls, z, pdb, flags, 0)
	c.db = *(*uintptr)(cptr(pdb))
	if rc != sqlite3.SQLITE_OK {
		err := c.err(rc)
		c.Close()
		return nil, err
	}
	sqlite3.Xsqlite3_busy_timeout(c.tls, c.db, 10000)
	return c, nil
}

// OpenFile opens a database file read-only (the index dsm keeps).
func OpenFile(path string) (*Conn, error) {
	return open(path, sqlite3.SQLITE_OPEN_READONLY|sqlite3.SQLITE_OPEN_NOMUTEX)
}

// OpenMemory opens an empty in-memory database.
func OpenMemory() (*Conn, error) {
	return open(":memory:", sqlite3.SQLITE_OPEN_READWRITE|sqlite3.SQLITE_OPEN_CREATE|sqlite3.SQLITE_OPEN_NOMUTEX)
}

// Close closes the connection.
func (c *Conn) Close() {
	if c == nil || c.tls == nil {
		return
	}
	if c.db != 0 {
		sqlite3.Xsqlite3_close_v2(c.tls, c.db)
		c.db = 0
	}
	c.tls.Close()
	c.tls = nil
}

// LoadFile is the index file at path, read whole into an Image under SQLite's own lock (the
// backup API: a consistent copy even while dsm writes it; of a WAL index a snapshot that neither
// waits for a refresh's transaction nor delays its commit).
func LoadFile(path string) (*Image, error) {
	src, err := OpenFile(path)
	if err != nil {
		return nil, err
	}
	defer src.Close()
	dst, err := OpenMemory()
	if err != nil {
		return nil, err
	}
	defer dst.Close()
	main := dst.cstr("main")
	defer libc.Xfree(dst.tls, main)
	b := sqlite3.Xsqlite3_backup_init(dst.tls, dst.db, main, src.db, main)
	if b == 0 {
		return nil, dst.err(0)
	}
	for {
		rc := sqlite3.Xsqlite3_backup_step(dst.tls, b, -1)
		if rc == sqlite3.SQLITE_DONE {
			break
		}
		if rc == sqlite3.SQLITE_BUSY || rc == sqlite3.SQLITE_LOCKED {
			sqlite3.Xsqlite3_sleep(dst.tls, 5)
			continue
		}
		sqlite3.Xsqlite3_backup_finish(dst.tls, b)
		return nil, dst.err(rc)
	}
	if rc := sqlite3.Xsqlite3_backup_finish(dst.tls, b); rc != sqlite3.SQLITE_OK {
		return nil, dst.err(rc)
	}
	im, err := dst.Serialize()
	if err != nil {
		return nil, err
	}
	im.rollback()
	return im, nil
}

// rollback marks the image's header as a rollback-journal database (its file format's write and
// read versions, bytes 18 and 19, 1): the backup of a WAL index (chowder, anfs-48dbt) copies
// them as 2, and a connection on an image so marked looks for a -wal and -shm that memory has
// none of ("unable to open database file", dsmd's every load of a WAL index on 2026-12-31).
func (im *Image) rollback() {
	if im.n < 20 {
		return
	}
	h := unsafe.Slice((*byte)(cptr(im.p)), 20)
	if h[18] == 2 {
		h[18] = 1
	}
	if h[19] == 2 {
		h[19] = 1
	}
}

// Serialize is the connection's main database as a new Image.
func (c *Conn) Serialize() (*Image, error) {
	main := c.cstr("main")
	defer libc.Xfree(c.tls, main)
	pn := c.tls.Alloc(8)
	defer c.tls.Free(8)
	p := sqlite3.Xsqlite3_serialize(c.tls, c.db, main, pn, 0)
	if p == 0 {
		return nil, errors.New("sqlite: serialize failed")
	}
	return &Image{p: p, n: *(*int64)(cptr(pn))}, nil
}

// OpenImage opens a read-only connection on im's bytes, shared, never copied: a reader of a
// snapshot. Its TEMP schema is its own (the tools' views write there).
func OpenImage(im *Image) (*Conn, error) {
	c, err := OpenMemory()
	if err != nil {
		return nil, err
	}
	main := c.cstr("main")
	defer libc.Xfree(c.tls, main)
	rc := sqlite3.Xsqlite3_deserialize(c.tls, c.db, main, im.p, im.n, im.n, sqlite3.SQLITE_DESERIALIZE_READONLY)
	if rc != sqlite3.SQLITE_OK {
		err := c.err(rc)
		c.Close()
		return nil, err
	}
	if err := c.setSafe(); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// The sqlite3 shell's -safe (its safeModeAuth): no ATTACH or DETACH, none of the functions that
// reach a file or another process.
var unsafeFuncs = map[string]bool{"edit": true, "fts3_tokenizer": true, "load_extension": true, "readfile": true,
	"writefile": true, "zipfile": true, "zipfile_cds": true}

func safeAuth(_ *libc.TLS, _ uintptr, op int32, _, b, _, _ uintptr) int32 {
	switch op {
	case sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH:
		return sqlite3.SQLITE_DENY
	case sqlite3.SQLITE_FUNCTION:
		if b != 0 && unsafeFuncs[libc.GoString(b)] {
			return sqlite3.SQLITE_DENY
		}
	}
	return sqlite3.SQLITE_OK
}

// cFuncPointer is a Go function declaration as a C function pointer (modernc.org/sqlite's own
// conversion, golang.org/s/go11func's layout); never a closure.
// cptr is an address SQLite (modernc's libc) allocated, as a pointer: C memory, never Go's heap,
// so the collector neither moves nor frees it (what vet's unsafeptr check cannot know)
func cptr(p uintptr) unsafe.Pointer { return *(*unsafe.Pointer)(unsafe.Pointer(&p)) }

func cFuncPointer[T any](f T) uintptr { return *(*uintptr)(unsafe.Pointer(&struct{ f T }{f})) }

var safeAuthPtr = cFuncPointer(safeAuth)

func (c *Conn) dbConfig(op, v int32) int32 {
	va := c.tls.Alloc(16) // two variadic slots: the int and a null int*
	defer c.tls.Free(16)
	return sqlite3.Xsqlite3_db_config(c.tls, c.db, op, libc.VaList(va, v, uintptr(0)))
}

func (c *Conn) setSafe() error {
	if rc := sqlite3.Xsqlite3_set_authorizer(c.tls, c.db, safeAuthPtr, 0); rc != sqlite3.SQLITE_OK {
		return c.err(rc)
	}
	if rc := c.dbConfig(sqlite3.SQLITE_DBCONFIG_DEFENSIVE, 1); rc != sqlite3.SQLITE_OK {
		return c.err(rc)
	}
	if rc := c.dbConfig(sqlite3.SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION, 0); rc != sqlite3.SQLITE_OK {
		return c.err(rc)
	}
	return nil
}

func (c *Conn) clearAuth() { sqlite3.Xsqlite3_set_authorizer(c.tls, c.db, 0, 0) }

// Script runs every statement of sql, binding args (?1, ?2...: the same in every statement that
// names them; NULL for an arg that is Null), and prints each row as the sqlite3 shell's -list mode does with
// -separator US -nullvalue ”: its columns' text US-joined, a newline after each. It stops at the
// first error (-bail).
func (c *Conn) Script(sql string, args ...string) (string, error) {
	var out strings.Builder
	err := c.each(sql, args, func(st uintptr, n int) {
		for i := 0; i < n; i++ {
			if i > 0 {
				out.WriteString(US)
			}
			out.WriteString(c.colText(st, i))
		}
		out.WriteByte('\n')
	})
	return out.String(), err
}

// Exec runs every statement of sql, its rows dropped.
func (c *Conn) Exec(sql string, args ...string) error {
	return c.each(sql, args, func(uintptr, int) {})
}

// Rows is every row of sql's statements as text columns (NULL "").
func (c *Conn) Rows(sql string, args ...string) ([][]string, error) {
	var rows [][]string
	err := c.each(sql, args, func(st uintptr, n int) {
		r := make([]string, n)
		for i := range r {
			r[i] = c.colText(st, i)
		}
		rows = append(rows, r)
	})
	return rows, err
}

// Value is the first column of sql's first row ("" none).
func (c *Conn) Value(sql string, args ...string) (string, error) {
	rows, err := c.Rows(sql, args...)
	if err != nil || len(rows) == 0 || len(rows[0]) == 0 {
		return "", err
	}
	return rows[0][0], nil
}

func (c *Conn) colText(st uintptr, i int) string {
	p := sqlite3.Xsqlite3_column_text(c.tls, st, int32(i))
	if p == 0 {
		return ""
	}
	return string(unsafe.Slice((*byte)(cptr(p)), sqlite3.Xsqlite3_column_bytes(c.tls, st, int32(i))))
}

func (c *Conn) each(sql string, args []string, row func(uintptr, int)) error {
	z := c.cstr(sql)
	defer libc.Xfree(c.tls, z)
	end := z + uintptr(len(sql))
	pp := c.tls.Alloc(16) // the statement, the tail
	defer c.tls.Free(16)
	for rest := z; rest < end; {
		if rc := sqlite3.Xsqlite3_prepare_v2(c.tls, c.db, rest, int32(end-rest), pp, pp+8); rc != sqlite3.SQLITE_OK {
			return c.err(rc)
		}
		st := *(*uintptr)(cptr(pp))
		rest = *(*uintptr)(cptr(pp + 8))
		if st == 0 { // white space or a comment
			continue
		}
		if np := int(sqlite3.Xsqlite3_bind_parameter_count(c.tls, st)); np > 0 {
			for i := 0; i < np && i < len(args); i++ {
				if args[i] == Null {
					continue // unbound: NULL
				}
				a := c.cstr(args[i])
				sqlite3.Xsqlite3_bind_text(c.tls, st, int32(i+1), a, int32(len(args[i])), sqlite3.SQLITE_TRANSIENT)
				libc.Xfree(c.tls, a)
			}
		}
		n := int(sqlite3.Xsqlite3_column_count(c.tls, st))
		for {
			rc := sqlite3.Xsqlite3_step(c.tls, st)
			if rc == sqlite3.SQLITE_ROW {
				row(st, n)
				continue
			}
			if rc == sqlite3.SQLITE_DONE {
				break
			}
			err := c.err(rc)
			sqlite3.Xsqlite3_finalize(c.tls, st)
			return err
		}
		sqlite3.Xsqlite3_finalize(c.tls, st)
	}
	return nil
}

// ResetTemp drops what a request made in the connection's TEMP schema (the tools' views' tables),
// so the next request on it starts clean.
func (c *Conn) ResetTemp() error {
	c.clearAuth()
	defer c.setSafe()
	rows, err := c.Rows("SELECT type, name FROM temp.sqlite_master WHERE type IN ('view', 'table', 'trigger')")
	if err != nil {
		return err
	}
	var b strings.Builder
	for _, r := range rows {
		b.WriteString("DROP " + strings.ToUpper(r[0]) + " IF EXISTS temp.\"" + strings.ReplaceAll(r[1], `"`, `""`) + "\";\n")
	}
	if b.Len() == 0 {
		return nil
	}
	return c.Exec(b.String())
}

// Version is the SQLite library's.
func Version() string { return libc.GoString(sqlite3.Xsqlite3_libversion(nil)) }
