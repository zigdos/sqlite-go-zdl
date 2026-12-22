//go:build zdos

package sqlitezdl

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"
)

func init() {
	sql.Register("sqlite3", &Driver{})
	sql.Register("sqlite", &Driver{})
}

// SQLite result codes used by the driver.
const (
	codeOK   = 0
	codeRow  = 100
	codeDone = 101
)

// SQLite column types (fundamental datatypes).
const (
	typeInteger = 1
	typeFloat   = 2
	typeText    = 3
	typeBlob    = 4
	typeNull    = 5
)

// TimestampFormats are the time formats used to parse text in DATE, DATETIME,
// and TIMESTAMP columns; time.Time values are stored in the first one.
// They are the formats of mattn/go-sqlite3.
var TimestampFormats = []string{
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02T15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05",
	"2006-01-02T15:04:05",
	"2006-01-02 15:04",
	"2006-01-02T15:04",
	"2006-01-02",
}

// Error is an error returned by SQLite.
type Error struct {
	Code         int // primary result code, e.g. 5 for SQLITE_BUSY
	ExtendedCode int
	Msg          string
}

func (e *Error) Error() string { return "sqlite: " + e.Msg }

// errorOf returns the error for result code rc of connection db.
// It must be called with the connection's mu held.
func errorOf(db uintptr, rc int) error {
	e := &Error{Code: rc & 0xFF, ExtendedCode: rc, Msg: fmt.Sprintf("error %d", rc)}
	if db != 0 {
		e.ExtendedCode = int32Of(call(lib.extendedErrcode, db))
		if m := goString(call(lib.errmsg, db)); m != "" {
			e.Msg = m
		}
	}
	return e
}

// Driver is the database/sql driver, registered as "sqlite3" and "sqlite".
type Driver struct{}

// Open opens a connection. The dsn is a file path or a "file:" URI followed by
// options: _foreign_keys, _busy_timeout, _journal_mode, _synchronous, _cache_size,
// and other _name=value pragmas (as in mattn/go-sqlite3), _pragma=name(value)
// (as in modernc.org/sqlite), _txlock (deferred, immediate, exclusive),
// and mode=ro.
func (d *Driver) Open(dsn string) (driver.Conn, error) {
	if err := load(); err != nil {
		return nil, err
	}
	path, query, _ := strings.Cut(dsn, "?")
	options, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("sqlitezdl: DSN %q: %w", dsn, err)
	}
	c := &conn{busy: 5 * time.Second, txlock: "BEGIN"}
	var pragmas []string
	uri := url.Values{}
	flags := uintptr(0x2 | 0x4 | 0x40) // read-write, create, URI
	for key, values := range options {
		v := values[len(values)-1]
		name, ok := strings.CutPrefix(key, "_")
		if !ok {
			if key == "mode" && v == "ro" {
				flags = 0x1 | 0x40
			}
			uri[key] = values
			continue
		}
		switch name {
		case "pragma":
			for _, p := range values {
				pragmas = append(pragmas, p)
			}
		case "busy_timeout", "timeout":
			ms, err := strconv.Atoi(v)
			if err != nil {
				return nil, fmt.Errorf("sqlitezdl: %s=%q", key, v)
			}
			c.busy = time.Duration(ms) * time.Millisecond
		case "txlock":
			switch strings.ToLower(v) {
			case "deferred", "immediate", "exclusive":
				c.txlock = "BEGIN " + strings.ToUpper(v)
			default:
				return nil, fmt.Errorf("sqlitezdl: _txlock=%q", v)
			}
		case "loc", "time_format", "time_integer_format", "mutex", "cache":
			// times are always stored as mattn/go-sqlite3 stores them
		case "fk":
			pragmas = append(pragmas, "foreign_keys = "+v)
		case "journal":
			pragmas = append(pragmas, "journal_mode = "+v)
		case "sync":
			pragmas = append(pragmas, "synchronous = "+v)
		default:
			pragmas = append(pragmas, name+" = "+v)
		}
	}
	name := path
	if strings.HasPrefix(path, "file:") && len(uri) > 0 {
		name += "?" + uri.Encode()
	}
	cname := cString(name)
	var db uintptr
	rc := int32Of(call(lib.open, uintptr(unsafe.Pointer(&cname[0])), uintptr(unsafe.Pointer(&db)), flags, 0))
	if rc != codeOK {
		err := errorOf(db, rc)
		if db != 0 {
			call(lib.close, db)
		}
		return nil, err
	}
	c.db = db
	call(lib.busyTimeout, db, uintptr(c.busy.Milliseconds()))
	c.writer = writerToken(path, uri)
	for _, p := range pragmas {
		if _, err := c.ExecContext(context.Background(), "PRAGMA "+p, nil); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

// conn is a connection. SQLITE.ZDL is thread-safe, so connections work in
// parallel; mu keeps the calls on one connection in turn, so that an error
// message is that of the call that failed.
type conn struct {
	mu      sync.Mutex
	db      uintptr
	busy    time.Duration // how long SQLite waits for a locked database
	txlock  string
	writer  chan struct{} // the database file's writer token (nil: in memory)
	writing bool          // the token is held
}

// writers holds a token for each database file. SQLite lets a waiting writer
// retry only now and then, so the writer that just finished usually gets the
// lock again first; writers of one program take the token instead, in turn.
var writers struct {
	sync.Mutex
	tokens map[string]chan struct{}
}

// writerToken returns the writer token of the database file at path, or nil
// for an in-memory database.
func writerToken(path string, uri url.Values) chan struct{} {
	path = strings.TrimPrefix(path, "file:")
	if path == "" || path == ":memory:" || uri.Get("mode") == "memory" {
		return nil
	}
	if abs, err := filepath.Abs(path); err == nil {
		path = abs
	}
	path = strings.ToUpper(path)
	writers.Lock()
	defer writers.Unlock()
	if writers.tokens == nil {
		writers.tokens = map[string]chan struct{}{}
	}
	t := writers.tokens[path]
	if t == nil {
		t = make(chan struct{}, 1)
		writers.tokens[path] = t
	}
	return t
}

// beginWrite takes the writer token before statement s runs, if s can write
// or begins a transaction that writes at once (BEGIN IMMEDIATE, EXCLUSIVE).
// It waits up to c.busy, as SQLite waits for a locked database.
// It must be called with c.mu held.
func (c *conn) beginWrite(ctx context.Context, s uintptr) error {
	if c.writer == nil || c.writing {
		return nil
	}
	if call(lib.stmtReadonly, s) != 0 {
		f := strings.Fields(strings.ToUpper(goString(call(lib.sql, s))))
		if len(f) < 2 || f[0] != "BEGIN" || (f[1] != "IMMEDIATE" && f[1] != "EXCLUSIVE") {
			return nil
		}
	}
	t := time.NewTimer(c.busy)
	defer t.Stop()
	select {
	case c.writer <- struct{}{}:
		c.writing = true
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return &Error{Code: 5, ExtendedCode: 5, Msg: "database is locked"}
	}
}

// endWrite gives the writer token back once no transaction is left open.
// It must be called with c.mu held.
func (c *conn) endWrite() {
	if c.writing && (c.db == 0 || call(lib.getAutocommit, c.db) != 0) {
		<-c.writer
		c.writing = false
	}
}

// step steps statement s. SQLite itself waits while the database is locked,
// for up to c.busy (sqlite3_busy_timeout).
// It must be called with c.mu held.
func (c *conn) step(s uintptr) int {
	return int32Of(call(lib.step, s))
}

// prepare compiles the first statement of query[at:] and returns it with the
// position where the rest of the query starts. s is 0 if no statement is left.
// It must be called with c.mu held.
func (c *conn) prepare(query []byte, at int) (s uintptr, next int, err error) {
	if at >= len(query)-1 { // the query ends with a NUL
		return 0, at, nil
	}
	base := uintptr(unsafe.Pointer(&query[0]))
	var tail uintptr
	rc := int32Of(call(lib.prepare, c.db, base+uintptr(at), uintptr(len(query)-1-at),
		uintptr(unsafe.Pointer(&s)), uintptr(unsafe.Pointer(&tail))))
	if rc != codeOK {
		return 0, at, errorOf(c.db, rc)
	}
	next = len(query) - 1
	if tail != 0 {
		next = int(tail - base)
	}
	return s, next, nil
}

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	q := cString(query)
	c.mu.Lock()
	defer c.mu.Unlock()
	s, _, err := c.prepare(q, 0)
	if err != nil {
		return nil, err
	}
	if s == 0 {
		return nil, errors.New("sqlitezdl: no statement in the query")
	}
	return &stmt{c: c, s: s, inputs: int32Of(call(lib.bindCount, s))}, nil
}

func (c *conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.db == 0 {
		return nil
	}
	rc := int32Of(call(lib.close, c.db))
	c.db = 0
	c.endWrite()
	if rc != codeOK {
		return errorOf(0, rc)
	}
	return nil
}

func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if _, err := c.ExecContext(ctx, c.txlock, nil); err != nil {
		return nil, err
	}
	return &tx{c: c}, nil
}

func (c *conn) Ping(ctx context.Context) error {
	if c.db == 0 {
		return driver.ErrBadConn
	}
	return nil
}

// ExecContext executes every statement of query. The arguments are bound in
// turn: each statement takes as many as it has parameters, as in mattn/go-sqlite3.
func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	q := cString(query)
	c.mu.Lock()
	defer c.mu.Unlock()
	var res result
	used := 0
	for at := 0; ; {
		s, next, err := c.prepare(q, at)
		if err != nil {
			return nil, err
		}
		if s == 0 {
			return res, nil
		}
		n := int32Of(call(lib.bindCount, s))
		if n > len(args)-used {
			n = len(args) - used
		}
		err = bind(s, args[used:used+n])
		used += n
		if err == nil {
			err = c.beginWrite(ctx, s)
		}
		if err == nil {
			res, err = c.run(ctx, s)
		}
		call(lib.finalize, s)
		c.endWrite()
		if err != nil {
			return nil, err
		}
		at = next
	}
}

// run steps statement s to its end and returns the result.
// It must be called with c.mu held.
func (c *conn) run(ctx context.Context, s uintptr) (result, error) {
	for {
		rc := c.step(s)
		switch rc {
		case codeRow:
			continue
		case codeDone:
			return result{
				id:      call64(lib.lastInsertRowid, c.db),
				changes: int64(int32Of(call(lib.changes, c.db))),
			}, nil
		}
		if err := ctx.Err(); err != nil {
			return result{}, err
		}
		return result{}, errorOf(c.db, rc)
	}
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q := cString(query)
	c.mu.Lock()
	s, _, err := c.prepare(q, 0)
	if err == nil && s == 0 {
		err = errors.New("sqlitezdl: no statement in the query")
	}
	if err == nil {
		if err = bind(s, args); err == nil {
			err = c.beginWrite(ctx, s)
		}
		if err != nil {
			call(lib.finalize, s)
		}
	}
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return newRows(ctx, c, s, true), nil
}

type tx struct{ c *conn }

func (t *tx) Commit() error {
	_, err := t.c.ExecContext(context.Background(), "COMMIT", nil)
	return err
}

func (t *tx) Rollback() error {
	_, err := t.c.ExecContext(context.Background(), "ROLLBACK", nil)
	return err
}

type result struct{ id, changes int64 }

func (r result) LastInsertId() (int64, error) { return r.id, nil }
func (r result) RowsAffected() (int64, error) { return r.changes, nil }

type stmt struct {
	c      *conn
	s      uintptr
	inputs int
}

func (st *stmt) Close() error {
	st.c.mu.Lock()
	defer st.c.mu.Unlock()
	if st.s != 0 {
		call(lib.finalize, st.s)
		st.s = 0
	}
	return nil
}

func (st *stmt) NumInput() int { return st.inputs }

func (st *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return st.ExecContext(context.Background(), named(args))
}

func (st *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return st.QueryContext(context.Background(), named(args))
}

func (st *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	st.c.mu.Lock()
	defer st.c.mu.Unlock()
	call(lib.reset, st.s)
	call(lib.clearBindings, st.s)
	if err := bind(st.s, args); err != nil {
		return nil, err
	}
	if err := st.c.beginWrite(ctx, st.s); err != nil {
		return nil, err
	}
	res, err := st.c.run(ctx, st.s)
	call(lib.reset, st.s)
	st.c.endWrite()
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (st *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	st.c.mu.Lock()
	defer st.c.mu.Unlock()
	call(lib.reset, st.s)
	call(lib.clearBindings, st.s)
	if err := bind(st.s, args); err != nil {
		return nil, err
	}
	if err := st.c.beginWrite(ctx, st.s); err != nil {
		return nil, err
	}
	return newRows(ctx, st.c, st.s, false), nil
}

func named(args []driver.Value) []driver.NamedValue {
	n := make([]driver.NamedValue, len(args))
	for i, v := range args {
		n[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return n
}

// bind binds args to the parameters of statement s.
// It must be called with the connection's mu held.
func bind(s uintptr, args []driver.NamedValue) error {
	const transient = ^uintptr(0) // SQLITE_TRANSIENT: SQLite makes its own copy
	for _, a := range args {
		i := a.Ordinal
		if a.Name != "" {
			i = 0
			for _, prefix := range []string{":", "@", "$"} {
				n := cString(prefix + a.Name)
				if i = int32Of(call(lib.bindIndex, s, uintptr(unsafe.Pointer(&n[0])))); i > 0 {
					break
				}
			}
			if i == 0 {
				return fmt.Errorf("sqlitezdl: no parameter %q", a.Name)
			}
		}
		var rc int
		switch v := a.Value.(type) {
		case nil:
			rc = int32Of(call(lib.bindNull, s, uintptr(i)))
		case int64:
			rc = bindInt64(s, i, v)
		case bool:
			b := int64(0)
			if v {
				b = 1
			}
			rc = bindInt64(s, i, b)
		case float64:
			rc = int32Of(call(lib.bindDouble, s, uintptr(i), uintptr(unsafe.Pointer(&v))))
		case string:
			b := []byte(v)
			if len(b) == 0 {
				b = []byte{0}
			}
			rc = int32Of(call(lib.bindText, s, uintptr(i), uintptr(unsafe.Pointer(&b[0])), uintptr(len(v)), transient))
		case []byte:
			if v == nil {
				rc = int32Of(call(lib.bindNull, s, uintptr(i)))
				break
			}
			b := v
			if len(b) == 0 {
				b = []byte{0}
			}
			rc = int32Of(call(lib.bindBlob, s, uintptr(i), uintptr(unsafe.Pointer(&b[0])), uintptr(len(v)), transient))
		case time.Time:
			b := []byte(v.Format(TimestampFormats[0]))
			rc = int32Of(call(lib.bindText, s, uintptr(i), uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), transient))
		default:
			return fmt.Errorf("sqlitezdl: can't bind %T", a.Value)
		}
		if rc != codeOK {
			return errorOf(0, rc)
		}
	}
	return nil
}

// bindInt64 binds v to parameter i of statement s.
// On 386 the value takes two arguments, the low half first.
func bindInt64(s uintptr, i int, v int64) int {
	if unsafe.Sizeof(uintptr(0)) == 4 {
		return int32Of(call(lib.bindInt64, s, uintptr(i), uintptr(uint32(v)), uintptr(uint64(v)>>32)))
	}
	return int32Of(call(lib.bindInt64, s, uintptr(i), uintptr(v)))
}

type rows struct {
	ctx      context.Context
	c        *conn
	s        uintptr
	own      bool // the statement is finalized on Close (a query on the connection)
	names    []string
	decltype []string
	done     bool
}

// newRows returns the rows of statement s.
// It must be called with c.mu held.
func newRows(ctx context.Context, c *conn, s uintptr, own bool) *rows {
	n := int32Of(call(lib.columnCount, s))
	r := &rows{ctx: ctx, c: c, s: s, own: own, names: make([]string, n), decltype: make([]string, n)}
	for i := range n {
		r.names[i] = goString(call(lib.columnName, s, uintptr(i)))
		r.decltype[i] = strings.ToLower(goString(call(lib.columnDecltype, s, uintptr(i))))
	}
	return r
}

func (r *rows) Columns() []string { return r.names }

func (r *rows) ColumnTypeDatabaseTypeName(i int) string { return strings.ToUpper(r.decltype[i]) }

func (r *rows) Close() error {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	if r.s == 0 {
		return nil
	}
	if r.own {
		call(lib.finalize, r.s)
	} else {
		call(lib.reset, r.s)
	}
	r.s = 0
	r.c.endWrite()
	return nil
}

func (r *rows) Next(dest []driver.Value) error {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	if r.done || r.s == 0 {
		return io.EOF
	}
	rc := r.c.step(r.s)
	if rc == codeDone {
		r.done = true
		return io.EOF
	}
	if rc != codeRow {
		if err := r.ctx.Err(); err != nil {
			return err
		}
		return errorOf(r.c.db, rc)
	}
	for i := range dest {
		dest[i] = r.column(i)
	}
	return nil
}

// column returns column i of the current row as mattn/go-sqlite3 returns it.
// It must be called with the connection's mu held.
func (r *rows) column(i int) driver.Value {
	s, ci := r.s, uintptr(i)
	switch int32Of(call(lib.columnType, s, ci)) {
	case typeInteger:
		v := call64(lib.columnInt64, s, ci)
		switch r.decltype[i] {
		case "timestamp", "datetime", "date":
			return time.Unix(v, 0)
		case "boolean":
			return v > 0
		}
		return v
	case typeFloat:
		var v float64
		call(lib.columnDouble, s, ci, uintptr(unsafe.Pointer(&v)))
		if r.decltype[i] == "timestamp" || r.decltype[i] == "datetime" || r.decltype[i] == "date" {
			sec, frac := math.Modf(v)
			return time.Unix(int64(sec), int64(frac*1e9))
		}
		return v
	case typeText:
		p := call(lib.columnText, s, ci)
		text := string(goBytes(p, int32Of(call(lib.columnBytes, s, ci))))
		switch r.decltype[i] {
		case "timestamp", "datetime", "date":
			t := strings.TrimSuffix(text, "Z")
			for _, f := range TimestampFormats {
				if v, err := time.ParseInLocation(f, t, time.UTC); err == nil {
					return v
				}
			}
		}
		return text
	case typeBlob:
		p := call(lib.columnBlob, s, ci)
		return goBytes(p, int32Of(call(lib.columnBytes, s, ci)))
	}
	return nil
}

var (
	_ driver.ConnBeginTx                    = (*conn)(nil)
	_ driver.ConnPrepareContext             = (*conn)(nil)
	_ driver.ExecerContext                  = (*conn)(nil)
	_ driver.QueryerContext                 = (*conn)(nil)
	_ driver.Pinger                         = (*conn)(nil)
	_ driver.StmtExecContext                = (*stmt)(nil)
	_ driver.StmtQueryContext               = (*stmt)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*rows)(nil)
)
