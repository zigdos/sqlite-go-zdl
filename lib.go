//go:build zdos

package sqlitezdl

import (
	"fmt"
	"sync"
	"syscall"
	"unsafe"
)

// lib holds the addresses of the SQLITE.ZDL functions the driver calls.
var lib struct {
	once sync.Once
	err  error

	open, close, errmsg, extendedErrcode                 uintptr
	prepare, finalize, reset, clearBindings, step        uintptr
	bindCount, bindIndex, bindNull, bindInt64, bindText  uintptr
	bindBlob, bindDouble                                 uintptr
	columnCount, columnName, columnDecltype, columnType  uintptr
	columnInt64, columnDouble, columnText, columnBlob    uintptr
	columnBytes, changes, lastInsertRowid, getAutocommit uintptr
	libversion, busyTimeout, threadsafe, stmtReadonly    uintptr
	sql                                                  uintptr
}

func load() error {
	lib.once.Do(func() {
		h, err := syscall.LoadLibrary("SQLITE")
		if err != nil {
			lib.err = fmt.Errorf("sqlitezdl: SQLITE.ZDL: %w", err)
			return
		}
		for _, f := range []struct {
			name string
			p    *uintptr
		}{
			{"sqlite3_open_v2", &lib.open},
			{"sqlite3_close_v2", &lib.close},
			{"sqlite3_errmsg", &lib.errmsg},
			{"sqlite3_extended_errcode", &lib.extendedErrcode},
			{"sqlite3_prepare_v2", &lib.prepare},
			{"sqlite3_finalize", &lib.finalize},
			{"sqlite3_reset", &lib.reset},
			{"sqlite3_clear_bindings", &lib.clearBindings},
			{"sqlite3_step", &lib.step},
			{"sqlite3_bind_parameter_count", &lib.bindCount},
			{"sqlite3_bind_parameter_index", &lib.bindIndex},
			{"sqlite3_bind_null", &lib.bindNull},
			{"sqlite3_bind_int64", &lib.bindInt64},
			{"sqlite3_bind_text", &lib.bindText},
			{"sqlite3_bind_blob", &lib.bindBlob},
			{"zdos_sqlite3_bind_double", &lib.bindDouble},
			{"sqlite3_column_count", &lib.columnCount},
			{"sqlite3_column_name", &lib.columnName},
			{"sqlite3_column_decltype", &lib.columnDecltype},
			{"sqlite3_column_type", &lib.columnType},
			{"sqlite3_column_int64", &lib.columnInt64},
			{"zdos_sqlite3_column_double", &lib.columnDouble},
			{"sqlite3_column_text", &lib.columnText},
			{"sqlite3_column_blob", &lib.columnBlob},
			{"sqlite3_column_bytes", &lib.columnBytes},
			{"sqlite3_changes", &lib.changes},
			{"sqlite3_last_insert_rowid", &lib.lastInsertRowid},
			{"sqlite3_get_autocommit", &lib.getAutocommit},
			{"sqlite3_libversion", &lib.libversion},
			{"sqlite3_busy_timeout", &lib.busyTimeout},
			{"sqlite3_threadsafe", &lib.threadsafe},
			{"sqlite3_stmt_readonly", &lib.stmtReadonly},
			{"sqlite3_sql", &lib.sql},
		} {
			p, err := syscall.GetProcAddress(h, f.name)
			if err != nil {
				lib.err = fmt.Errorf("sqlitezdl: SQLITE.ZDL has no %s (an older ZDOS?)", f.name)
				return
			}
			*f.p = p
		}
		if call(lib.threadsafe) == 0 {
			lib.err = fmt.Errorf("sqlitezdl: SQLITE.ZDL is not thread-safe (an older ZDOS?)")
		}
	})
	return lib.err
}

// Version returns the SQLite version of SQLITE.ZDL, or an empty string if the
// library cannot be loaded.
func Version() string {
	if load() != nil {
		return ""
	}
	return goString(call(lib.libversion))
}

// call calls the library function fn and returns its result.
// Pointers are converted to uintptr in its argument list:
// uintptrescapes keeps the memory they point to alive until it returns.
//
//go:uintptrescapes
//go:noinline
func call(fn uintptr, args ...uintptr) uintptr {
	r, _, _ := syscall.SyscallN(fn, args...)
	return r
}

// call64 is like call for functions with a 64-bit result
// (on 386 the upper half of the result comes in r2).
//
//go:uintptrescapes
//go:noinline
func call64(fn uintptr, args ...uintptr) int64 {
	r, r2, _ := syscall.SyscallN(fn, args...)
	if unsafe.Sizeof(uintptr(0)) == 4 {
		return int64(uint64(r) | uint64(r2)<<32)
	}
	return int64(r)
}

// int32Of converts a C int result to int.
func int32Of(r uintptr) int { return int(int32(r)) }

// cMemory converts p, an address in SQLite's memory, to a pointer.
// That memory is not Go's, so the garbage collector never moves or frees it.
func cMemory(p uintptr) unsafe.Pointer {
	return *(*unsafe.Pointer)(unsafe.Pointer(&p))
}

// goString returns a copy of the C string at p.
func goString(p uintptr) string {
	if p == 0 {
		return ""
	}
	n := 0
	for *(*byte)(unsafe.Add(cMemory(p), n)) != 0 {
		n++
	}
	return string(unsafe.Slice((*byte)(cMemory(p)), n))
}

// goBytes returns a copy of the n bytes at p.
func goBytes(p uintptr, n int) []byte {
	b := make([]byte, n)
	if p != 0 && n > 0 {
		copy(b, unsafe.Slice((*byte)(cMemory(p)), n))
	}
	return b
}

// cString returns s with a terminating NUL as a byte slice in Go memory.
func cString(s string) []byte {
	b := make([]byte, len(s)+1)
	copy(b, s)
	return b
}
