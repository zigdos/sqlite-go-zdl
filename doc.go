// Package sqlitezdl provides a database/sql driver for SQLite on ZDOS (https://github.com/zigdos/zdos), without cgo.
// It calls ZDOS's native SQLite library, SQLITE.ZDL, through syscall.SyscallN, the way Go on Windows calls DLLs.
// It can be used as a drop-in replacement for mattn/go-sqlite3 or modernc.org/sqlite when a program is built for ZDOS.
// Basic example code (how to use) can be found at: https://github.com/zigdos/sqlite-go-zdl
//
// On other operating systems the package is empty. It is intended to be imported only for ZDOS (GOOS=zdos),
// from a file with a "//go:build zdos" constraint, and another SQLite driver should be used on other systems.
//
// The driver registers itself as "sqlite3" and "sqlite". It accepts the DSN options of mattn/go-sqlite3
// (path?_foreign_keys=on&_busy_timeout=5000) and _pragma=name(value) parameters of modernc.org/sqlite.
// Times are stored as mattn/go-sqlite3 stores them; DATE, DATETIME, and TIMESTAMP columns are read as time.Time,
// BOOLEAN columns as bool.
package sqlitezdl
