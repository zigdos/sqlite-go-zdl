# sqlite-go-zdl Go (Golang) package

Package **sqlitezdl** provides a database/sql driver for SQLite on ZDOS (https://github.com/zigdos/zdos), without CGO. It calls ZDOS's native SQLite library, SQLITE.ZDL, through syscall.SyscallN, the way Go on Windows calls DLLs. It can be used as a drop-in replacement for mattn/go-sqlite3 or modernc.org/sqlite when a program is built for ZDOS.

Complete documentation available at: https://pkg.go.dev/github.com/zigdos/sqlite-go-zdl

On other operating systems the package is empty. It is intended to be imported only for ZDOS (GOOS=zdos), and another SQLite driver should be used on other systems.

## Features and functions:

### The driver supports the following:
* driver names "sqlite3" (as mattn/go-sqlite3) and "sqlite" (as modernc.org/sqlite);
* DSN as a file path or a "file:" URI, with the options of mattn/go-sqlite3 (_foreign_keys, _busy_timeout, _journal_mode, _synchronous, _cache_size, and other _name=value pragmas), _pragma=name(value) as in modernc.org/sqlite, _txlock (deferred, immediate, exclusive), and mode=ro;
* values of types int64, float64, bool, string, []byte, time.Time, and nil;
* times stored in the text format of mattn/go-sqlite3: DATE, DATETIME, and TIMESTAMP columns are read as time.Time, BOOLEAN columns as bool;
* transactions, prepared statements, named parameters (:name, @name, $name), and several statements in one Exec;
* SQLite errors as *sqlitezdl.Error with the result code and extended result code;
* connections in parallel: SQLITE.ZDL is thread-safe, and a locked database is waited for by SQLite itself, up to _busy_timeout (5 seconds by default);
* writers of one program in turn: a connection that writes takes the database file's turn until its transaction ends, so no writer waits on SQLite's retries while others go first.

### Limits:
* no callbacks from SQLite into Go: SQL functions, collations, and hooks cannot be written in Go;
* no WAL journal mode, because SQLite on ZDOS is built without it.

### Requirements:
* Go for ZDOS with syscall.LoadLibrary, syscall.GetProcAddress, and syscall.SyscallN;
* SQLITE.ZDL built thread-safe, with the zdos_sqlite3_bind_double and zdos_sqlite3_column_double functions, in the program's folder or in \LIBS on the boot drive.

## Installation and use:

### How to use in your project:

Add `_ "github.com/zigdos/sqlite-go-zdl"` to the import section of a *.go file that has a `//go:build zdos` constraint, and import another driver in a file with `//go:build !zdos`.

Run in the package folder:  
```shell
go mod tidy  
GOOS=zdos GOARCH=amd64 go build  
```

### Basic use code example:

File sqlite_zdos.go:
```go
//go:build zdos

package main

import _ "github.com/zigdos/sqlite-go-zdl"
```

File sqlite_other.go:
```go
//go:build !zdos

package main

import _ "modernc.org/sqlite"
```

File main.go:
```go
package main

import (
	"database/sql"
	"fmt"
	"log"
)

func main() {

	// Opening database
	db, err := sql.Open("sqlite", "books.db?_foreign_keys=on")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	db.Exec("CREATE TABLE IF NOT EXISTS books (ID INTEGER PRIMARY KEY, BookTitle TEXT, YearPublished INTEGER)")

	// Inserting a row
	res, err := db.Exec("INSERT INTO books (BookTitle, YearPublished) VALUES (?, ?)", "Alice's Adventures in Wonderland", 1865)
	if err != nil {
		log.Fatal(err)
	}
	id, _ := res.LastInsertId()

	// Loading the row
	var title string
	var year int
	err = db.QueryRow("SELECT BookTitle, YearPublished FROM books WHERE ID = ?", id).Scan(&title, &year)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(title, year)

}
```
