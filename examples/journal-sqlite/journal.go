package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"go.kitva.io/kitva/journal"
	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS store (id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS objects (key TEXT PRIMARY KEY, tag TEXT NOT NULL, data BLOB);
CREATE TABLE IF NOT EXISTS entries (log TEXT NOT NULL, idx INTEGER NOT NULL, data BLOB, PRIMARY KEY (log, idx));
`

// Journal is a journal in one SQLite file: objects in the table objects, entries in the table entries.
type Journal struct {
	db    *sql.DB
	store string
	turn  chan struct{}
}

var _ journal.Journal = (*Journal)(nil)

// Open opens the journal in the SQLite file at path, and creates the file if it is absent.
func Open(ctx context.Context, path string) (*Journal, error) {
	return open(ctx, path, "WAL", 10*time.Second)
}

func open(ctx context.Context, path, journalMode string, busy time.Duration) (*Journal, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	pragmas := url.Values{"_pragma": {
		fmt.Sprintf("busy_timeout(%d)", busy.Milliseconds()),
		"journal_mode(" + journalMode + ")",
		"synchronous(FULL)",
		"fullfsync(1)",
	}}
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: abs, RawQuery: pragmas.Encode()}).String())
	if err != nil {
		return nil, err
	}
	id, err := prepare(ctx, db)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("journal-sqlite: open %s: %w", abs, err)
	}
	return &Journal{db: db, store: abs + "#" + id, turn: make(chan struct{}, 1)}, nil
}

// prepare creates the tables that are absent and returns the random value the file keeps, which its first open wrote.
func prepare(ctx context.Context, db *sql.DB) (id string, err error) {
	if _, err := db.ExecContext(ctx, schema); err != nil {
		return "", err
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO store (id) SELECT ? WHERE NOT EXISTS (SELECT 1 FROM store)`, rand.Text()); err != nil {
		return "", err
	}
	err = db.QueryRowContext(ctx, `SELECT id FROM store`).Scan(&id)
	return id, err
}

// Store is the identity of the store: the random value kept in the file, which a copy of the file carries too,
// joined with the file's absolute path.
func (j *Journal) Store() string {
	return j.store
}

func (j *Journal) Close() error {
	return j.db.Close()
}

// exec runs a write once the writes of this process that came before it have ended. SQLite keeps no queue for its
// one write lock: a connection that finds it taken sleeps and looks again, up to 100 ms at a time, so beside a
// stream of other writes a renewal of Kitva's lock can wait past its deadline. A writer in another process on the
// file still waits that way.
func (j *Journal) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	select {
	case j.turn <- struct{}{}:
		defer func() { <-j.turn }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return j.db.ExecContext(ctx, query, args...)
}

func (j *Journal) Get(ctx context.Context, key string) ([]byte, string, error) {
	var data []byte
	var tag string
	err := j.db.QueryRowContext(ctx, `SELECT data, tag FROM objects WHERE key = ?`, key).Scan(&data, &tag)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, "", journal.ErrNotFound
	}
	if err != nil {
		return nil, "", err
	}
	return data, tag, nil
}

func (j *Journal) Create(ctx context.Context, key string, data []byte) (string, error) {
	tag := rand.Text()
	r, err := j.exec(ctx, `INSERT INTO objects (key, tag, data) VALUES (?, ?, ?) ON CONFLICT DO NOTHING`, key, tag, data)
	if err := changed(r, err); err != nil {
		return "", err
	}
	return tag, nil
}

func (j *Journal) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	newTag := rand.Text()
	r, err := j.exec(ctx, `UPDATE objects SET tag = ?, data = ? WHERE key = ? AND tag = ?`, newTag, data, key, tag)
	if err := changed(r, err); err != nil {
		return "", err
	}
	return newTag, nil
}

func (j *Journal) List(ctx context.Context, dir string) ([]string, error) {
	if !strings.HasSuffix(dir, "/") {
		return nil, fmt.Errorf("journal-sqlite: %q does not end in a slash", dir)
	}
	// '0' is the byte after '/', so the range holds every key that starts with dir.
	rows, err := j.db.QueryContext(ctx, `SELECT key FROM objects WHERE key > ? AND key < ?`, dir, dir[:len(dir)-1]+"0")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return keys, nil
}

func (j *Journal) Delete(ctx context.Context, keys ...string) error {
	_, err := j.exec(ctx, `DELETE FROM objects WHERE key IN (`+marks(len(keys))+`)`, values(keys)...)
	return err
}

func (j *Journal) Append(ctx context.Context, log string, index uint64, data []byte) error {
	r, err := j.exec(ctx, `INSERT INTO entries (log, idx, data) VALUES (?, ?, ?) ON CONFLICT DO NOTHING`, log, index, data)
	return changed(r, err)
}

func (j *Journal) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	var data []byte
	err := j.db.QueryRowContext(ctx, `SELECT data FROM entries WHERE log = ? AND idx = ?`, log, index).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, journal.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (j *Journal) Trim(ctx context.Context, log string, indexes ...uint64) error {
	_, err := j.exec(ctx, `DELETE FROM entries WHERE log = ? AND idx IN (`+marks(len(indexes))+`)`, append([]any{log}, values(indexes)...)...)
	return err
}

// changed reads a conditional write's answer: a statement that ran and changed no row was refused by the
// database's own evaluation of its condition, and any error leaves the outcome not known.
func changed(r sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	switch {
	case err != nil:
		return err
	case n == 0:
		return journal.ErrRefused
	}
	return nil
}

func marks(n int) string {
	return strings.TrimPrefix(strings.Repeat(",?", n), ",")
}

func values[T any](vs []T) []any {
	out := make([]any, len(vs))
	for i, v := range vs {
		out[i] = v
	}
	return out
}
