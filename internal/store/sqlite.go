package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/xenkrypt/qren/internal/model"
	_ "modernc.org/sqlite"
)

var ErrNotFound = errors.New("job not found")

// Fixed-width so TEXT timestamps sort lexicographically.
const timeFmt = "2006-01-02T15:04:05.000000000Z"

const schema = `
CREATE TABLE IF NOT EXISTS jobs (
	id TEXT PRIMARY KEY,
	type TEXT NOT NULL,
	payload TEXT NOT NULL DEFAULT '{}',
	status TEXT NOT NULL,
	attempts INTEGER NOT NULL DEFAULT 0,
	max_attempts INTEGER NOT NULL DEFAULT 3,
	idempotency_key TEXT UNIQUE,
	last_error TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs(created_at);`

const cols = `id, type, payload, status, attempts, max_attempts, idempotency_key, last_error, created_at, updated_at`

type Store struct{ db *sql.DB }

func Open(path string) (*Store, error) {
	// Pragmas go in the DSN so every pooled connection gets them.
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

// CreateJob inserts job, or returns the existing job with the same idempotency key (created=false).
func (s *Store) CreateJob(ctx context.Context, job *model.Job) (*model.Job, bool, error) {
	var key any
	if job.IdempotencyKey != "" {
		key = job.IdempotencyKey
	}
	now := time.Now().UTC()
	job.CreatedAt, job.UpdatedAt = now, now
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO jobs (`+cols+`) VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(idempotency_key) DO NOTHING`,
		job.ID, job.Type, string(job.Payload), job.Status, job.Attempts, job.MaxAttempts, key,
		job.LastError, now.Format(timeFmt), now.Format(timeFmt))
	if err != nil {
		return nil, false, err
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return job, true, nil
	}
	row := s.db.QueryRowContext(ctx, `SELECT `+cols+` FROM jobs WHERE idempotency_key = ?`, job.IdempotencyKey)
	existing, err := scanJob(row)
	if err != nil {
		return nil, false, err
	}
	return existing, false, nil
}

func (s *Store) GetJob(ctx context.Context, id string) (*model.Job, error) {
	return scanJob(s.db.QueryRowContext(ctx, `SELECT `+cols+` FROM jobs WHERE id = ?`, id))
}

// ListJobs returns newest first; an empty status means all.
func (s *Store) ListJobs(ctx context.Context, status string, limit int) ([]*model.Job, error) {
	if limit <= 0 {
		limit = 50
	}
	q, args := `SELECT `+cols+` FROM jobs`, []any{}
	if status != "" {
		q += ` WHERE status = ?`
		args = append(args, status)
	}
	rows, err := s.db.QueryContext(ctx, q+` ORDER BY created_at DESC LIMIT ?`, append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := []*model.Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func (s *Store) UpdateJobStatus(ctx context.Context, id, status string, attempts int, lastError string) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE jobs SET status = ?, attempts = ?, last_error = ?, updated_at = ? WHERE id = ?`,
		status, attempts, lastError, time.Now().UTC().Format(timeFmt), id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// GetStatusCounts returns a count for every status, zero-filled.
func (s *Store) GetStatusCounts(ctx context.Context) (map[string]int, error) {
	counts := make(map[string]int, len(model.Statuses))
	for _, st := range model.Statuses {
		counts[st] = 0
	}
	rows, err := s.db.QueryContext(ctx, `SELECT status, COUNT(*) FROM jobs GROUP BY status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var st string
		var n int
		if err := rows.Scan(&st, &n); err != nil {
			return nil, err
		}
		counts[st] = n
	}
	return counts, rows.Err()
}

type scanner interface{ Scan(dest ...any) error }

func scanJob(r scanner) (*model.Job, error) {
	var j model.Job
	var payload, created, updated string
	var key sql.NullString
	err := r.Scan(&j.ID, &j.Type, &payload, &j.Status, &j.Attempts, &j.MaxAttempts, &key, &j.LastError, &created, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	j.Payload = []byte(payload)
	j.IdempotencyKey = key.String
	if j.CreatedAt, err = time.Parse(timeFmt, created); err != nil {
		return nil, err
	}
	if j.UpdatedAt, err = time.Parse(timeFmt, updated); err != nil {
		return nil, err
	}
	return &j, nil
}
