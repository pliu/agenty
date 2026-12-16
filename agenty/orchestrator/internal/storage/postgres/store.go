package postgres

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

//go:embed schema.sql
var schema string

var _ session.APIStore = (*Store)(nil)

type operations struct {
	// Configure before sharing the pool. Storage does not depend on Prometheus.
	OnOperation func(string, time.Duration, error)
}

type Store struct {
	operations
	db  *sql.DB
	dsn string

	channelSuffix string
}

const DefaultPoolSize = 10

func Open(dsn string) (*Store, error) { return OpenWithLimit(dsn, DefaultPoolSize) }

func openPool(dsn string, limit int, ddl string) (*sql.DB, error) {
	if limit < 1 {
		return nil, errors.New("database connection limit must be positive")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(limit)
	db.SetMaxIdleConns(4)
	if ddl == "" {
		return db, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// PostgreSQL runs the multi-statement schema in one implicit transaction.
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func OpenWithLimit(dsn string, limit int) (*Store, error) {
	db, err := openPool(dsn, limit, strings.ReplaceAll(schema, "@shard_count@", strconv.Itoa(session.ShardCount)))
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// PostgreSQL NOTIFY channels span all schemas in a database.
	var suffix string
	if err := db.QueryRowContext(ctx, `SELECT CASE WHEN current_schema()='public' THEN '' ELSE '_'||current_schema()::regnamespace::oid::text END`).Scan(&suffix); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, dsn: dsn, channelSuffix: suffix}, nil
}

func (s *operations) measure(op string, start time.Time, err *error) {
	if s.OnOperation != nil {
		s.OnOperation(op, time.Since(start), *err)
	}
}

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) Close() error { return s.db.Close() }

type scanner interface{ Scan(...any) error }
