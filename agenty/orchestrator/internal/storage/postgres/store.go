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

type Store struct {
	// Configure before sharing the pool. Storage does not depend on Prometheus.
	OnOperation func(string, time.Duration, error)
	db          *sql.DB
	dsn         string

	channelSuffix string
}

const DefaultPoolSize = 10

func Open(dsn string) (*Store, error) { return OpenWithLimit(dsn, DefaultPoolSize) }

func OpenWithLimit(dsn string, limit int) (*Store, error) {
	if limit < 1 {
		return nil, errors.New("database connection limit must be positive")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(limit)
	db.SetMaxIdleConns(4)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// PostgreSQL runs the multi-statement schema in one implicit transaction.
	if _, err := db.ExecContext(ctx, strings.ReplaceAll(schema, "@shard_count@", strconv.Itoa(session.ShardCount))); err != nil {
		db.Close()
		return nil, err
	}
	// PostgreSQL NOTIFY channels span all schemas in a database.
	var suffix string
	if err := db.QueryRowContext(ctx, `SELECT CASE WHEN current_schema()='public' THEN '' ELSE '_'||current_schema()::regnamespace::oid::text END`).Scan(&suffix); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, dsn: dsn, channelSuffix: suffix}, nil
}

func (s *Store) measure(op string, start time.Time, err *error) {
	if s.OnOperation != nil {
		s.OnOperation(op, time.Since(start), *err)
	}
}

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) Close() error { return s.db.Close() }

type scanner interface{ Scan(...any) error }
