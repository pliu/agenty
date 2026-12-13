package postgres

import (
	"context"
	"database/sql"
	"strconv"
	"time"

	"github.com/lib/pq"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

const updates = "agenty_sessions"

func work(shard int) string { return "agenty_work_" + strconv.Itoa(shard) }

// NOTIFY is delivered only after COMMIT. Send IDs, never prompts or endpoints.
func commitChange(ctx context.Context, tx *sql.Tx, id string, reconcile bool) error {
	if _, err := tx.ExecContext(ctx, "SELECT pg_notify($1,$2)", updates, id); err != nil {
		return err
	}
	if reconcile {
		if _, err := tx.ExecContext(ctx, "SELECT pg_notify($1,$2)", work(session.Shard(id)), id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Listen subscribes to the API stream (nil shards) or the assigned work channels.
// Resync after subscribing and on reconnect to cover gaps in delivery.
func (s *Store) Listen(ctx context.Context, shards []int, changed func(string), connected func(bool)) error {
	l := pq.NewListener(s.dsn, time.Second, 10*time.Second, func(event pq.ListenerEventType, _ error) {
		if event == pq.ListenerEventDisconnected {
			connected(false)
		}
	})
	stop := context.AfterFunc(ctx, func() { l.Close() })
	defer stop()
	defer l.Close()
	if shards == nil {
		if err := l.Listen(updates); err != nil {
			return err
		}
	} else {
		for _, id := range shards {
			if err := l.Listen(work(id)); err != nil {
				return err
			}
		}
	}
	connected(true)
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			_ = l.Ping() // The listener reconnects and sends nil on connection loss.
		case n, ok := <-l.Notify:
			if !ok {
				return ctx.Err()
			}
			if n == nil {
				connected(true)
			} else {
				changed(n.Extra)
			}
		}
	}
}

const active = "shard_id = ANY($1) AND state = ANY($2)"

func (s *Store) ActiveIDs(ctx context.Context, shards []int) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT id FROM sessions WHERE "+active, pq.Array(shards), pq.Array(session.ActiveStates()))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
