package postgres

import (
	"context"
	"database/sql"
	"net"
	"strconv"
	"time"

	"github.com/lib/pq"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

const updates = "agenty_sessions"

func work(shard int) string { return "agenty_work_" + strconv.Itoa(shard) }

// NOTIFY is delivered only after COMMIT. Send IDs, never prompts or endpoints.
func (s *Store) commitChange(ctx context.Context, tx *sql.Tx, id string, reconcile bool) error {
	if _, err := tx.ExecContext(ctx, "SELECT pg_notify($1,$2)", updates+s.channelSuffix, id); err != nil {
		return err
	}
	if reconcile {
		if _, err := tx.ExecContext(ctx, "SELECT pg_notify($1,$2)", work(session.Shard(id))+s.channelSuffix, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) ListenUpdates(ctx context.Context, changed func(string), connected func(bool)) error {
	return s.listen(ctx, updates, changed, connected, 30*time.Second)
}

func (s *Store) ListenWork(ctx context.Context, shard int, changed func(string), connected func(bool)) error {
	return s.listen(ctx, work(shard), changed, connected, 30*time.Second)
}

// A blocked Listener.Ping holds pq's mutex, so even Close cannot interrupt
// it. Tie every socket (including reconnects) to the subscription lifetime.
type listenerDialer struct{ ctx context.Context }

func (d listenerDialer) Dial(network, address string) (net.Conn, error) {
	return d.DialTimeout(network, address, 5*time.Second)
}

func (d listenerDialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	dialer := net.Dialer{Timeout: timeout}
	c, err := dialer.DialContext(d.ctx, network, address)
	if err != nil {
		return nil, err
	}
	return &listenerSocket{c, context.AfterFunc(d.ctx, func() { c.Close() })}, nil
}

type listenerSocket struct {
	net.Conn
	stop func() bool
}

func (c *listenerSocket) Close() error {
	c.stop()
	return c.Conn.Close()
}

func (c *listenerSocket) Read(buf []byte) (int, error) {
	// A healthy idle connection replies to the 30s keepalive.
	if err := c.SetReadDeadline(time.Now().Add(45 * time.Second)); err != nil {
		return 0, err
	}
	return c.Conn.Read(buf)
}

func (s *Store) listen(parent context.Context, channel string, changed func(string), connected func(bool), interval time.Duration) error {
	ctx, cancel := context.WithCancel(parent)
	l := pq.NewDialListener(listenerDialer{ctx}, s.dsn, time.Second, 10*time.Second, func(event pq.ListenerEventType, _ error) {
		if event == pq.ListenerEventDisconnected {
			connected(false)
		}
	})
	stop := context.AfterFunc(ctx, func() { l.Close() })
	defer func() { cancel(); stop(); l.Close() }()
	if err := l.Listen(channel + s.channelSuffix); err != nil {
		return err
	}
	connected(true)
	// Only this goroutine issues keepalives. Neither a slow application
	// callback nor Ping can stop the separate notification pump.
	events := make(chan string)
	done := make(chan struct{})
	go func() {
		defer close(done)
		pump(ctx, l.Notify, events)
	}()
	defer func() { cancel(); <-done }()
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			_ = l.Ping()
		case id, ok := <-events:
			if !ok {
				return ctx.Err()
			}
			if id == "" {
				connected(true)
			} else {
				changed(id)
			}
		}
	}
}

// IDs describe the latest committed state. Coalesce duplicates while a
// callback is busy. A reconnect or overflow requires a full snapshot/scan.
// Keep draining during cancellation until pq has closed the stream.
func pump(ctx context.Context, in <-chan *pq.Notification, out chan<- string) {
	defer close(out)
	pending := make(map[string]bool)
	var order []string
	for {
		var send chan<- string
		var next string
		if len(order) > 0 {
			send, next = out, order[0]
		}
		select {
		case <-ctx.Done():
			for range in {
			}
			return
		case n, ok := <-in:
			if !ok {
				return
			}
			if n == nil || len(pending) >= 1024 {
				clear(pending)
				order = []string{""}
			} else if !pending[n.Extra] {
				pending[n.Extra] = true
				order = append(order, n.Extra)
			}
		case send <- next:
			delete(pending, next)
			order = order[1:]
		}
	}
}

const active = "shard_id = $1 AND state = ANY($2)"

func (s *Store) ActiveIDs(ctx context.Context, shard int) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT id FROM sessions WHERE "+active, shard, pq.Array(session.ActiveStates()))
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
