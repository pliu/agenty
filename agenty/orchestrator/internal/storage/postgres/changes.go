package postgres

import (
	"context"
	"database/sql"
	"net"
	"strconv"
	"sync"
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

// ListenWork multiplexes the owned shard channels on one connection.
// Only the pump consumer changes subscriptions or dispatches work.
func (s *Store) ListenWork(ctx context.Context, subscriptions <-chan session.WorkSubscription, connected func(bool)) error {
	targets := &workTargets{}
	return s.runListener(ctx, feed{subscriptions: subscriptions, targets: targets, changed: targets.enqueue}, connected, 30*time.Second)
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
	return s.runListener(parent, feed{channel: channel, changed: changed}, connected, interval)
}

type workTargets [session.ShardCount]session.WorkSubscription

func (targets *workTargets) enqueue(id string) {
	if t := targets[session.Shard(id)].Target; t != nil {
		t.Enqueue(id)
	}
}

func (targets *workTargets) change(l *pq.Listener, sub session.WorkSubscription, suffix string) error {
	name := work(sub.Shard) + suffix
	previous := targets[sub.Shard].Target
	switch {
	case sub.Target == nil && previous != nil:
		if err := l.Unlisten(name); err != nil {
			return err
		}
	case sub.Target != nil && previous == nil:
		if err := l.Listen(name); err != nil {
			return err
		}
	}
	targets[sub.Shard] = sub
	return nil
}

type feed struct {
	channel       string
	changed       func(string)
	subscriptions <-chan session.WorkSubscription
	targets       *workTargets
}

func keepAlive(ctx context.Context, l *pq.Listener, interval time.Duration) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			_ = l.Ping()
		}
	}
}

func (s *Store) runListener(parent context.Context, f feed, connected func(bool), interval time.Duration) error {
	ctx, cancel := context.WithCancel(parent)
	// Listener callbacks and pump resyncs run on separate goroutines.
	// A queued overflow must never resurrect a disconnected listener.
	var mu sync.Mutex
	online := false
	initial := make(chan struct{})
	resync := func() {
		mu.Lock()
		defer mu.Unlock()
		if online && ctx.Err() == nil {
			if f.targets != nil {
				for _, sub := range f.targets {
					if sub.Target != nil {
						sub.Target.Rescan()
					}
				}
			}
			connected(true)
		}
	}
	l := pq.NewDialListener(listenerDialer{ctx}, s.dsn, time.Second, 10*time.Second, func(event pq.ListenerEventType, _ error) {
		mu.Lock()
		defer mu.Unlock()
		online = event == pq.ListenerEventConnected || event == pq.ListenerEventReconnected
		if event == pq.ListenerEventConnected {
			close(initial)
		}
		if !online {
			connected(false)
		}
	})
	stop := context.AfterFunc(ctx, func() { l.Close() })
	events := make(chan string)
	var background sync.WaitGroup
	background.Go(func() { pump(ctx, l.Notify, events) })
	background.Go(func() { keepAlive(ctx, l, interval) })
	defer func() { cancel(); stop(); l.Close(); background.Wait() }()
	// pq wakes Listen waiters just before publishing its first Connected
	// callback. Wait for both before advertising the first subscription.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-initial:
	}
	if f.channel != "" {
		if err := l.Listen(f.channel + s.channelSuffix); err != nil {
			return err
		}
	}
	// The first successful connection has no reconnect marker, even after
	// failed attempts. An idle controller has no subscription to trigger this.
	resync()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case sub, open := <-f.subscriptions:
			if !open {
				return nil
			}
			if err := f.targets.change(l, sub, s.channelSuffix); err != nil {
				return err
			}
			if sub.Target != nil {
				sub.Target.Rescan()
			}
		case id, ok := <-events:
			if !ok {
				return ctx.Err()
			}
			if id == "" {
				resync()
			} else {
				f.changed(id)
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

const active = "shard_id = $1 AND (state = ANY($2) OR reader_id<>'')"

func (s *Store) ActiveIDs(ctx context.Context, shard int) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `WITH expired AS (
        DELETE FROM resource_cleanup WHERE shard_id=$1 AND expires_at<=now()
    ) SELECT id FROM sessions WHERE `+active+`
        UNION ALL SELECT id FROM resource_cleanup WHERE shard_id=$1 AND expires_at>now()`, shard, pq.Array(session.ActiveStates()))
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
