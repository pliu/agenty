package postgres

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

func TestFenceBlocksEvenFreshReadsByPreviousOwner(t *testing.T) {
	ctx := t.Context()
	dsn := testdb.URL(t)
	api, db := testSessions(t, dsn)
	_, peer := testSessions(t, dsn)
	s, err := api.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	shard := session.Shard(s.ID)
	valid := func(context.Context, int) error { return nil }
	old, err := db.Fence(ctx, shard, valid)
	if err != nil {
		t.Fatal(err)
	}
	current, err := peer.Fence(ctx, shard, valid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Fence(ctx, shard, func(context.Context, int) error { return ErrFenced }); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if err := current.Check(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := api.SetTitle(ctx, s.ID, "fresh", false); err != nil {
		t.Fatal(err)
	}
	fresh, err := old.GetForReconcile(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Check(ctx, s.ID); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if ok, err := old.SaveObservation(ctx, fresh, session.Observation{}); ok || !errors.Is(err, ErrFenced) {
		t.Fatal(ok, err)
	}
	if ok, err := old.Delete(ctx, s.ID, fresh.Revision); ok || !errors.Is(err, ErrFenced) {
		t.Fatal(ok, err)
	}
	if ok, err := current.SaveObservation(ctx, fresh, session.Observation{}); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, err := current.Delete(ctx, s.ID, fresh.Revision+1); !ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestDistributedNotificationsAndFilteredScan(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dsn := testdb.URL(t)
	api, db := testSessions(t, dsn)
	_, peer := testSessions(t, dsn)
	s, err := api.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	shard := session.Shard(s.ID)
	// The shard is stored independently of DB connection and process.
	ids, err := peer.ActiveIDs(ctx, shard)
	if err != nil || len(ids) != 1 || ids[0] != s.ID {
		t.Fatal(ids, err)
	}
	ids, err = peer.ActiveIDs(ctx, (shard+1)%session.ShardCount)
	if err != nil || len(ids) != 0 {
		t.Fatal(ids, err)
	}
	listen := func(channel string) chan string {
		events := make(chan string, 128)
		ready := make(chan struct{}, 1)
		done := make(chan error, 1)
		go func() {
			done <- peer.listen(ctx, channel, func(id string) { events <- id }, func(ok bool) {
				if ok {
					ready <- struct{}{}
				}
			}, time.Second)
		}()
		select {
		case <-ready:
		case err := <-done:
			t.Fatal(err)
		case <-time.After(5 * time.Second):
			t.Fatal("subscription timeout")
		}
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("listener leaked")
			}
		})
		return events
	}
	updates := listen(updates)
	owned := listen(work(shard))
	expect := func(ch chan string) {
		timeout := time.After(3 * time.Second)
		for {
			select {
			case id := <-ch:
				if id == s.ID {
					return
				}
			case <-timeout:
				t.Fatal("missing change")
			}
		}
	}
	if err := api.Transition(ctx, s, session.StateReady, "", "worker"); err != nil {
		t.Fatal(err)
	}
	expect(updates)
	expect(owned)
	if ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, "worker", 1, session.CostUpdate{}); !ok || err != nil {
		t.Fatal(ok, err)
	}
	expect(updates)
	select {
	case id := <-owned:
		if id == s.ID {
			t.Fatal("cost update triggered reconciliation")
		}
	case <-time.After(50 * time.Millisecond):
	}
}

func TestCancelledDispatch(t *testing.T) {
	ctx := t.Context()
	dsn := testdb.URL(t)
	svc, _ := testSessions(t, dsn)
	peer, _ := testSessions(t, dsn)
	for _, action := range []string{"stop", "delete"} {
		s, err := svc.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeOneShot}, "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = svc.Submit(ctx, s.ID, "key", "task"); err != nil {
			t.Fatal(err)
		}
		s, err = svc.Get(ctx, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err = svc.Observe(ctx, s, session.StateReady, "", "pod", "addr"); err != nil {
			t.Fatal(err)
		}
		s, err = svc.Get(ctx, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		attempts := 0
		lost := errors.New("lost response")
		send := func(context.Context) (int64, error) { attempts++; return 0, lost }
		if err = svc.Dispatch(ctx, &s, send); !errors.Is(err, lost) {
			t.Fatal(err)
		}
		if action == "stop" {
			_, err = peer.Stop(ctx, s.ID)
		} else {
			_, err = peer.MarkDeleting(ctx, s.ID)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err = svc.Dispatch(ctx, &s, send); err != nil || attempts != 1 {
			t.Fatalf("sent after %s, attempts=%d err=%v", action, attempts, err)
		}
	}
}

func TestShardMigrationMatchesGo(t *testing.T) {
	ctx := t.Context()
	dsn := testdb.URL(t)
	svc, db := testSessions(t, dsn)
	s, err := svc.Create(ctx, session.Options{Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.db.ExecContext(ctx, "ALTER TABLE sessions ALTER COLUMN shard_id DROP NOT NULL; UPDATE sessions SET shard_id=NULL"); err != nil {
		t.Fatal(err)
	}
	_, migrated := testSessions(t, dsn)
	var count int
	if err := migrated.db.QueryRowContext(ctx, "SELECT count(*) FROM shard_fences").Scan(&count); err != nil || count != session.ShardCount {
		t.Fatal(count, err)
	}
	var shard int
	if err = migrated.db.QueryRowContext(ctx, "SELECT shard_id FROM sessions WHERE id=$1", s.ID).Scan(&shard); err != nil || shard != session.Shard(s.ID) {
		t.Fatal(shard, err)
	}
}

func TestListenerDrainsWhileCallbackAndKeepaliveOverlap(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, db := testSessions(t, testdb.URL(t))
	const channel = "agenty_test_backlog"
	ready, gate := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	received := make(chan string, 300)
	go func() {
		done <- db.listen(ctx, channel, func(id string) {
			received <- id
			select {
			case <-gate:
			case <-ctx.Done():
			}
		}, func(ok bool) {
			if ok {
				close(ready)
			}
		}, 10*time.Millisecond)
	}()
	select {
	case <-ready:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("startup")
	}
	if _, err := db.db.ExecContext(ctx, "SELECT pg_notify($1, 's'||i) FROM generate_series(1,300) AS i", channel+db.channelSuffix); err != nil {
		t.Fatal(err)
	}
	timeout := time.After(5 * time.Second)
	for i := 1; i <= 300; i++ {
		select {
		case id := <-received:
			if id != "s"+strconv.Itoa(i) {
				t.Fatal(i, id)
			}
			if i == 1 {
				time.Sleep(50 * time.Millisecond)
				close(gate)
			}
		case <-timeout:
			t.Fatalf("only %d notifications drained", i-1)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("listener did not shut down")
	}
}

func TestPumpCoalescesAndResyncs(t *testing.T) {
	in := make(chan *pq.Notification)
	out := make(chan string)
	go pump(t.Context(), in, out)
	defer close(in)
	for i := range 1025 {
		in <- &pq.Notification{Extra: strconv.Itoa(i)}
	}
	if id := <-out; id != "" {
		t.Fatalf("expected rescan, got %s", id)
	}
	for range 2 {
		in <- &pq.Notification{Extra: "a"}
	}
	in <- &pq.Notification{Extra: "b"}
	if <-out != "a" || <-out != "b" {
		t.Fatal("IDs not coalesced in order")
	}
	in <- nil
	if <-out != "" {
		t.Fatal("no rescan after reconnect")
	}
}

type workProbe struct {
	synced chan struct{}
	ids    chan string
}

func (p workProbe) Rescan() {
	select {
	case p.synced <- struct{}{}:
	default:
	}
}
func (p workProbe) Enqueue(id string) { p.ids <- id }
func TestMultiplexShardSubscriptions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, db := testSessions(t, testdb.URL(t))
	requests := make(chan session.WorkSubscription, 4)
	done := make(chan error, 1)
	online := make(chan struct{}, 1)
	go func() {
		done <- db.ListenWork(ctx, requests, func(ready bool) {
			if ready {
				select {
				case online <- struct{}{}:
				default:
				}
			}
		})
	}()
	select {
	case <-online:
	case <-ctx.Done():
		t.Fatal("idle controller never signalled readiness")
	}
	first, second := "first", "second"
	for session.Shard(second) == session.Shard(first) {
		second += "x"
	}
	subscribe := func(id string) workProbe {
		t.Helper()
		probe := workProbe{make(chan struct{}, 1), make(chan string, 4)}
		requests <- session.WorkSubscription{Shard: session.Shard(id), Target: probe}
		select {
		case <-probe.synced:
		case err := <-done:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return probe
	}
	emit := func(id string) {
		t.Helper()
		if _, err := db.db.ExecContext(ctx, "SELECT pg_notify($1,$2)", work(session.Shard(id))+db.channelSuffix, id); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(p workProbe, id string) {
		t.Helper()
		select {
		case got := <-p.ids:
			if got != id {
				t.Fatal(got)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	a, b := subscribe(first), subscribe(second)
	emit(first)
	emit(second)
	expect(a, first)
	expect(b, second)
	requests <- session.WorkSubscription{Shard: session.Shard(first)}
	replacement := subscribe(first)
	emit(first)
	emit(second)
	expect(replacement, first)
	expect(b, second)
	if len(a.ids) != 0 {
		t.Fatal("delivered to stale assignment")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("work listener leaked")
	}
}
