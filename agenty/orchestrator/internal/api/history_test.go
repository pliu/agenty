package api

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/history"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/postgres"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

func historyDatabase(t *testing.T) *postgres.Transcripts {
	t.Helper()
	store, err := postgres.OpenHistory(testdb.URL(t), 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return store
}

func historyWriter(t *testing.T, app *App, id string) func(history.Write, int) history.Receipt {
	t.Helper()
	return func(v history.Write, want int) history.Receipt {
		t.Helper()
		b, _ := json.Marshal(v)
		req := httptest.NewRequest("POST", "/", bytes.NewReader(b))
		req.SetPathValue("id", id)
		w := httptest.NewRecorder()
		app.WriteHistory(w, req)
		if w.Code != want {
			t.Fatalf("got %d, want %d: %s", w.Code, want, w.Body)
		}
		var receipt history.Receipt
		if want == 200 && json.Unmarshal(w.Body.Bytes(), &receipt) != nil {
			t.Fatal(w.Body)
		}
		return receipt
	}
}

func TestHistoryAcrossRuns(t *testing.T) {
	ctx := t.Context()
	db := database(t, testdb.URL(t))
	svc := testdb.Both(db, db)
	store := historyDatabase(t)
	ops := map[string]int{}
	store.OnOperation = func(name string, _ time.Duration, err error) {
		if err == nil {
			ops[name]++
		}
	}
	t.Cleanup(func() {
		for _, name := range []string{"history_apply", "history_list", "history_delete"} {
			if ops[name] == 0 {
				t.Errorf("missing operation %s", name)
			}
		}
	})
	app := &App{Sessions: svc.Service, History: store}
	s, err := svc.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	ready := func(s session.Session) {
		t.Helper()
		if err := svc.Observe(ctx, s.ReconcileState, session.StateReady, "", "pod", "worker:8080", ""); err != nil {
			t.Fatal(err)
		}
	}
	stop := func() {
		t.Helper()
		current, err := svc.Stop(ctx, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err = svc.Transition(ctx, current.ReconcileState, session.StateStopped, "", "", ""); err != nil {
			t.Fatal(err)
		}
	}

	write := historyWriter(t, app, s.ID)
	ready(s)
	v := history.Write{RunID: s.Run.ID, WorkerID: "stale", Key: "first", Prompt: "hello", Attempt: "1"}
	write(v, 409)
	v.WorkerID = "pod"
	first := write(v, 200)
	if !first.Dispatch || first.TurnID == 0 || write(v, 200) != first {
		t.Fatal("lost admission receipt")
	}
	if current, err := svc.Get(ctx, s.ID); err != nil || current.Title != "hello" {
		t.Fatal(current.Title, err)
	}
	if _, err := svc.SetTitle(ctx, s.ID, "manual", false); err != nil {
		t.Fatal(err)
	}
	write(v, 200)
	v.Attempt = "2"
	if retry := write(v, 200); retry.Dispatch || retry.TurnID != first.TurnID {
		t.Fatal(retry)
	}
	v.Prompt = "changed"
	write(v, 422)
	v.Key = "second"
	write(v, 422) // Another prompt is still running.
	stop()
	write(v, 409)
	next, err := svc.Start(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	ready(next)
	write(v, 409)
	v.RunID = next.Run.ID
	second := write(v, 200)
	if current, err := svc.Get(ctx, s.ID); err != nil || current.Title != "manual" {
		t.Fatal(current.Title, err)
	}
	if !second.Interrupted || !second.Dispatch {
		t.Fatal(second)
	}
	done := history.Write{RunID: v.RunID, WorkerID: "pod", TurnID: second.TurnID, Status: "completed", Reply: "answer"}
	write(done, 200)
	write(done, 200)
	done.Reply = "overwrite"
	write(done, 422)
	stop()

	// No worker client exists, so this can only read the history database.
	w := httptest.NewRecorder()
	app.endpoints().ServeHTTP(w, httptest.NewRequest("GET", "/api/sessions/"+s.ID+"/messages", nil))
	var snapshot struct{ Messages []message }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &snapshot) != nil || len(snapshot.Messages) != 4 {
		t.Fatal(w.Code, w.Body)
	}
	m := snapshot.Messages
	if m[0].Text != "hello" || m[1].Status != "interrupted" || m[2].Text != "changed" || m[3].Text != "answer" {
		t.Fatal(m)
	}
	if err := store.DeleteHistory(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	if rows, err := store.List(ctx, s.ID); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
}

func TestSnapshotExcludesEventsAfterCheckpoint(t *testing.T) {
	turns := []history.Turn{
		{ID: 1, RunID: "old", Status: "completed", Reply: "previous"},
		{ID: 2, RunID: "run", Status: "completed", Reply: "in replay"},
		{ID: 3, RunID: "run", Status: "running"},
	}
	got := transcript(turns, "run", worker.Checkpoint{Cursor: "epoch:3", Last: 2, Active: 2})
	if len(got) != 4 || got[1].Text != "previous" || got[3].Text != "" || got[3].Status != "running" {
		t.Fatal(got)
	}
	stopped := transcript(turns, "run", worker.Checkpoint{})
	if stopped[3].Text != "in replay" || stopped[5].Status != "interrupted" {
		t.Fatal(stopped)
	}
}

func TestHistoryRejectsNUL(t *testing.T) {
	for _, v := range []history.Write{
		{Attempt: "a", Key: "k", Prompt: "bad\x00text"},
		{TurnID: 1, Status: "completed", Reply: "bad\x00text"},
	} {
		v.RunID, v.WorkerID = "run", "pod"
		if validWrite(v) {
			t.Fatal("accepted NUL")
		}
	}
}

func TestAutomaticTitleUsesUnicodeCharacters(t *testing.T) {
	if got := session.PromptTitle(" \t a \n" + strings.Repeat("🐈", 90)); got != "a "+strings.Repeat("🐈", 78) {
		t.Fatal(got)
	}
}
