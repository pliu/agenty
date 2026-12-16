package postgres

import (
	"testing"
	"time"
)

func TestHistoryCleanupStartsOffline(t *testing.T) {
	db, err := OpenHistoryForCleanup("postgres://127.0.0.1:1/test?connect_timeout=1&sslmode=disable", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var failed bool
	db.OnOperation = func(name string, _ time.Duration, err error) { failed = name == "history_delete" && err != nil }
	if err := db.DeleteHistory(t.Context(), "s"); err == nil || !failed {
		t.Fatal("offline cleanup must fail and report the error")
	}
}
