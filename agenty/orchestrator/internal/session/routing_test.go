package session

import (
	"errors"
	"testing"
	"time"
)

func TestRouteRequiresLiveIdentityOrValidHistoryLease(t *testing.T) {
	now := time.Unix(100, 0)
	route := Route{Access: Access{Mode: ModeOneShot}, State: StateReady, Worker: Endpoint{Address: "worker", WorkerID: "pod"}}
	if _, err := route.Endpoint(Prompt, now); !errors.Is(err, ErrUseRuns) {
		t.Fatal(err)
	}
	if got, err := route.Endpoint(History, now); err != nil || got != route.Worker {
		t.Fatal(got, err)
	}
	route.Finished = true
	if _, err := route.Endpoint(Live, now); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	route.State = StateStopped
	route.Reader = Reader{ID: "read", Address: "history", WorkerID: "reader", Until: now.Add(time.Minute).Format(time.RFC3339Nano)}
	if _, err := route.Endpoint(Live, now); err == nil {
		t.Fatal("reader served live request")
	}
	if got, err := route.Endpoint(History, now); err != nil || got.WorkerID != "reader" {
		t.Fatal(got, err)
	}
	if _, err := route.Endpoint(History, now.Add(time.Minute)); !errors.Is(err, ErrReaderPending) {
		t.Fatal(err)
	}
}
