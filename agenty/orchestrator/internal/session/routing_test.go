package session

import (
	"errors"
	"testing"
)

func TestRouteRequiresLiveIdentity(t *testing.T) {
	route := Route{Access: Access{Mode: ModeOneShot}, State: StateReady, Worker: Endpoint{Address: "worker", WorkerID: "pod"}}
	if _, err := route.Endpoint(Prompt); !errors.Is(err, ErrUseRuns) {
		t.Fatal(err)
	}
	if got, err := route.Endpoint(Live); err != nil || got != route.Worker {
		t.Fatal(got, err)
	}
	route.Finished = true
	if _, err := route.Endpoint(Live); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	route.State = StateStopped
	if _, err := route.Endpoint(Live); err == nil {
		t.Fatal("stopped route served live request")
	}
}
