package worker

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func TestDeliveryConflictRequiresRevalidation(t *testing.T) {
	for _, tc := range []struct {
		identity string
		want     error
	}{{"true", session.ErrEndpointChanged}, {"", session.ErrRejected}} {
		c := New()
		c.Transport.RegisterProtocol("http", transportFunc(func(req *http.Request) (*http.Response, error) {
			hdr := http.Header{}
			hdr.Set("Agenty-Identity-Mismatch", tc.identity)
			return &http.Response{StatusCode: 409, Header: hdr, Body: http.NoBody}, nil
		}))
		if _, err := c.Send(t.Context(), session.Endpoint{Address: "pod:8080", WorkerID: "uid"}, "run", "task"); !errors.Is(err, tc.want) {
			t.Fatal(err)
		}
	}
}

func TestAdmissionConflictCodes(t *testing.T) {
	for _, tc := range []struct {
		code string
		want error
	}{
		{"identity_mismatch", session.ErrEndpointChanged},
		{"run_changed", session.ErrEndpointChanged},
		{"turn_ended", session.ErrRejected},
		{"turn_conflict", session.ErrRejected},
		{"worker_unavailable", nil},
	} {
		body := io.NopCloser(strings.NewReader(`{"code":"` + tc.code + `"}`))
		err := admissionConflict(&http.Response{Body: body})
		if tc.want == nil {
			if err == nil || errors.Is(err, session.ErrRejected) || errors.Is(err, session.ErrEndpointChanged) {
				t.Fatal(tc.code, err)
			}
		} else if !errors.Is(err, tc.want) {
			t.Fatal(tc.code, err)
		}
	}
}
