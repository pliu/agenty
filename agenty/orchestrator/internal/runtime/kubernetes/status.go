package kubernetes

import (
	"net"
	"strconv"
	"strings"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	core "k8s.io/api/core/v1"
)

func describe(pod *core.Pod) *runtime.Worker {
	state, reason := podState(pod)
	worker := &runtime.Worker{ID: string(pod.UID), State: state, Reason: reason, Deleting: pod.DeletionTimestamp != nil}
	// Permanent setup failures need operator action. A previously running
	// worker can also be evicted without an exit code.
	worker.Exited = pod.Status.Phase == core.PodSucceeded || pod.Status.Phase == core.PodFailed && !setupFailed(pod)
	switch {
	case setupFailed(pod):
		worker.Failure = session.Credentials
	case worker.Exited:
		worker.Failure = session.Exited
	case reason == "ImagePullBackOff" || reason == "ErrImagePull":
		worker.Failure = session.ImagePull
	case reason == "Unschedulable":
		worker.Failure = session.Scheduling
	}
	if state == runtime.Ready {
		worker.Address = net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(workerPort))
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == core.PodReady {
			worker.UnreadySince = condition.LastTransitionTime.Time
		}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if exit := status.State.Terminated; status.Name == "worker" && exit != nil {
			worker.Outcome = session.RunInterrupted
			outcome, fields, hasWatermark := strings.Cut(exit.Message, "\n")
			watermark, admitted, _ := strings.Cut(fields, "\n")
			if id, err := strconv.ParseInt(watermark, 10, 64); hasWatermark && err == nil && id >= 0 {
				worker.ExitRecorded = true
				worker.FinalTurnID = id
				if turn, err := strconv.ParseInt(admitted, 10, 64); err == nil && turn > 0 && turn == id {
					worker.AdmittedTurnID = turn
				}
			}
			if exit.ExitCode == 0 || outcome == string(session.RunStartupFailed) {
				switch session.RunStatus(outcome) {
				case session.RunCompleted, session.RunFailed, session.RunIdle, session.RunStartupFailed:
					worker.Outcome = session.RunStatus(outcome)
				}
			}
		}
	}
	return worker
}

func setupFailed(pod *core.Pod) bool {
	for _, status := range pod.Status.InitContainerStatuses {
		if exit := status.State.Terminated; exit != nil && exit.ExitCode != 0 {
			return true
		}
	}
	return false
}

func podState(pod *core.Pod) (runtime.WorkerPhase, string) {
	if pod.DeletionTimestamp != nil {
		return runtime.Failed, "Worker pod is being deleted"
	}
	if setupFailed(pod) {
		return runtime.Failed, "Worker credential setup failed"
	}
	for _, status := range pod.Status.InitContainerStatuses {
		if waiting := status.State.Waiting; waiting != nil && (waiting.Reason == "ImagePullBackOff" || waiting.Reason == "ErrImagePull") {
			return runtime.Starting, waiting.Reason
		}
	}
	if pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
		return runtime.Failed, "Worker pod exited"
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Terminated != nil {
			return runtime.Failed, "Worker process exited"
		}
		if waiting := status.State.Waiting; waiting != nil {
			return runtime.Starting, waiting.Reason
		}
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == core.PodScheduled && condition.Status == core.ConditionFalse && condition.Reason == "Unschedulable" {
			return runtime.Starting, condition.Reason
		}
		if condition.Type == core.PodReady && condition.Status == core.ConditionTrue && pod.Status.PodIP != "" {
			return runtime.Ready, ""
		}
	}
	return runtime.Starting, ""
}
