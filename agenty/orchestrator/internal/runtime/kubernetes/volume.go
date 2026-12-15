package kubernetes

import (
	"context"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func claimName(id string) string {
	return "agenty-state-" + id
}

func (a *Runtime) workerClaim(sess runtime.VolumeRef) *core.PersistentVolumeClaim {
	return &core.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: claimName(sess.ID), Namespace: a.config.Namespace,
			Labels:      sessionLabels(sess.ID),
			Annotations: map[string]string{resourceKey: sess.ResourceKey},
		},
		Spec: core.PersistentVolumeClaimSpec{
			AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOnce},
			Resources: core.VolumeResourceRequirements{
				Requests: core.ResourceList{core.ResourceStorage: a.config.WorkerStorage},
			},
		},
	}
}

func ownsClaim(sess runtime.VolumeRef, claim *core.PersistentVolumeClaim) bool {
	if claim.Labels[managedLabel] != sess.ID {
		return false
	}
	if sess.VolumeID != "" {
		return sess.VolumeID == string(claim.UID)
	}
	return sess.ResourceKey != "" && claim.Annotations[resourceKey] == sess.ResourceKey
}

func (a *Runtime) EnsureVolume(ctx context.Context, sess runtime.VolumeRef) (string, error) {
	claim, err := a.claims.Get(ctx, claimName(sess.ID), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if sess.VolumeID != "" {
			return "", &runtime.Rejected{Failure: session.Volume, Reason: "Session volume was removed"}
		}
		claim, err = a.claims.Create(ctx, a.workerClaim(sess), metav1.CreateOptions{})
	}
	if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
		return "", &runtime.Rejected{Failure: session.Volume, Reason: "Kubernetes rejected the session volume"}
	}
	if err != nil {
		return "", err
	}
	if !ownsClaim(sess, claim) || claim.DeletionTimestamp != nil {
		return "", &runtime.Rejected{Failure: session.Volume, Reason: "Session volume is unavailable"}
	}
	return string(claim.UID), nil
}

func (a *Runtime) DeleteState(ctx context.Context, sess runtime.VolumeRef) (bool, error) {
	claim, err := a.claims.Get(ctx, claimName(sess.ID), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !ownsClaim(sess, claim) {
		if sess.VolumeID != "" && sess.VolumeID == string(claim.UID) {
			return false, &runtime.Rejected{Failure: session.Volume, Reason: "Delete blocked: restore the " + managedLabel + " label on PVC " + claim.Name + " to " + sess.ID + " after verifying ownership."}
		}
		return true, nil
	}
	if claim.DeletionTimestamp != nil {
		return false, nil
	}
	err = a.claims.Delete(ctx, claim.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &claim.UID},
	})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return false, err
}
