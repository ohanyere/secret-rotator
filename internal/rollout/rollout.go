// Package rollout stamps pod templates and checks observed rollout status.
package rollout

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const Annotation = api.Group + "/secret-hash"

// Hash uses JSON's sorted keys and base64 byte values to avoid ambiguous joins.
func Hash(data map[string][]byte) string {
	b, _ := json.Marshal(data)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

type Snapshot struct {
	Target   api.Target
	UID      types.UID
	Template core.PodTemplateSpec
}

type workload struct {
	client.Object
	template      *core.PodTemplateSpec
	ready, failed bool
}

func read(ctx context.Context, c client.Reader, ns string, t api.Target) (workload, error) {
	key := client.ObjectKey{Namespace: ns, Name: t.Name}
	switch t.Kind {
	case "Deployment":
		d := new(apps.Deployment)
		if err := c.Get(ctx, key, d); err != nil {
			return workload{}, err
		}
		s := d.Status
		observed := s.ObservedGeneration >= d.Generation
		failed := false
		for _, cond := range s.Conditions {
			timedOut := cond.Type == apps.DeploymentProgressing && cond.Status == core.ConditionFalse && cond.Reason == "ProgressDeadlineExceeded"
			replicaFailure := cond.Type == apps.DeploymentReplicaFailure && cond.Status == core.ConditionTrue
			if timedOut || replicaFailure {
				failed = observed
			}
		}
		n := d.Spec.Replicas
		ready := observed && !d.Spec.Paused && n != nil && *n > 0 &&
			s.Replicas == *n && s.UpdatedReplicas == *n && s.ReadyReplicas == *n && s.AvailableReplicas == *n &&
			s.UnavailableReplicas == 0 && (s.TerminatingReplicas == nil || *s.TerminatingReplicas == 0)
		return workload{d, &d.Spec.Template, ready, failed}, nil
	case "StatefulSet":
		d := new(apps.StatefulSet)
		if err := c.Get(ctx, key, d); err != nil {
			return workload{}, err
		}
		s, n := d.Status, d.Spec.Replicas
		ready := s.ObservedGeneration >= d.Generation && n != nil && *n > 0 &&
			s.Replicas == *n && s.ReadyReplicas == *n && s.AvailableReplicas == *n && s.UpdatedReplicas == *n &&
			s.CurrentRevision != "" && s.CurrentRevision == s.UpdateRevision
		return workload{d, &d.Spec.Template, ready, false}, nil
	default:
		return workload{}, errors.New("unsupported rollout target")
	}
}

func Capture(ctx context.Context, c client.Reader, ns string, t api.Target) (Snapshot, bool, error) {
	w, err := read(ctx, c, ns, t)
	if err != nil {
		return Snapshot{}, false, err
	}
	ready := w.ready && !w.failed && w.GetDeletionTimestamp() == nil
	return Snapshot{t, w.GetUID(), *w.template}, ready, nil
}

// Confirm checks the same generation again without patching. A login check
// can take long enough for a workload to change after the initial observation.
func Confirm(ctx context.Context, c client.Reader, ns string, targets []Snapshot, hash string, generations []int64) bool {
	if len(targets) == 0 || len(targets) != len(generations) {
		return false
	}
	for i, saved := range targets {
		w, err := read(ctx, c, ns, saved.Target)
		if err != nil || w.GetUID() != saved.UID || w.GetDeletionTimestamp() != nil ||
			!w.ready || w.failed || w.GetGeneration() != generations[i] ||
			w.template.Annotations[Annotation] != hash {
			return false
		}
	}
	return true
}

type Progress struct {
	Ready, Failed bool
	// Ordered like the immutable target list in the recovery Secret.
	Generations []int64
}

// Sync retries only outstanding patches. A fresh observation is mandatory after a patch.
func Sync(ctx context.Context, c client.Client, ns string, targets []Snapshot, hash string, rollback bool) (Progress, error) {
	progress := Progress{Ready: len(targets) > 0}
	var err error
	for _, saved := range targets {
		w, e := read(ctx, c, ns, saved.Target)
		if e == nil && (w.GetUID() != saved.UID || w.GetDeletionTimestamp() != nil) {
			e = errors.New("workload replaced or terminating")
		}
		if e == nil {
			progress.Generations = append(progress.Generations, w.GetGeneration())
			progress.Failed = progress.Failed || w.failed
			var patched bool
			patched, e = stamp(ctx, c, w, saved, hash, rollback)
			progress.Ready = progress.Ready && !patched && w.ready && !w.failed
		}
		if e != nil {
			progress.Ready = false
			err = errors.Join(err, e)
		}
	}
	return progress, err
}

func stamp(ctx context.Context, c client.Client, w workload, saved Snapshot, hash string, rollback bool) (bool, error) {
	desired := w.template.DeepCopy()
	if rollback {
		desired = saved.Template.DeepCopy()
	}
	if desired.Annotations == nil {
		desired.Annotations = make(map[string]string)
	}
	desired.Annotations[Annotation] = hash
	if equality.Semantic.DeepEqual(w.template, desired) {
		return false, nil
	}
	base := w.DeepCopyObject().(client.Object)
	*w.template = *desired
	patch := client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})
	return true, c.Patch(ctx, w.Object, patch)
}

// BaselineReady rejects a stale snapshot before the first Secret update.
func BaselineReady(ctx context.Context, c client.Reader, ns string, saved Snapshot) bool {
	live, ready, err := Capture(ctx, c, ns, saved.Target)
	return err == nil && ready && live.UID == saved.UID && equality.Semantic.DeepEqual(live.Template, saved.Template)
}
