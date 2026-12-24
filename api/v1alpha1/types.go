// Package v1alpha1 defines the namespaced rotation API.
package v1alpha1

import (
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	Group       = "platform.ohanyere.cv"
	RotateNow   = Group + "/rotate-now"
	Idle        = "Idle"
	Rotating    = "Rotating"
	Verifying   = "Verifying"
	RollingBack = "RollingBack"
	Failed      = "Failed"
)

func Version() schema.GroupVersion { return schema.GroupVersion{Group: Group, Version: "v1alpha1"} }
func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(Version(), &SecretRotation{}, &SecretRotationList{})
	metav1.AddToGroupVersion(s, Version())
	return nil
}

type Reference struct {
	Name string `json:"name"`
}
type Target struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}
type Postgres struct {
	Mode string `json:"mode"`
}
type Owner struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}
type Spec struct {
	Owner          *Owner    `json:"owner,omitempty"`
	SecretRef      Reference `json:"secretRef"`
	Type           string    `json:"type"`
	Schedule       string    `json:"schedule,omitempty"`
	Interval       string    `json:"interval,omitempty"`
	GracePeriod    string    `json:"gracePeriod"`
	RolloutTargets []Target  `json:"rolloutTargets"`
	Postgres       *Postgres `json:"postgres,omitempty"`
}
type Status struct {
	Staged             bool              `json:"staged,omitempty"`
	Published          *metav1.Time      `json:"published,omitempty"`
	Phase              string            `json:"phase,omitempty"`
	ActiveSlot         string            `json:"activeSlot,omitempty"`
	RotationID         string            `json:"rotationID,omitempty"`
	LastManualRequest  string            `json:"lastManualRequest,omitempty"`
	LastRotationTime   *metav1.Time      `json:"lastRotationTime,omitempty"`
	LastError          string            `json:"lastError,omitempty"`
	Started            *metav1.Time      `json:"started,omitempty"`
	HealthySince       *metav1.Time      `json:"healthySince,omitempty"`
	GraceEndsAt        *metav1.MicroTime `json:"graceEndsAt,omitempty"`
	BlockedSince       *metav1.Time      `json:"blockedSince,omitempty"`
	HealthyGenerations []int64           `json:"healthyGenerations,omitempty"`
	Retiring           bool              `json:"retiring,omitempty"`
	Cleaning           bool              `json:"cleaning,omitempty"`
	Generation         int64             `json:"observedGeneration,omitempty"`
}
type SecretRotation struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              Spec   `json:"spec"`
	Status            Status `json:"status,omitempty"`
}
type SecretRotationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SecretRotation `json:"items"`
}

func (r *SecretRotation) DeepCopyObject() runtime.Object {
	out := *r
	r.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Spec.RolloutTargets = slices.Clone(r.Spec.RolloutTargets)
	if p := r.Spec.Postgres; p != nil {
		v := *p
		out.Spec.Postgres = &v
	}
	if owner := r.Spec.Owner; owner != nil {
		v := *owner
		out.Spec.Owner = &v
	}
	out.Status.Published = r.Status.Published.DeepCopy()
	out.Status.Started = r.Status.Started.DeepCopy()
	out.Status.HealthySince = r.Status.HealthySince.DeepCopy()
	out.Status.GraceEndsAt = r.Status.GraceEndsAt.DeepCopy()
	out.Status.BlockedSince = r.Status.BlockedSince.DeepCopy()
	out.Status.HealthyGenerations = slices.Clone(r.Status.HealthyGenerations)
	out.Status.LastRotationTime = r.Status.LastRotationTime.DeepCopy()
	return &out
}
func (l *SecretRotationList) DeepCopyObject() runtime.Object {
	out := *l
	l.ListMeta.DeepCopyInto(&out.ListMeta)
	out.Items = make([]SecretRotation, len(l.Items))
	for i := range l.Items {
		out.Items[i] = *l.Items[i].DeepCopyObject().(*SecretRotation)
	}
	return &out
}
