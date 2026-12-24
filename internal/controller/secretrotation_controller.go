// Package controller reconciles durable, single-target rotations.
package controller

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	"github.com/ohanyere/secret-rotator/internal/provider"
	"github.com/ohanyere/secret-rotator/internal/rollout"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/robfig/cron/v3"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	finalizer = api.Group + "/recover"
	poll      = 5 * time.Second
	deadline  = 15 * time.Minute
)

type Reconciler struct {
	client.Client // uncached for Secret and workload resource versions
	Vault         string
	Events        events.EventRecorder
	Now           func() time.Time
	Metrics       *Metrics
}

type Metrics struct {
	count    *prometheus.CounterVec
	duration prometheus.Histogram
	success  atomic.Int64
	blocked  *prometheus.GaugeVec
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		count:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "secretrot_rotations_total", Help: "Finished rotations."}, []string{"result"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "secretrot_rotation_duration_seconds", Help: "Time including recovery and grace.", Buckets: prometheus.ExponentialBuckets(1, 2, 16)}),
		blocked:  prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "secretrot_rollouts_blocked", Help: "Waiting for rollout or rollback."}, []string{"namespace", "rotation"}),
	}
	for _, result := range []string{"success", "failed"} {
		m.count.WithLabelValues(result).Add(0)
	}
	last := prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "secretrot_last_success_timestamp", Help: "Latest observed successful rotation in Unix seconds."}, func() float64 {
		return float64(m.success.Load())
	})
	reg.MustRegister(m.count, m.duration, last, m.blocked)
	return m
}

// Rebuild gauges after a leadership change without replaying counters.
func (m *Metrics) observe(r *api.SecretRotation) {
	if m == nil {
		return
	}
	st := &r.Status
	if st.LastRotationTime != nil {
		ts := st.LastRotationTime.Unix()
		for prev := m.success.Load(); ts > prev; prev = m.success.Load() {
			if m.success.CompareAndSwap(prev, ts) {
				break
			}
		}
	}
	blocked := 0.0
	if !st.Cleaning && (st.Phase == api.RollingBack || st.Phase == api.Verifying && st.HealthySince == nil) {
		blocked = 1
	}
	m.blocked.WithLabelValues(r.Namespace, r.Name).Set(blocked)
}

// record lives only in the operator namespace. Create is the per-Secret lock.
type record struct {
	Owner, Request types.UID
	TargetUID      types.UID
	ID             string
	Old, Next      provider.NewCredential
	Targets        []rollout.Snapshot
	Grace          time.Duration
}

// UnmarshalJSON accepts the original Secret UID key in recovery records.
func (b *record) UnmarshalJSON(data []byte) error {
	type wire record
	var decoded struct {
		wire
		LegacyUID types.UID `json:"Secret"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*b = record(decoded.wire)
	if b.TargetUID == "" {
		b.TargetUID = decoded.LegacyUID
	}
	return nil
}

func due(r *api.SecretRotation, now time.Time) (time.Duration, error) {
	base := r.CreationTimestamp.UTC()
	if t := r.Status.LastRotationTime; t != nil {
		base = t.UTC()
	}
	s := r.Spec
	if s.Interval != "" && s.Schedule == "" {
		d, e := time.ParseDuration(s.Interval)
		if e == nil && d > 0 {
			return base.Add(d).Sub(now), nil
		}
	} else if s.Interval == "" && len(strings.Fields(s.Schedule)) == 5 {
		plan, e := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow).Parse(s.Schedule)
		if e == nil {
			if next := plan.Next(base); !next.IsZero() {
				return next.Sub(now), nil
			}
		}
	}
	return 0, errors.New("invalid schedule or interval")
}

func (c *Reconciler) save(ctx context.Context, r *api.SecretRotation, phase, msg string) (ctrl.Result, error) {
	changed := r.Status.Phase != phase
	r.Status.Phase, r.Status.LastError = phase, msg
	if err := c.Status().Update(ctx, r); err != nil {
		return ctrl.Result{}, errors.New("status write failed")
	}
	c.Metrics.observe(r)
	if changed {
		slog.InfoContext(ctx, "rotation phase", "component", "controller", "request_id", r.Status.RotationID, "phase", phase)
		typ := core.EventTypeNormal
		if phase == api.RollingBack || phase == api.Failed {
			typ = core.EventTypeWarning
		}
		if c.Events != nil {
			// Never copy free-form status or provider diagnostics into Events.
			c.Events.Eventf(r, nil, typ, phase, "Rotate", "Rotation entered %s", phase)
		}
	}
	return ctrl.Result{RequeueAfter: time.Millisecond}, nil
}

func validOwner(r *api.SecretRotation) bool {
	owner := api.Owner{Type: r.Labels[api.Group+"/owner-type"], ID: r.Labels[api.Group+"/owner-id"]}
	if r.Spec.Owner != nil {
		if owner != (api.Owner{}) && owner != *r.Spec.Owner {
			return false
		}
		owner = *r.Spec.Owner
	}
	return (owner.Type == "human" || owner.Type == "agent") && strings.TrimSpace(owner.ID) != ""
}

func (c *Reconciler) Reconcile(ctx context.Context, q ctrl.Request) (ctrl.Result, error) {
	r := new(api.SecretRotation)
	if err := c.Get(ctx, q.NamespacedName, r); err != nil {
		if apierrors.IsNotFound(err) {
			if c.Metrics != nil {
				c.Metrics.blocked.DeleteLabelValues(q.Namespace, q.Name)
			}
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, errors.New("rotation read failed")
	}
	now := c.Now().UTC()
	st := &r.Status
	// Never start a new ID from a partial in-flight checkpoint.
	recovering := st.Phase == api.RollingBack
	active := st.Phase == api.Rotating || st.Phase == api.Verifying || recovering
	if active != (st.Started != nil) || (active && st.RotationID == "") ||
		(!recovering && (st.Phase == api.Verifying) != (st.Published != nil)) ||
		(recovering && st.Published == nil && !st.Cleaning) ||
		((recovering || st.Phase == api.Verifying) && !st.Staged) || (st.Staged && !active) ||
		(st.Cleaning && !st.Retiring && st.Phase != api.RollingBack) ||
		(st.Retiring && st.Phase != api.Verifying) {
		return ctrl.Result{}, errors.New("inconsistent rotation checkpoint")
	}
	c.Metrics.observe(r)
	lock := client.ObjectKey{Namespace: c.Vault, Name: fmt.Sprintf("rotate-%x", sha256.Sum256([]byte(r.Namespace+"/"+r.Spec.SecretRef.Name)))}
	if st.Cleaning {
		return c.cleanup(ctx, r, lock)
	}
	if st.Started == nil {
		if !r.DeletionTimestamp.IsZero() {
			if c.Metrics != nil {
				c.Metrics.blocked.DeleteLabelValues(r.Namespace, r.Name)
			}
			if controllerutil.RemoveFinalizer(r, finalizer) && c.Update(ctx, r) != nil {
				return ctrl.Result{}, errors.New("cannot release rotation finalizer")
			}
			return ctrl.Result{}, nil
		}
		const missingOwner = "missing, invalid or conflicting owner identity"
		const badRequest = "manual rotation requires a DNS label as request ID"
		requestID := r.Annotations[api.RotateNow]
		manual := requestID != "" && requestID != st.LastManualRequest
		if st.Phase == api.Failed && st.Generation == r.Generation && st.LastError != missingOwner && st.LastError != badRequest && !manual {
			return ctrl.Result{}, nil
		}
		if !validOwner(r) {
			if st.Phase == api.Failed && st.LastError == missingOwner {
				return ctrl.Result{}, nil
			}
			return c.reject(ctx, r, missingOwner)
		}
		if manual && len(validation.IsDNS1123Label(requestID)) != 0 {
			if st.Phase == api.Failed && st.LastError == badRequest {
				return ctrl.Result{}, nil
			}
			return c.reject(ctx, r, badRequest)
		}
		// Check older objects admitted before the provider rules were installed.
		p := r.Spec.Postgres
		validRandom := r.Spec.Type == "random" && p == nil
		validPostgres := r.Spec.Type == "postgres" && p != nil && p.Mode == "dual-user"
		if !validRandom && !validPostgres {
			const invalid = "invalid provider configuration"
			if st.Phase == api.Failed && st.LastError == invalid {
				return ctrl.Result{}, nil
			}
			return c.reject(ctx, r, invalid)
		}
		wait, err := due(r, now)
		if err != nil {
			if st.Phase == api.Failed && st.LastError == err.Error() {
				return ctrl.Result{}, nil
			}
			return c.reject(ctx, r, err.Error())
		}
		if st.Phase == "" || st.Phase == api.Failed {
			return c.save(ctx, r, api.Idle, "")
		}
		if !manual && wait > 0 {
			return ctrl.Result{RequeueAfter: wait}, nil
		}
		if controllerutil.AddFinalizer(r, finalizer) {
			if c.Update(ctx, r) != nil {
				return ctrl.Result{}, errors.New("cannot persist rotation finalizer")
			}
			return ctrl.Result{RequeueAfter: time.Millisecond}, nil
		}
		start := metav1.NewTime(now)
		// Acknowledge the request in the same status write as the rotation ID.
		// A later annotation change is considered after cleanup.
		if manual {
			st.LastManualRequest = requestID
		}
		st.Started, st.RotationID, st.Generation = &start, rand.Text(), r.Generation
		return c.save(ctx, r, api.Rotating, "")
	}
	backup := new(core.Secret)
	err := c.Get(ctx, lock, backup)
	missing := apierrors.IsNotFound(err)
	if err != nil && !missing {
		return ctrl.Result{}, errors.New("cannot read recovery Secret")
	}
	var b record
	if !missing {
		if json.Unmarshal(backup.Data["record"], &b) != nil {
			return ctrl.Result{}, errors.New("invalid recovery record")
		}
		if b.Owner != r.UID || b.ID != st.RotationID {
			if st.Staged {
				return ctrl.Result{}, errors.New("recovery record replaced")
			}
			if !r.DeletionTimestamp.IsZero() {
				return c.abort(ctx, r)
			}
			return ctrl.Result{RequeueAfter: poll}, nil
		}
		if backup.Immutable == nil || !*backup.Immutable || !backup.DeletionTimestamp.IsZero() ||
			len(b.Old["password"]) == 0 || len(b.Next["password"]) == 0 ||
			bytes.Equal(b.Old["password"], b.Next["password"]) || len(b.Targets) == 0 || b.Grace < 0 {
			return ctrl.Result{}, errors.New("incomplete recovery record")
		}
	} else if st.Phase != api.Rotating || st.Staged {
		return ctrl.Result{}, errors.New("missing recovery record")
	}
	if !st.Staged && !r.DeletionTimestamp.IsZero() {
		return c.cancelUnstaged(ctx, r, backup)
	}

	secret := new(core.Secret)
	if c.Get(ctx, client.ObjectKey{Namespace: r.Namespace, Name: r.Spec.SecretRef.Name}, secret) != nil {
		return ctrl.Result{}, errors.New("target Secret unavailable")
	}
	if secret.ResourceVersion == "" || !secret.DeletionTimestamp.IsZero() || (secret.Immutable != nil && *secret.Immutable) {
		return ctrl.Result{}, errors.New("target Secret is not writable")
	}
	var db *provider.Postgres
	if r.Spec.Type == "postgres" {
		var pinned types.UID
		if st.Staged {
			pinned = b.Request
		}
		db, err = provider.ResolveRotation(ctx, c.Client, secret, pinned)
		if !st.Staged && errors.Is(err, provider.RequestDeleting{}) {
			return c.cancelUnstaged(ctx, r, backup)
		}
		if err != nil {
			return ctrl.Result{}, errors.New("cannot verify DatabaseRequest or trusted binding")
		}
	} else if r.Spec.Type != "random" || secret.Labels[api.Group+"/rotatable"] == "postgres" {
		return ctrl.Result{}, errors.New("incompatible provider")
	}
	if missing {
		return c.stage(ctx, r, secret, lock, db)
	}
	if !st.Staged {
		// A competing rotation may have finished between reading the target
		// and acquiring the lock. No external operation has run yet.
		if b.TargetUID != secret.UID || !maps.EqualFunc(secret.Data, b.Old, bytes.Equal) || (db != nil && b.Request != db.UID) {
			if c.Delete(ctx, backup, client.Preconditions{UID: &backup.UID}) != nil {
				return ctrl.Result{}, errors.New("cannot discard stale snapshot")
			}
			return ctrl.Result{RequeueAfter: poll}, nil
		}
		st.Staged = true
		st.ActiveSlot = slot(&b, b.Old)
		return c.save(ctx, r, api.Rotating, "")
	}
	publication := c.publication(r, secret, &b)
	var op provider.Rotator = provider.Random{Publication: publication}
	if db != nil {
		if b.Request != db.UID {
			return ctrl.Result{}, errors.New("DatabaseRequest replaced")
		}
		if provider.Slot(b.Old) == "" || provider.Slot(b.Next) == "" || provider.Slot(b.Old) == provider.Slot(b.Next) {
			return ctrl.Result{}, errors.New("invalid recovery slots")
		}
		db.Publication = publication
		op = db
	}
	if b.TargetUID != secret.UID {
		return ctrl.Result{}, errors.New("target replaced")
	}
	// The provisioner must keep both roles and the published Secret while
	// cleanup runs. After the retirement checkpoint the old slot may be gone.
	if (!r.DeletionTimestamp.IsZero() || db != nil && db.Deleting) && !st.Retiring && !recovering {
		return c.stopRotation(ctx, r, secret, &b, op, now)
	}
	return c.advance(ctx, r, secret, &b, op, now)
}

func (c *Reconciler) cancelUnstaged(ctx context.Context, r *api.SecretRotation, backup *core.Secret) (ctrl.Result, error) {
	if backup.Name != "" {
		if c.Delete(ctx, backup, client.Preconditions{UID: &backup.UID}) != nil {
			return ctrl.Result{}, errors.New("cannot discard unused snapshot")
		}
		return ctrl.Result{RequeueAfter: poll}, nil
	}
	if !r.DeletionTimestamp.IsZero() {
		return c.abort(ctx, r)
	}
	return c.reject(ctx, r, "DatabaseRequest deleting")
}

func (c *Reconciler) stopRotation(ctx context.Context, r *api.SecretRotation, s *core.Secret, b *record, op provider.Rotator, now time.Time) (ctrl.Result, error) {
	st := &r.Status
	old := maps.EqualFunc(s.Data, b.Old, bytes.Equal)
	if !old && !maps.EqualFunc(s.Data, b.Next, bytes.Equal) {
		return ctrl.Result{}, errors.New("credential data changed externally")
	}
	if st.Published == nil && old {
		// Prepare may have committed before a crash. No workload switched.
		if op.Verify(ctx, b.Old) != nil || !c.stillCurrent(ctx, r, s) || op.Revoke(ctx, b.Next) != nil {
			return ctrl.Result{}, errors.New("cannot retire unpublished candidate")
		}
		st.Cleaning = true
	} else if st.Published == nil {
		stamp := metav1.NewTime(now)
		st.Published, st.ActiveSlot = &stamp, slot(b, b.Next)
	}
	st.HealthySince, st.GraceEndsAt, st.HealthyGenerations, st.BlockedSince = nil, nil, nil, nil
	return c.save(ctx, r, api.RollingBack, "rotation stopped for deletion")
}

func (c *Reconciler) abort(ctx context.Context, r *api.SecretRotation) (ctrl.Result, error) {
	r.Status.Started = nil
	return c.save(ctx, r, api.Idle, "")
}
func (c *Reconciler) reject(ctx context.Context, r *api.SecretRotation, msg string) (ctrl.Result, error) {
	r.Status.Generation = r.Generation
	r.Status.Started = nil
	return c.save(ctx, r, api.Failed, msg)
}

func (c *Reconciler) stage(ctx context.Context, r *api.SecretRotation, s *core.Secret, key client.ObjectKey, db *provider.Postgres) (ctrl.Result, error) {
	grace, e := time.ParseDuration(r.Spec.GracePeriod)
	if e != nil || grace < 0 || len(r.Spec.RolloutTargets) == 0 {
		return c.reject(ctx, r, "invalid grace or rollout targets")
	}
	b := record{Owner: r.UID, TargetUID: s.UID, ID: r.Status.RotationID, Old: s.Data, Grace: grace}
	if db != nil {
		b.Request = db.UID
		b.Next, e = db.Candidate(b.Old)
	} else {
		b.Next, e = provider.Candidate(b.Old)
	}
	if e != nil {
		return ctrl.Result{}, errors.New("invalid credentials or candidate unavailable")
	}
	for _, target := range r.Spec.RolloutTargets {
		snapshot, ready, err := rollout.Capture(ctx, c.Client, r.Namespace, target)
		if err != nil || !ready {
			return ctrl.Result{}, errors.New("waiting for healthy baseline")
		}
		b.Targets = append(b.Targets, snapshot)
	}
	data, e := json.Marshal(b)
	if e != nil {
		return ctrl.Result{}, errors.New("cannot encode recovery material")
	}
	immutable := true
	backup := &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}, Immutable: &immutable, Data: map[string][]byte{"record": data}}
	if e = c.Create(ctx, backup); e != nil {
		return ctrl.Result{}, errors.New("cannot acquire recovery lock")
	}
	return ctrl.Result{RequeueAfter: time.Millisecond}, nil
}

func slot(b *record, cred provider.NewCredential) string {
	if b.Request == "" {
		return ""
	}
	return provider.Slot(cred)
}

func (c *Reconciler) publication(r *api.SecretRotation, s *core.Secret, b *record) provider.Publication {
	return provider.Publication{
		Old: b.Old, Next: b.Next,
		Read: func(ctx context.Context) (provider.NewCredential, error) {
			live := new(core.Secret)
			if c.Get(ctx, client.ObjectKeyFromObject(s), live) != nil || live.UID != b.TargetUID || live.DeletionTimestamp != nil {
				return nil, errors.New("target Secret unavailable or replaced")
			}
			return live.Data, nil
		},
		Update: func(ctx context.Context, data provider.NewCredential) error {
			// Preparation may have retried for hours. Only switch if the
			// saved templates still describe a healthy rollback destination.
			for _, saved := range b.Targets {
				if !rollout.BaselineReady(ctx, c.Client, r.Namespace, saved) {
					return errors.New("workload baseline changed before publication")
				}
			}
			if b.Request != "" {
				if uid, err := provider.RequestUID(ctx, c.Client, s); err != nil || uid != b.Request {
					return errors.New("DatabaseRequest changed before publication")
				}
			}
			if !c.stillCurrent(ctx, r, s) {
				return errors.New("rotation changed before publication")
			}
			return c.writeCredential(ctx, s, data)
		},
	}
}

// Both publication and rollback use the resourceVersion from the original
// read. A conflicting writer forces a new reconcile with a fresh snapshot.
func (c *Reconciler) writeCredential(ctx context.Context, current *core.Secret, data provider.NewCredential) error {
	if current.ResourceVersion == "" || current.UID == "" || !current.DeletionTimestamp.IsZero() {
		return errors.New("target Secret identity unavailable")
	}
	update := current.DeepCopy()
	update.StringData = nil
	update.Data = maps.Clone(data)
	if c.Update(ctx, update) != nil {
		return errors.New("target Secret update failed")
	}
	if update.UID != current.UID || !maps.EqualFunc(update.Data, data, bytes.Equal) {
		return errors.New("target Secret update returned unexpected credentials")
	}
	return nil
}

// A lease handover or another reconcile may have advanced the rotation
// while we were verifying logins or waiting on the API server. Re-read both
// versions before a provider operation that a Secret write cannot undo.
func (c *Reconciler) stillCurrent(ctx context.Context, r *api.SecretRotation, s *core.Secret) bool {
	live := new(api.SecretRotation)
	target := new(core.Secret)
	return c.Get(ctx, client.ObjectKeyFromObject(r), live) == nil &&
		live.UID == r.UID && live.ResourceVersion == r.ResourceVersion &&
		live.Status.RotationID == r.Status.RotationID &&
		c.Get(ctx, client.ObjectKeyFromObject(s), target) == nil &&
		target.UID == s.UID && target.ResourceVersion == s.ResourceVersion
}

func (c *Reconciler) advance(ctx context.Context, r *api.SecretRotation, s *core.Secret, b *record, op provider.Rotator, now time.Time) (ctrl.Result, error) {
	st := &r.Status
	clearHealth := func() {
		st.HealthySince, st.GraceEndsAt, st.HealthyGenerations, st.BlockedSince = nil, nil, nil, nil
	}
	old, next := maps.EqualFunc(s.Data, b.Old, bytes.Equal), maps.EqualFunc(s.Data, b.Next, bytes.Equal)
	if !old && !next {
		return ctrl.Result{}, errors.New("credential data changed externally")
	}
	retry := ctrl.Result{RequeueAfter: poll}
	if st.Phase == api.Rotating {
		if old {
			if !c.stillCurrent(ctx, r, s) {
				return ctrl.Result{}, errors.New("rotation changed before preparation")
			}
			if b.Request != "" {
				if uid, err := provider.RequestUID(ctx, c.Client, s); err != nil || uid != b.Request {
					return ctrl.Result{}, errors.New("DatabaseRequest unavailable before preparation")
				}
			}
			if err := provider.PrepareVerified(ctx, op, b.Old, b.Next); err != nil {
				return ctrl.Result{}, err
			}
		}
		st.ActiveSlot = slot(b, b.Next)
		stamp := metav1.NewTime(c.Now().UTC())
		st.Published = &stamp
		return c.save(ctx, r, api.Verifying, "")
	}
	rollback := st.Phase == api.RollingBack
	if !rollback && !next {
		// A concurrent writer restored the exact previous data. Before the
		// retirement decision we can still recover using the original login.
		if st.Phase == api.Verifying && old && !st.Retiring {
			clearHealth()
			return c.save(ctx, r, api.RollingBack, "previous credential restored externally")
		}
		return ctrl.Result{}, errors.New("published credential changed")
	}
	desired, retire := b.Next, b.Old
	if rollback {
		desired, retire = b.Old, b.Next
	}
	// Publication and patching can be separated by a restart. Never send
	// more pods to a login that the server has since rejected.
	loginErr := op.Verify(ctx, desired)
	if !rollback && !st.Retiring && errors.Is(loginErr, provider.LoginRejected{}) {
		clearHealth()
		return c.save(ctx, r, api.RollingBack, "published login rejected")
	}
	if rollback {
		if loginErr != nil {
			return ctrl.Result{}, errors.New("original login unavailable")
		}
		if !old {
			if err := c.writeCredential(ctx, s, desired); err != nil {
				return ctrl.Result{}, err
			}
		}
		if !old || st.ActiveSlot != slot(b, desired) {
			st.ActiveSlot = slot(b, desired)
			return c.save(ctx, r, api.RollingBack, st.LastError)
		}
	}
	var progress rollout.Progress
	var err error
	hash := rollout.Hash(desired)
	if loginErr == nil {
		progress, err = rollout.Sync(ctx, c.Client, r.Namespace, b.Targets, hash, rollback)
	}
	if !progress.Ready {
		// The initial rollout is timed from publication. Once a workload
		// was healthy, only a new continuous interruption counts as blocked.
		start := st.Published
		if st.BlockedSince != nil {
			start = st.BlockedSince
		}
		expired := st.HealthySince == nil && start != nil && now.Sub(start.Time) >= deadline
		if !rollback && !st.Retiring && (progress.Failed || expired) {
			clearHealth()
			message := "rollout failed or timed out"
			if loginErr != nil {
				message = "new login verification timed out"
			}
			return c.save(ctx, r, api.RollingBack, message)
		}
		if st.HealthySince != nil {
			clearHealth()
			blocked := metav1.NewTime(c.Now().UTC())
			st.BlockedSince = &blocked
			message := "rollout no longer ready"
			if loginErr != nil {
				message = "live login verification failed"
			}
			return c.save(ctx, r, st.Phase, message)
		}
		if err != nil {
			return ctrl.Result{}, errors.New("rollout read or patch failed")
		}
		if loginErr != nil {
			return ctrl.Result{}, errors.New("live login verification failed")
		}
		return retry, nil
	}
	if !rollback {
		observed := c.Now().UTC()
		if st.GraceEndsAt == nil || st.HealthySince == nil || !slices.Equal(st.HealthyGenerations, progress.Generations) {
			// Round the deadline up to the precision persisted by Kubernetes.
			// The recovery record fixes grace for this ID, even across spec edits.
			end := observed.Add(b.Grace).Add(time.Microsecond - 1).Truncate(time.Microsecond)
			until := metav1.NewMicroTime(end)
			stamp := metav1.NewTime(observed)
			st.HealthySince, st.GraceEndsAt = &stamp, &until
			st.HealthyGenerations, st.BlockedSince = progress.Generations, nil
			return c.save(ctx, r, api.Verifying, "")
		}
		if left := st.GraceEndsAt.Sub(observed); b.Grace > 0 && left > 0 {
			return ctrl.Result{RequeueAfter: min(poll, left)}, nil
		}
		if !st.Retiring {
			// Persist the point of no return before changing the retiring login.
			st.Retiring = true
			return c.save(ctx, r, api.Verifying, "")
		}
	}
	// Workload reads may take time. Reconfirm the surviving credential
	// before revocation on both the success and recovery paths.
	reason := ""
	if op.Verify(ctx, desired) != nil {
		reason = "surviving login unavailable"
	} else if !rollout.Confirm(ctx, c.Client, r.Namespace, b.Targets, hash, progress.Generations) {
		reason = "workload changed before retirement"
	}
	if reason != "" {
		if rollback {
			return retry, nil
		}
		clearHealth()
		blocked := metav1.NewTime(c.Now().UTC())
		st.BlockedSince = &blocked
		return c.save(ctx, r, api.Verifying, reason)
	}
	if !c.stillCurrent(ctx, r, s) {
		return ctrl.Result{}, errors.New("rotation changed before revoke")
	}
	if op.Revoke(ctx, retire) != nil {
		return ctrl.Result{}, errors.New("retired login cleanup failed")
	}
	st.Cleaning = true
	st.ActiveSlot = slot(b, desired)
	return c.save(ctx, r, st.Phase, st.LastError)
}

func (c *Reconciler) cleanup(ctx context.Context, r *api.SecretRotation, key client.ObjectKey) (ctrl.Result, error) {
	saved := new(core.Secret)
	err := c.Get(ctx, key, saved)
	if err == nil {
		var b record
		if json.Unmarshal(saved.Data["record"], &b) != nil {
			return ctrl.Result{}, errors.New("invalid recovery record")
		}
		if b.Owner == r.UID && b.ID == r.Status.RotationID {
			if c.Delete(ctx, saved, client.Preconditions{UID: &saved.UID}) != nil {
				return ctrl.Result{}, errors.New("cannot remove recovery material")
			}
			return ctrl.Result{RequeueAfter: time.Millisecond}, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, errors.New("cannot confirm recovery cleanup")
	}
	now := metav1.NewTime(c.Now().UTC())
	st := &r.Status
	duration := now.Sub(st.Started.Time)
	phase, result := api.Idle, "success"
	if st.Phase == api.RollingBack {
		phase, result = api.Failed, "failed"
	} else {
		st.LastRotationTime = &now
	}
	st.Staged, st.Published, st.HealthyGenerations = false, nil, nil
	st.GraceEndsAt, st.BlockedSince = nil, nil
	st.Started, st.HealthySince, st.Retiring, st.Cleaning = nil, nil, false, false
	res, err := c.save(ctx, r, phase, st.LastError)
	if err == nil && c.Metrics != nil {
		c.Metrics.count.WithLabelValues(result).Inc()
		c.Metrics.duration.Observe(duration.Seconds())
	}
	return res, err
}
