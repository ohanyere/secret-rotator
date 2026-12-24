package controller

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	"github.com/ohanyere/secret-rotator/internal/provider"
	"github.com/ohanyere/secret-rotator/internal/rollout"
	"github.com/prometheus/client_golang/prometheus"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestDue(t *testing.T) {
	base := time.Date(2026, 12, 20, 2, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		interval, schedule string
		want               time.Duration
		invalid            bool
	}{
		{"1h", "", time.Hour, false}, {"", "0 3 * * 0", time.Hour, false}, {"", "* * *", 0, true}, {"0s", "", 0, true}, {"1h", "* * * * *", 0, true},
	} {
		r := &api.SecretRotation{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(base)}, Spec: api.Spec{Interval: tc.interval, Schedule: tc.schedule}}
		d, err := due(r, base)
		if (err != nil) != tc.invalid || d != tc.want {
			t.Error("schedule mismatch", tc)
		}
	}
}

type fixture struct {
	*testing.T
	client.Client
	now    time.Time
	req    ctrl.Request
	events *events.FakeRecorder
}

func newFixture(t *testing.T) *fixture {
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{api.AddToScheme, core.AddToScheme, apps.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	meta := metav1.ObjectMeta{Name: "demo", Namespace: "apps", UID: "original", Generation: 1, CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Hour))}
	r := &api.SecretRotation{ObjectMeta: meta, Spec: api.Spec{Type: "random", SecretRef: api.Reference{Name: "demo"}, Interval: "1h", GracePeriod: "1m", RolloutTargets: []api.Target{{Kind: "Deployment", Name: "demo"}}}}
	r.Labels = map[string]string{api.Group + "/owner-type": "human", api.Group + "/owner-id": "test"}
	sec := &core.Secret{ObjectMeta: meta, Data: map[string][]byte{"password": []byte(rand.Text())}}
	n := int32(1)
	d := &apps.Deployment{ObjectMeta: meta, Spec: apps.DeploymentSpec{Replicas: &n, Template: core.PodTemplateSpec{Spec: core.PodSpec{Containers: []core.Container{{Name: "app", Image: "good"}}}}}, Status: apps.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, ReadyReplicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1}}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(r).WithObjects(sec, r, d).Build()
	return &fixture{t, c, now, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(r)}, events.NewFakeRecorder(100)}
}
func (f *fixture) read(o client.Object) {
	f.Helper()
	if err := f.Get(f.Context(), f.req.NamespacedName, o); err != nil {
		f.Fatal("read failed")
	}
}
func (f *fixture) status() api.Status      { r := new(api.SecretRotation); f.read(r); return r.Status }
func (f *fixture) data() map[string][]byte { s := new(core.Secret); f.read(s); return s.Data }
func (f *fixture) manager() *Reconciler {
	return &Reconciler{Client: f.Client, Vault: "restricted", Now: func() time.Time { return f.now }, Events: f.events, Metrics: NewMetrics(prometheus.NewRegistry())}
}
func (f *fixture) step() {
	f.Helper()
	// Drop all process-local state on every invocation.
	if _, err := f.manager().Reconcile(f.Context(), f.req); err != nil {
		f.Fatal(err)
	}
}
func (f *fixture) until(match func(api.Status) bool) {
	f.Helper()
	for range 20 {
		if match(f.status()) {
			return
		}
		f.step()
	}
	f.Fatal("stuck in", f.status().Phase)
}
func (f *fixture) staged() { f.until(func(s api.Status) bool { return s.Staged }) }

type conflict struct{ client.Client }

func (c conflict) Update(ctx context.Context, o client.Object, opts ...client.UpdateOption) error {
	if _, ok := o.(*core.Secret); ok {
		other := new(core.Secret)
		if err := c.Get(ctx, client.ObjectKeyFromObject(o), other); err != nil {
			return err
		}
		other.Annotations = map[string]string{"provisioner": "reconciled"}
		if err := c.Client.Update(ctx, other); err != nil {
			return err
		}
	}
	return c.Client.Update(ctx, o, opts...)
}

type brokenPatch struct{ client.Client }

func (brokenPatch) Patch(context.Context, client.Object, client.Patch, ...client.PatchOption) error {
	return errors.New("unavailable")
}

type publications struct {
	client.Client
	writes int
}

func (p *publications) Update(ctx context.Context, obj client.Object, options ...client.UpdateOption) error {
	err := p.Client.Update(ctx, obj, options...)
	if _, secret := obj.(*core.Secret); secret && err == nil {
		p.writes++
	}
	return err
}

func TestRestartReplayConflictAndRedaction(t *testing.T) {
	f := newFixture(t)
	var logs bytes.Buffer
	original := slog.Default()
	defer slog.SetDefault(original)
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	old := f.data()
	f.staged()
	st := f.status()
	m := f.manager()
	m.Client = conflict{f.Client}
	if _, err := m.Reconcile(t.Context(), f.req); err == nil || !bytes.Equal(f.data()["password"], old["password"]) {
		t.Fatal("stale write accepted")
	}
	watcher := &publications{Client: f.Client}
	f.Client = watcher
	f.step()
	next := f.data()
	if bytes.Equal(old["password"], next["password"]) {
		t.Fatal("no publication")
	}
	// Reproduce a crash between the publication and its status acknowledgement.
	r := new(api.SecretRotation)
	f.read(r)
	r.Status = st
	if err := f.Status().Update(t.Context(), r); err != nil {
		t.Fatal("restore checkpoint")
	}
	f.step()
	m.Client = brokenPatch{f.Client}
	if _, err := m.Reconcile(t.Context(), f.req); err == nil || f.status().Phase != api.Verifying {
		t.Fatal("failed patch was not retried")
	}
	f.until(func(s api.Status) bool { return s.HealthySince != nil })
	f.step()
	if f.status().Retiring {
		t.Fatal("grace skipped")
	}
	f.now = f.now.Add(time.Minute)
	f.until(func(s api.Status) bool { return s.Phase == api.Idle })
	f.step()
	sec := new(core.Secret)
	f.read(sec)
	if watcher.writes != 1 || sec.Annotations["provisioner"] != "reconciled" || f.status().RotationID != st.RotationID || !bytes.Equal(next["password"], sec.Data["password"]) {
		t.Fatal("replayed or clobbered publication")
	}
	backups := new(core.SecretList)
	if f.List(t.Context(), backups, client.InNamespace("restricted")) != nil || len(backups.Items) != 0 {
		t.Fatal("recovery material retained")
	}
	for len(f.events.Events) > 0 {
		logs.WriteString(<-f.events.Events)
	}
	data, _ := json.Marshal(f.status())
	logs.Write(data)
	for _, cred := range []map[string][]byte{old, next} {
		if bytes.Contains(logs.Bytes(), cred["password"]) || strings.Contains(logs.String(), rollout.Hash(cred)) {
			t.Fatal("sensitive log output")
		}
	}
	if !strings.Contains(logs.String(), "Verifying") {
		t.Fatal("no phase log")
	}
}

func TestRecovery(t *testing.T) {
	for _, mode := range []string{"image", "timeout", "replica"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			old := f.data()
			f.staged()
			f.step()
			f.step()
			d := new(apps.Deployment)
			f.read(d)
			d.Spec.Template.Spec.Containers[0].Image = "bad"
			if f.Update(t.Context(), d) != nil {
				t.Fatal("inject image")
			}
			f.read(d)
			d.Status.AvailableReplicas = 0
			if mode == "image" {
				d.Status.Conditions = []apps.DeploymentCondition{{Type: apps.DeploymentProgressing, Status: core.ConditionFalse, Reason: "ProgressDeadlineExceeded"}}
			} else if mode == "replica" {
				d.Status.Conditions = []apps.DeploymentCondition{{Type: apps.DeploymentReplicaFailure, Status: core.ConditionTrue, Reason: "FailedCreate"}}
			} else {
				f.now = f.now.Add(deadline)
			}
			if f.Status().Update(t.Context(), d) != nil {
				t.Fatal("inject failure")
			}
			f.step()
			f.step()
			f.step()
			f.step()
			f.read(d)
			if f.status().Phase != api.RollingBack || f.status().Cleaning || !bytes.Equal(old["password"], f.data()["password"]) || d.Spec.Template.Spec.Containers[0].Image != "good" || d.Spec.Template.Annotations[rollout.Annotation] != rollout.Hash(old) {
				t.Fatal("unsafe rollback")
			}
			d.Status.Conditions = nil
			d.Status.AvailableReplicas = 1
			if f.Status().Update(t.Context(), d) != nil {
				t.Fatal("mark ready")
			}
			f.until(func(s api.Status) bool { return s.Phase == api.Failed })
			f.step()
			if f.status().Phase != api.Failed || f.status().LastRotationTime != nil {
				t.Fatal("failed rotation restarted")
			}
			var warning bool
			for len(f.events.Events) > 0 {
				warning = strings.Contains(<-f.events.Events, "Warning Failed ") || warning
			}
			if !warning || f.status().LastError == "" {
				t.Fatal("missing failure event or diagnosis")
			}
		})
	}
}

func TestConcurrentSecretRestoration(t *testing.T) {
	for _, mode := range []string{"previous", "unknown", "retiring"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			old := f.data()
			f.staged()
			id := f.status().RotationID
			f.until(func(s api.Status) bool { return s.HealthySince != nil })
			if mode == "retiring" {
				f.now = f.now.Add(time.Minute)
				f.step()
				if !f.status().Retiring {
					t.Fatal("missing retirement checkpoint")
				}
			}
			sec := new(core.Secret)
			f.read(sec)
			sec.Data = old
			if mode == "unknown" {
				sec.Data["password"] = []byte(rand.Text())
			}
			if f.Update(t.Context(), sec) != nil {
				t.Fatal("competing write failed")
			}
			if mode != "previous" {
				_, err := f.manager().Reconcile(t.Context(), f.req)
				if err == nil || f.status().Phase != api.Verifying || f.status().Cleaning {
					t.Fatal("unsafe recovery from conflicting data")
				}
			} else {
				f.until(func(s api.Status) bool { return s.Phase == api.Failed })
				d := new(apps.Deployment)
				f.read(d)
				if d.Spec.Template.Annotations[rollout.Annotation] != rollout.Hash(old) {
					t.Fatal("workload still references lost candidate")
				}
			}
			if f.status().RotationID != id || !bytes.Equal(f.data()["password"], sec.Data["password"]) {
				t.Fatal("concurrent Secret data overwritten or rotation repeated")
			}
		})
	}
}

func TestTargetLock(t *testing.T) {
	f := newFixture(t)
	f.staged()
	other := new(api.SecretRotation)
	f.read(other)
	other.Name, other.UID, other.ResourceVersion = "another", "other", ""
	other.Status = api.Status{}
	if f.Create(t.Context(), other) != nil {
		t.Fatal("create contender")
	}
	f.req.NamespacedName.Name = other.Name
	for range 6 {
		f.step()
	}
	if f.status().Staged || f.status().Phase != api.Rotating {
		t.Fatal("concurrent rotation admitted")
	}
}

type offline struct{ provider.Random }

func (offline) Prepare(context.Context) (provider.NewCredential, error) {
	return nil, errors.New("offline")
}
func TestPrepareUnavailable(t *testing.T) {
	f := newFixture(t)
	f.staged()
	s := new(core.Secret)
	f.read(s)
	r := new(api.SecretRotation)
	f.read(r)
	b := f.checkpoint()
	m := f.manager()
	op := offline{provider.Random{Publication: m.publication(r, s, &b)}}
	_, err := m.advance(t.Context(), r, s, &b, op, f.now)
	if err == nil || !bytes.Equal(s.Data["password"], f.data()["password"]) || f.status().Phase != api.Rotating {
		t.Fatal("Prepare failure published")
	}
}

func TestOwnerLabels(t *testing.T) {
	f := newFixture(t)
	r := new(api.SecretRotation)
	f.read(r)
	delete(r.Labels, api.Group+"/owner-id")
	if f.Update(t.Context(), r) != nil {
		t.Fatal("remove owner")
	}
	f.step()
	if s := f.status(); s.Phase != api.Failed || s.RotationID != "" {
		t.Fatal("missing owner admitted")
	}
	f.read(r)
	r.Labels[api.Group+"/owner-id"] = "agent-1"
	r.Labels[api.Group+"/owner-type"] = "agent"
	if f.Update(t.Context(), r) != nil {
		t.Fatal("correct owner")
	}
	f.staged()
}

// Track whether the controller ever retires the last usable credential.
type loginPair struct {
	provider.Random
	old                 provider.NewCredential
	original, candidate bool
	prepares, revokes   int
}

func (p *loginPair) Prepare(ctx context.Context) (provider.NewCredential, error) {
	p.prepares++
	p.candidate = true
	return p.Random.Prepare(ctx)
}
func (p *loginPair) Verify(ctx context.Context, c provider.NewCredential) error {
	if p.original && bytes.Equal(c["password"], p.old["password"]) ||
		p.candidate && bytes.Equal(c["password"], p.Next["password"]) {
		return ctx.Err()
	}
	return errors.New("login unavailable")
}
func (p *loginPair) Revoke(ctx context.Context, c provider.NewCredential) error {
	p.revokes++
	if bytes.Equal(c["password"], p.old["password"]) {
		p.original = false
	} else {
		p.candidate = false
	}
	return ctx.Err()
}

func TestLoginContinuity(t *testing.T) {
	for _, mode := range []string{"success", "login-timeout"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			f.staged()
			b := f.checkpoint()
			pair := &loginPair{Random: provider.Random{Publication: provider.Publication{Old: b.Old, Next: b.Next}}, old: b.Old, original: true}
			step := func() {
				t.Helper()
				r, s := new(api.SecretRotation), new(core.Secret)
				f.read(r)
				f.read(s)
				m := f.manager()
				pair.Publication = m.publication(r, s, &b)
				if _, err := m.advance(t.Context(), r, s, &b, pair, f.now); err != nil {
					t.Fatal(err)
				}
				if !pair.original && !pair.candidate {
					t.Fatal("both logins unavailable")
				}
				if f.status().RotationID != b.ID {
					t.Fatal("ID changed")
				}
			}
			step() // publish
			step() // patch
			step() // healthy
			if f.status().HealthySince == nil || !pair.original || !pair.candidate {
				t.Fatal("missing overlap")
			}
			if mode == "success" {
				f.now = f.now.Add(b.Grace - time.Second)
				step()
				if pair.revokes != 0 || f.status().Retiring {
					t.Fatal("short grace")
				}
				f.now = f.now.Add(time.Second)
				step() // durable decision
				step() // revoke
				if pair.original || !pair.candidate {
					t.Fatal("retired wrong slot")
				}
			} else {
				pair.candidate = false
				step()
				if f.status().GraceEndsAt != nil || f.status().BlockedSince == nil {
					t.Fatal("login loss did not reset grace")
				}
				f.now = f.now.Add(deadline)
				step()
				if f.status().Phase != api.RollingBack {
					t.Fatal("failed login left active")
				}
				step() // restore Secret
				step() // restore template
				if pair.revokes != 0 || !bytes.Equal(f.data()["password"], b.Old["password"]) {
					t.Fatal("unsafe recovery order")
				}
				step() // observe restored workload, retire failed slot
				if !pair.original || pair.candidate {
					t.Fatal("lost original login")
				}
			}
			if pair.prepares != 1 || pair.revokes != 1 || !f.status().Cleaning {
				t.Fatal("unexpected operation count")
			}
			f.step()
			f.step()
			if pair.Verify(t.Context(), f.data()) != nil {
				t.Fatal("published login unavailable")
			}
		})
	}
}

func TestManualRotation(t *testing.T) {
	f := newFixture(t)
	f.now = f.now.Add(-2 * time.Hour)
	f.step()
	request := func(id string) {
		t.Helper()
		r := new(api.SecretRotation)
		f.read(r)
		r.Annotations = map[string]string{api.RotateNow: id}
		if err := f.Update(t.Context(), r); err != nil {
			t.Fatal("cannot submit request")
		}
	}
	f.step()
	if f.status().Started != nil {
		t.Fatal("ran before scheduled interval")
	}
	request("manual-1")
	f.staged()
	first := f.status()
	if first.LastManualRequest != "manual-1" || first.RotationID == "" {
		t.Fatal("missing request checkpoint")
	}
	request("manual-2")
	f.until(func(s api.Status) bool { return s.HealthySince != nil })
	if f.status().RotationID != first.RotationID || f.status().LastManualRequest != "manual-1" {
		t.Fatal("request replaced active rotation")
	}
	f.now = f.now.Add(time.Minute)
	f.until(func(s api.Status) bool { return s.Phase == api.Idle })
	f.staged()
	second := f.status()
	if second.LastManualRequest != "manual-2" || second.RotationID == first.RotationID {
		t.Fatal("pending request lost")
	}
	f.until(func(s api.Status) bool { return s.HealthySince != nil })
	f.now = f.now.Add(time.Minute)
	f.until(func(s api.Status) bool { return s.Phase == api.Idle })
	request("manual-2")
	f.step()
	if f.status().Started != nil || f.status().RotationID != second.RotationID {
		t.Fatal("repeated manual request rotated twice")
	}
	f.now = f.now.Add(time.Hour)
	f.staged()
	if f.status().RotationID == second.RotationID {
		t.Fatal("schedule did not resume")
	}
}

func TestVersionedCredentialUpdates(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	initial := new(core.Secret)
	f.read(initial)
	credential := func(role string) provider.NewCredential {
		pass := rand.Text()
		return provider.NewCredential{"username": []byte(role), "password": []byte(pass), "url": []byte("postgres://" + role + ":" + pass + "@db.invalid/demo"), "extra": []byte("preserved")}
	}
	old, next := credential("demo_a"), credential("demo_b")
	initial.Data = old
	initial.Labels = map[string]string{"managed": "yes"}
	if f.Update(ctx, initial) != nil {
		t.Fatal("fixture update failed")
	}
	updates := &publications{Client: f.Client}
	m := f.manager()
	m.Client = updates
	for i, desired := range []provider.NewCredential{next, old} {
		current := new(core.Secret)
		f.read(current)
		unversioned := current.DeepCopy()
		unversioned.ResourceVersion = ""
		if m.writeCredential(ctx, unversioned, desired) == nil {
			t.Fatal("unversioned write succeeded")
		}
		other := current.DeepCopy()
		other.Annotations = map[string]string{"provisioner": rand.Text()}
		if f.Update(ctx, other) != nil {
			t.Fatal("could not advance resource version")
		}
		if m.writeCredential(ctx, current, desired) == nil || updates.writes != i {
			t.Fatal("stale update accepted")
		}
		fresh := new(core.Secret)
		f.read(fresh)
		if !maps.EqualFunc(fresh.Data, current.Data, bytes.Equal) {
			t.Fatal("conflict changed credential")
		}
		if m.writeCredential(ctx, fresh, desired) != nil {
			t.Fatal("versioned update rejected")
		}
		live := new(core.Secret)
		f.read(live)
		if updates.writes != i+1 || live.UID != current.UID || live.ResourceVersion == fresh.ResourceVersion ||
			live.Labels["managed"] != "yes" || live.Annotations["provisioner"] != other.Annotations["provisioner"] ||
			!maps.EqualFunc(live.Data, desired, bytes.Equal) {
			t.Fatal("partial credential update or lost metadata")
		}
	}
}

// Exercise both kinds under one rotation, with a manager restart between
// every observation. The first StatefulSet patch fails after Deployment success.
type partialPatch struct {
	client.Client
	deployments, sets int
}

func (p *partialPatch) Patch(ctx context.Context, o client.Object, patch client.Patch, opts ...client.PatchOption) error {
	switch o.(type) {
	case *apps.Deployment:
		p.deployments++
	case *apps.StatefulSet:
		p.sets++
		if p.sets == 1 {
			return errors.New("transient patch error")
		}
	}
	return p.Client.Patch(ctx, o, patch, opts...)
}

func TestMixedRollout(t *testing.T) {
	for _, scenario := range []string{"grace", "rollback"} {
		t.Run(scenario, func(t *testing.T) {
			f := newFixture(t)
			r := new(api.SecretRotation)
			f.read(r)
			r.Spec.RolloutTargets = append(r.Spec.RolloutTargets, api.Target{Kind: "StatefulSet", Name: r.Name})
			if err := f.Update(t.Context(), r); err != nil {
				t.Fatal("add target")
			}
			n := int32(2)
			set := &apps.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: r.Name, Namespace: r.Namespace, UID: "set", Generation: 1},
				Spec: apps.StatefulSetSpec{Replicas: &n, Template: core.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"keep": "value"}}}}}
			if f.Create(t.Context(), set) != nil {
				t.Fatal("create StatefulSet")
			}
			observe := func(current, update string) {
				t.Helper()
				f.read(set)
				set.Status = apps.StatefulSetStatus{ObservedGeneration: set.Generation, Replicas: n, ReadyReplicas: n, AvailableReplicas: n, UpdatedReplicas: n, CurrentRevision: current, UpdateRevision: update}
				if f.Status().Update(t.Context(), set) != nil {
					t.Fatal("update StatefulSet status")
				}
			}
			observe("a", "a")
			old := f.data()
			f.staged()
			id := f.status().RotationID
			f.step()
			next := f.data()
			patched := &partialPatch{Client: f.Client}
			f.Client = patched
			if _, err := f.manager().Reconcile(t.Context(), f.req); err == nil {
				t.Fatal("missed partial patch error")
			}
			f.step()
			if patched.deployments != 1 || patched.sets != 2 || f.status().HealthySince != nil {
				t.Fatal("retried a successful patch or accepted an unobserved patch")
			}
			checkStamps := func(data map[string][]byte) {
				t.Helper()
				d := new(apps.Deployment)
				f.read(d)
				f.read(set)
				hash := rollout.Hash(data)
				if set.Spec.Template.Annotations["keep"] != "value" || set.Spec.Template.Annotations[rollout.Annotation] != hash || d.Spec.Template.Annotations[rollout.Annotation] != hash {
					t.Fatal("incorrect template stamp")
				}
			}
			checkStamps(next)
			observe("a", "b")
			f.now = f.now.Add(2 * time.Minute)
			f.step()
			if f.status().HealthySince != nil || f.status().Retiring {
				t.Fatal("grace began before revision convergence")
			}
			observe("b", "b")
			f.step()
			if len(f.status().HealthyGenerations) != 2 {
				t.Fatal("missing healthy target generations")
			}
			if scenario == "grace" {
				// A replacement rollout completed between polls. Even though both
				// workloads are available now, the first grace window is obsolete.
				f.read(set)
				set.Generation++
				set.Spec.Template.Annotations["revision"] = "c"
				if f.Update(t.Context(), set) != nil {
					t.Fatal("change generation")
				}
				observe("c", "c")
				f.now = f.now.Add(time.Minute)
				f.step()
				st := f.status()
				if st.HealthySince == nil || !st.HealthySince.Time.Equal(f.now) || st.Retiring {
					t.Fatal("old grace reused for new generation")
				}
				f.now = f.now.Add(time.Minute)
				f.until(func(s api.Status) bool { return s.Phase == api.Idle })
				checkStamps(next)
			} else {
				d := new(apps.Deployment)
				f.read(d)
				d.Status.Conditions = []apps.DeploymentCondition{{Type: apps.DeploymentProgressing, Status: core.ConditionFalse, Reason: "ProgressDeadlineExceeded"}}
				if f.Status().Update(t.Context(), d) != nil {
					t.Fatal("fail deployment")
				}
				f.until(func(s api.Status) bool { return s.Phase == api.RollingBack })
				f.step() // restore Secret
				f.step() // restore both templates
				checkStamps(old)
				f.read(d)
				d.Status.Conditions = nil
				d.Status.ObservedGeneration = d.Generation
				if f.Status().Update(t.Context(), d) != nil {
					t.Fatal("recover deployment")
				}
				observe("b", "a")
				f.step()
				if f.status().Cleaning || f.status().Phase != api.RollingBack {
					t.Fatal("released recovery lock before all targets recovered")
				}
				observe("a", "a")
				f.until(func(s api.Status) bool { return s.Phase == api.Failed })
			}
			if f.status().RotationID != id || len(f.status().HealthyGenerations) != 0 {
				t.Fatal("unexpected terminal checkpoint")
			}
		})
	}
}

func TestGracePeriod(t *testing.T) {
	for _, grace := range []time.Duration{0, 250 * time.Millisecond, 10 * time.Minute} {
		t.Run(grace.String(), func(t *testing.T) {
			f := newFixture(t)
			f.now = f.now.Add(123456789 * time.Nanosecond)
			r := new(api.SecretRotation)
			f.read(r)
			r.Spec.GracePeriod = grace.String()
			if f.Update(t.Context(), r) != nil {
				t.Fatal("set grace")
			}
			f.until(func(st api.Status) bool { return st.GraceEndsAt != nil })
			st := f.status()
			end := st.GraceEndsAt.Time
			if delta := end.Sub(f.now.Add(grace)); delta < 0 || delta >= time.Microsecond || st.Retiring {
				t.Fatal("deadline rounded down or delayed")
			}

			// Mutating the spec cannot shorten the active grace or extend zero grace.
			f.read(r)
			r.Spec.GracePeriod = "0s"
			if grace == 0 {
				r.Spec.GracePeriod = "1h"
			}
			if f.Update(t.Context(), r) != nil {
				t.Fatal("edit grace")
			}
			if grace > 0 {
				result, err := f.manager().Reconcile(t.Context(), f.req)
				if err != nil || result.RequeueAfter != min(poll, end.Sub(f.now)) {
					t.Fatal("incorrect grace polling interval")
				}
				f.now = end.Add(-time.Nanosecond)
				result, err = f.manager().Reconcile(t.Context(), f.req)
				if err != nil || result.RequeueAfter != time.Nanosecond || f.status().Retiring {
					t.Fatal("retired early")
				}
				f.now = end
			}
			f.step()
			if !f.status().Retiring || f.status().Cleaning {
				t.Fatal("missing durable retirement decision")
			}
			f.until(func(st api.Status) bool { return st.Phase == api.Idle })
			done := f.status()
			if done.GraceEndsAt != nil || done.HealthySince != nil || done.BlockedSince != nil || done.RotationID != st.RotationID {
				t.Fatal("stale timing state")
			}
		})
	}
}

func TestGraceInterruptedAfterRolloutDeadline(t *testing.T) {
	f := newFixture(t)
	r := new(api.SecretRotation)
	f.read(r)
	r.Spec.GracePeriod = "1h"
	if f.Update(t.Context(), r) != nil {
		t.Fatal("set grace")
	}
	f.until(func(st api.Status) bool { return st.GraceEndsAt != nil })
	firstEnd := f.status().GraceEndsAt.Time
	f.now = f.now.Add(2 * deadline)
	ready := func(n int32) {
		t.Helper()
		d := new(apps.Deployment)
		f.read(d)
		d.Status.AvailableReplicas = n
		if f.Status().Update(t.Context(), d) != nil {
			t.Fatal("update availability")
		}
		f.step()
	}
	ready(0)
	if st := f.status(); st.Phase != api.Verifying || st.BlockedSince == nil || st.GraceEndsAt != nil || st.Retiring {
		t.Fatal("healthy wait counted toward rollout timeout")
	}
	f.now = f.now.Add(time.Minute)
	ready(1)
	if st := f.status(); st.GraceEndsAt == nil || !st.GraceEndsAt.Time.Equal(f.now.Add(time.Hour)) || st.BlockedSince != nil {
		t.Fatal("did not restart full grace")
	}
	f.now = firstEnd
	f.step()
	if f.status().Retiring {
		t.Fatal("first deadline still active")
	}
}

// A restart after publication can find the new role already disabled.
// Keep the original role live even if several recovery operations fail.
type rejectedCandidate struct {
	*loginPair
	unavailable bool
}

func (p *rejectedCandidate) Verify(ctx context.Context, c provider.NewCredential) error {
	if bytes.Equal(c["password"], p.Next["password"]) {
		return provider.LoginRejected{}
	}
	if p.unavailable {
		return errors.New("connection unavailable")
	}
	return p.loginPair.Verify(ctx, c)
}

func TestRollbackRetries(t *testing.T) {
	f := newFixture(t)
	f.staged()
	b := f.checkpoint()
	f.step() // Secret published, no rollout patch yet
	p := &rejectedCandidate{loginPair: &loginPair{Random: provider.Random{Publication: provider.Publication{Old: b.Old, Next: b.Next}}, old: b.Old, original: true}}
	advance := func(c client.Client, wantError bool) {
		t.Helper()
		r, s := new(api.SecretRotation), new(core.Secret)
		f.read(r)
		f.read(s)
		m := f.manager()
		m.Client = c
		_, err := m.advance(t.Context(), r, s, &b, p, f.now)
		if (err != nil) != wantError {
			t.Fatal("unexpected recovery retry result")
		}
		st := f.status()
		if st.Phase != api.RollingBack || st.RotationID != b.ID || !p.original || p.prepares != 0 {
			t.Fatal("recovery lost original login or rotation ID")
		}
		if !st.Cleaning && p.revokes != 0 {
			t.Fatal("revoked before recovery")
		}
	}
	advance(f.Client, false)
	d := new(apps.Deployment)
	f.read(d)
	if d.Spec.Template.Annotations[rollout.Annotation] != "" || f.status().LastError != "published login rejected" {
		t.Fatal("rejected login reached a pod template")
	}
	p.unavailable = true
	advance(f.Client, true)
	p.unavailable = false
	advance(conflict{f.Client}, true)
	if !maps.EqualFunc(f.data(), b.Next, bytes.Equal) {
		t.Fatal("unsafe overwrite during recovery")
	}
	writes := &publications{Client: f.Client}
	advance(writes, false)
	if !maps.EqualFunc(f.data(), b.Old, bytes.Equal) {
		t.Fatal("original Secret not restored")
	}
	advance(brokenPatch{writes}, true)
	advance(writes, false)
	f.read(d)
	if d.Spec.Template.Annotations[rollout.Annotation] != rollout.Hash(b.Old) {
		t.Fatal("recovery patch not retried")
	}
	advance(writes, false)
	if !f.status().Cleaning || p.revokes != 1 || writes.writes != 1 {
		t.Fatal("duplicate restore or incomplete recovery")
	}
	f.until(func(st api.Status) bool { return st.Phase == api.Failed })
	backups := new(core.SecretList)
	if f.List(t.Context(), backups, client.InNamespace("restricted")) != nil || len(backups.Items) != 0 {
		t.Fatal("snapshot retained after recovery")
	}
}

// Simulate a lost response after the API server has committed each mutation.
// Status updates still go through the status subresource.
type lostReplies struct {
	client.Client
	creates, updates, patches, deletes int
}

func lostReply(count *int, err error) error {
	if err != nil {
		return err
	}
	*count++
	return errors.New("response lost")
}

func (c *lostReplies) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return lostReply(&c.creates, c.Client.Create(ctx, obj, opts...))
}

func (c *lostReplies) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	err := c.Client.Update(ctx, obj, opts...)
	if _, ok := obj.(*core.Secret); ok {
		return lostReply(&c.updates, err)
	}
	return err
}

func (c *lostReplies) Patch(ctx context.Context, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
	return lostReply(&c.patches, c.Client.Patch(ctx, obj, p, opts...))
}

func (c *lostReplies) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return lostReply(&c.deletes, c.Client.Delete(ctx, obj, opts...))
}

func (f *fixture) checkpoint() record {
	f.Helper()
	var b record
	list := new(core.SecretList)
	if f.List(f.Context(), list, client.InNamespace("restricted")) != nil || len(list.Items) != 1 ||
		json.Unmarshal(list.Items[0].Data["record"], &b) != nil || b.ID == "" || b.ID != f.status().RotationID {
		f.Fatal("invalid checkpoint")
	}
	return b
}

func TestLostReplies(t *testing.T) {
	for _, mode := range []string{"success", "rollback"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			f.until(func(s api.Status) bool { return s.Phase == api.Rotating })
			c := &lostReplies{Client: f.Client}
			f.Client = c
			retry := func() {
				t.Helper()
				if _, err := f.manager().Reconcile(t.Context(), f.req); err == nil {
					t.Fatal("lost response did not cause retry")
				}
			}
			retry() // acquire the lock
			b := f.checkpoint()
			f.step() // adopt the existing snapshot
			retry()  // publish
			f.step() // recognize the published candidate
			if !maps.EqualFunc(f.data(), b.Next, bytes.Equal) || f.status().Phase != api.Verifying {
				t.Fatal("lost publication")
			}
			retry() // stamp the template
			want, phase, writes := b.Next, api.Idle, 1
			if mode == "rollback" {
				want, phase, writes = b.Old, api.Failed, 2
				d := new(apps.Deployment)
				f.read(d)
				d.Status.AvailableReplicas = 0
				if f.Status().Update(t.Context(), d) != nil {
					t.Fatal("block rollout")
				}
				f.now = f.now.Add(deadline)
				f.step()
				retry() // restore the original Secret
				retry() // restore the template
				f.read(d)
				d.Status.AvailableReplicas = 1
				if f.Status().Update(t.Context(), d) != nil {
					t.Fatal("unblock recovery")
				}
			} else {
				f.step()
				f.now = f.now.Add(b.Grace)
			}
			f.until(func(st api.Status) bool { return st.Cleaning })
			retry() // remove the recovery Secret
			f.step()
			f.step()
			d := new(apps.Deployment)
			f.read(d)
			st := f.status()
			if st.Phase != phase || st.RotationID != b.ID || (st.LastRotationTime != nil) != (mode == "success") ||
				!maps.EqualFunc(f.data(), want, bytes.Equal) || d.Spec.Template.Annotations[rollout.Annotation] != rollout.Hash(want) ||
				c.creates != 1 || c.deletes != 1 || c.updates != writes || c.patches != writes {
				t.Fatal("repeated operation or inconsistent recovery")
			}
		})
	}
}

func TestStaleReconcile(t *testing.T) {
	for _, stage := range []string{"prepare", "revoke"} {
		t.Run(stage, func(t *testing.T) {
			f := newFixture(t)
			f.staged()
			b := f.checkpoint()
			if stage == "revoke" {
				f.until(func(s api.Status) bool { return s.HealthySince != nil })
				f.now = f.now.Add(b.Grace)
				f.step()
				if !f.status().Retiring {
					t.Fatal("expected retirement checkpoint")
				}
			}
			r, s := new(api.SecretRotation), new(core.Secret)
			f.read(r)
			f.read(s)
			newer := new(api.SecretRotation)
			f.read(newer)
			newer.Annotations = map[string]string{api.RotateNow: "queued"}
			if f.Update(t.Context(), newer) != nil {
				t.Fatal("concurrent update failed")
			}
			pair := &loginPair{Random: provider.Random{Publication: provider.Publication{Old: b.Old, Next: b.Next}}, old: b.Old, original: true, candidate: stage == "revoke"}
			_, err := f.manager().advance(t.Context(), r, s, &b, pair, f.now)
			if err == nil || pair.prepares != 0 || pair.revokes != 0 || !maps.EqualFunc(s.Data, f.data(), bytes.Equal) {
				t.Fatal("stale reconcile changed credentials")
			}
		})
	}
}

func TestIncompleteCheckpoint(t *testing.T) {
	for _, missing := range []string{"record", "started", "rotationID", "staged"} {
		t.Run(missing, func(t *testing.T) {
			f := newFixture(t)
			f.staged()
			f.step()
			r := new(api.SecretRotation)
			f.read(r)
			switch missing {
			case "record":
				list := new(core.SecretList)
				if f.List(t.Context(), list, client.InNamespace("restricted")) != nil || len(list.Items) != 1 ||
					f.Delete(t.Context(), &list.Items[0]) != nil {
					t.Fatal("remove fake recovery record")
				}
			case "started":
				r.Status.Started = nil
			case "rotationID":
				r.Status.RotationID = ""
			case "staged":
				r.Status.Staged = false
			}
			if f.Status().Update(t.Context(), r) != nil {
				t.Fatal("inject partial status")
			}
			before := f.data()
			for range 2 {
				_, err := f.manager().Reconcile(t.Context(), f.req)
				if err == nil || f.status().RotationID != r.Status.RotationID || !maps.EqualFunc(before, f.data(), bytes.Equal) {
					t.Fatal("unsafe replay from partial checkpoint")
				}
			}
		})
	}
}

func TestSpecOwner(t *testing.T) {
	f := newFixture(t)
	r := new(api.SecretRotation)
	f.read(r)
	r.Spec.Owner = &api.Owner{Type: "agent", ID: "platformctl"}
	if validOwner(r) {
		t.Fatal("conflicting owner admitted")
	}
	r.Labels = nil
	if f.Update(t.Context(), r) != nil {
		t.Fatal("set owner")
	}
	r.DeepCopyObject().(*api.SecretRotation).Spec.Owner.ID = ""
	if !validOwner(r) {
		t.Fatal("shared owner pointer")
	}
	f.staged()
}

func TestDeletionHandoff(t *testing.T) {
	for _, mode := range []string{"unstaged", "staged", "published", "retiring"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			old := f.data()
			f.until(func(s api.Status) bool { return s.Phase == api.Rotating })
			f.step() // immutable snapshot before status acknowledgement
			b := f.checkpoint()
			if mode != "unstaged" {
				f.staged()
			}
			if mode == "published" || mode == "retiring" {
				f.until(func(s api.Status) bool { return s.HealthySince != nil })
			}
			if mode == "retiring" {
				f.now = f.now.Add(b.Grace)
				f.step()
				if !f.status().Retiring {
					t.Fatal("missing retirement decision")
				}
			}
			r := new(api.SecretRotation)
			f.read(r)
			if f.Delete(t.Context(), r) != nil {
				t.Fatal("request deletion")
			}
			f.until(func(st api.Status) bool { return st.Started == nil })
			want := b.Old
			if mode == "retiring" {
				want = b.Next
			}
			status := f.status()
			if !maps.EqualFunc(old, b.Old, bytes.Equal) || status.RotationID != b.ID || !maps.EqualFunc(f.data(), want, bytes.Equal) {
				t.Fatal("wrong credential at handoff")
			}
			if mode == "published" || mode == "retiring" {
				d := new(apps.Deployment)
				f.read(d)
				if d.Spec.Template.Annotations[rollout.Annotation] != rollout.Hash(want) {
					t.Fatal("workload not recovered")
				}
			}
			list := new(core.SecretList)
			if f.List(t.Context(), list, client.InNamespace("restricted")) != nil || len(list.Items) != 0 {
				t.Fatal("recovery record still present at handoff")
			}
			f.step()
			if err := f.Get(t.Context(), f.req.NamespacedName, r); err == nil || client.IgnoreNotFound(err) != nil {
				t.Fatal("finalizer not released")
			}
		})
	}
}

// A workload or login can change after rollout.Sync while the provider is
// establishing the final session. Keep the other login until recovery.
type finalCheck struct {
	*loginPair
	checks int
	change func() error
}

func (p *finalCheck) Verify(ctx context.Context, cred provider.NewCredential) error {
	p.checks++
	if p.checks == 2 {
		if err := p.change(); err != nil {
			return err
		}
	}
	return p.loginPair.Verify(ctx, cred)
}

func TestRetirementRace(t *testing.T) {
	for _, mode := range []string{"unavailable", "new-generation", "login", "rollback"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			f.until(func(st api.Status) bool { return st.HealthySince != nil })
			b := f.checkpoint()
			if mode == "rollback" {
				sec := new(core.Secret)
				f.read(sec)
				sec.Data = b.Old
				if f.Update(t.Context(), sec) != nil {
					t.Fatal("restore previous credential")
				}
				f.step() // enter rollback
				f.step() // restore template
			} else {
				f.now = f.now.Add(b.Grace)
				f.step() // durable retirement decision
			}
			p := &finalCheck{loginPair: &loginPair{
				Random: provider.Random{Publication: provider.Publication{Old: b.Old, Next: b.Next}},
				old:    b.Old, original: true, candidate: true,
			}}
			p.change = func() error {
				if mode == "login" {
					return errors.New("connection interrupted")
				}
				d := new(apps.Deployment)
				f.read(d)
				if mode == "new-generation" {
					d.Generation++
					if f.Update(t.Context(), d) != nil {
						t.Fatal("change generation")
					}
					f.read(d)
					d.Status.ObservedGeneration = d.Generation
				} else {
					d.Status.AvailableReplicas = 0
				}
				if f.Status().Update(t.Context(), d) != nil {
					t.Fatal("change rollout status")
				}
				return nil
			}
			step := func() {
				t.Helper()
				r, s := new(api.SecretRotation), new(core.Secret)
				f.read(r)
				f.read(s)
				if _, err := f.manager().advance(t.Context(), r, s, &b, p, f.now); err != nil {
					t.Fatal(err)
				}
			}
			step()
			st := f.status()
			if p.checks != 2 || p.revokes != 0 || st.Cleaning || st.GraceEndsAt != nil || st.RotationID != b.ID {
				t.Fatal("retired on stale evidence")
			}
			d := new(apps.Deployment)
			f.read(d)
			d.Status.AvailableReplicas = 1
			if f.Status().Update(t.Context(), d) != nil {
				t.Fatal("restore availability")
			}
			if mode != "rollback" {
				step()
				if p.revokes != 0 || f.status().GraceEndsAt == nil {
					t.Fatal("did not restart grace")
				}
				f.now = f.now.Add(b.Grace)
			}
			step()
			if p.revokes != 1 || !f.status().Cleaning || p.original != (mode == "rollback") || p.original == p.candidate {
				t.Fatal("incorrect login after recovery")
			}
		})
	}
}

// Simulate the database committing NOLOGIN before the retiring leader
// could acknowledge cleanup. The replacement must finish the same decision.
func TestRetirementReplay(t *testing.T) {
	f := newFixture(t)
	f.until(func(st api.Status) bool { return st.HealthySince != nil })
	b := f.checkpoint()
	f.now = f.now.Add(b.Grace)
	f.step()
	if !f.status().Retiring || f.status().Cleaning {
		t.Fatal("missing durable retirement decision")
	}
	pair := &loginPair{
		Random: provider.Random{Publication: provider.Publication{Old: b.Old, Next: b.Next}},
		old:    b.Old, original: true, candidate: true,
	}
	if err := pair.Revoke(t.Context(), b.Old); err != nil {
		t.Fatal(err)
	}
	r, s := new(api.SecretRotation), new(core.Secret)
	f.read(r)
	f.read(s)
	if _, err := f.manager().advance(t.Context(), r, s, &b, pair, f.now); err != nil {
		t.Fatal(err)
	}
	if !f.status().Cleaning || pair.prepares != 0 || pair.revokes != 2 || pair.original || !pair.candidate {
		t.Fatal("retirement replay changed the surviving slot")
	}
	f.until(func(st api.Status) bool { return st.Phase == api.Idle })
	if st := f.status(); st.RotationID != b.ID || st.LastRotationTime == nil || !maps.EqualFunc(f.data(), b.Next, bytes.Equal) {
		t.Fatal("recovery lost the published credential or rotation ID")
	}
}

func TestProviderConfiguration(t *testing.T) {
	for _, tc := range []struct {
		kind   string
		config *api.Postgres
	}{
		{"random", &api.Postgres{Mode: "dual-user"}},
		{"postgres", nil},
		{"postgres", &api.Postgres{Mode: "single-user"}},
		{"unknown", nil},
	} {
		f := newFixture(t)
		r := new(api.SecretRotation)
		f.read(r)
		r.Spec.Type, r.Spec.Postgres = tc.kind, tc.config
		if err := f.Update(t.Context(), r); err != nil {
			t.Fatal(err)
		}
		f.step()
		if st := f.status(); st.Phase != api.Failed || st.RotationID != "" {
			t.Fatal("unsupported provider configuration entered rotation")
		}
	}
}

func TestBaselineChangedDuringPrepare(t *testing.T) {
	for _, mode := range []string{"unavailable", "image"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			f.staged()
			b := f.checkpoint()
			change := func(restore bool) {
				t.Helper()
				d := new(apps.Deployment)
				f.read(d)
				if mode == "image" {
					d.Spec.Template.Spec.Containers[0].Image = "changed"
					if restore {
						d.Spec.Template = b.Targets[0].Template
					}
					if err := f.Update(t.Context(), d); err != nil {
						t.Fatal(err)
					}
				} else {
					d.Status.AvailableReplicas = 0
					if restore {
						d.Status.AvailableReplicas = 1
					}
					if err := f.Status().Update(t.Context(), d); err != nil {
						t.Fatal(err)
					}
				}
			}
			change(false)
			if _, err := f.manager().Reconcile(t.Context(), f.req); err == nil ||
				f.status().Published != nil || !maps.EqualFunc(f.data(), b.Old, bytes.Equal) {
				t.Fatal("published against an obsolete rollback template")
			}
			change(true)
			f.step()
			if f.status().RotationID != b.ID || !maps.EqualFunc(f.data(), b.Next, bytes.Equal) {
				t.Fatal("retry lost the staged candidate")
			}
		})
	}
}
