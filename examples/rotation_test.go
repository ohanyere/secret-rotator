//go:build integration

// Package examples runs destructive drills only on an explicitly selected throwaway fixture.
package examples

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	"github.com/ohanyere/secret-rotator/internal/rollout"
	apps "k8s.io/api/apps/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	events "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
)

type drill struct {
	*testing.T
	seen [][]byte
	uid  types.UID
}

func (d *drill) kubectl(args ...string) []byte {
	d.Helper()
	ctx, cancel := context.WithTimeout(d.Context(), 20*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "kubectl", append([]string{"--context", "kind-secret-rotator", "-n", "apps"}, args...)...).Output()
	if err != nil {
		d.Fatal("fixture kubectl failed", args[0])
	}
	return out
}
func (d *drill) waitFor(fn func() bool) {
	d.Helper()
	err := wait.PollUntilContextTimeout(d.Context(), time.Second, 4*time.Minute, true, func(context.Context) (bool, error) { return fn(), nil })
	if err != nil {
		d.Fatal("fixture deadline")
	}
}

func (d *drill) credential() *core.Secret {
	s := new(core.Secret)
	if json.Unmarshal(d.kubectl("get", "secret", "demo-db", "-o", "json"), s) != nil || len(s.Data["password"]) == 0 {
		d.Fatal("invalid fixture")
	}
	pass := s.Data["password"]
	digest := sha256.Sum256(pass)
	d.seen = append(d.seen, pass, []byte(base64.StdEncoding.EncodeToString(pass)),
		[]byte(hex.EncodeToString(digest[:])), []byte(rollout.Hash(s.Data)))
	return s
}

func (d *drill) config(s *core.Secret) *pgx.ConnConfig {
	d.Helper()
	cfg, err := pgx.ParseConfig(string(s.Data["url"]))
	if err != nil || cfg.User != string(s.Data["username"]) || cfg.Password != string(s.Data["password"]) ||
		cfg.Database != string(s.Data["database"]) || cfg.Host != string(s.Data["host"]) || strconv.Itoa(int(cfg.Port)) != string(s.Data["port"]) {
		d.Fatal("torn Secret")
	}
	// A local port-forward to the disposable database is required.
	cfg.Host, cfg.Port, cfg.Fallbacks = "127.0.0.1", 55432, nil
	return cfg
}

func (d *drill) publishedRequest(s *core.Secret) string {
	d.Helper()
	ref := metav1.GetControllerOf(s)
	if ref == nil || ref.UID == "" || ref.Kind != "DatabaseRequest" || ref.APIVersion != api.Version().String() ||
		s.Labels[api.Group+"/rotatable"] != "postgres" || s.Annotations[api.Group+"/db-request"] != "apps/"+ref.Name {
		d.Fatal("missing provisioner identity")
	}
	var req struct {
		Metadata metav1.ObjectMeta
		Spec     struct{ Name string }
		Status   struct {
			Phase                string
			CredentialsPublished bool
			CredentialsSecretRef api.Reference
		}
	}
	if json.Unmarshal(d.kubectl("get", "databaserequest", ref.Name, "-o", "json"), &req) != nil ||
		req.Metadata.UID != ref.UID || req.Metadata.DeletionTimestamp != nil || req.Spec.Name != string(s.Data["database"]) ||
		req.Status.Phase != "Ready" || !req.Status.CredentialsPublished || req.Status.CredentialsSecretRef.Name != s.Name {
		d.Fatal("provisioner has not confirmed this Secret")
	}
	return ref.Name
}

func (d *drill) login(s *core.Secret, want bool) {
	d.Helper()
	cfg := d.config(s)
	ctx, cancel := context.WithTimeout(d.Context(), 4*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err == nil {
		defer func() { _ = conn.Close(ctx) }()
		if !want || conn.Ping(ctx) != nil {
			d.Fatal("unexpected login result")
		}
		return
	}
	var pg *pgconn.PgError
	if want || !errors.As(err, &pg) || (pg.Code != "28P01" && pg.Code != "28000") {
		d.Fatal("expected an authenticated connection or explicit role rejection")
	}
}

// Keep one old session open while the CLI reads pg_stat_activity.
// Other old pods may still be draining, so the exact count can vary.
func (d *drill) checkReport(old *core.Secret) {
	ctx, cancel := context.WithTimeout(d.Context(), 25*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, d.config(old))
	if err != nil {
		d.Fatal("old session unavailable during rollout")
	}
	defer func() { _ = conn.Close(ctx) }()
	out := d.kubectl("--namespace=rotation-system", "exec", "deployment/rotator", "--", "/app/secret-rotator-report", "--namespace", "apps")
	d.assertRedacted(out)
	prefix := "apps/demo old-role " + string(old.Data["username"]) + " connections="
	for _, row := range strings.Split(string(out), "\n") {
		if count, ok := strings.CutPrefix(row, prefix); ok {
			n, err := strconv.Atoi(count)
			if err == nil && n > 0 {
				d.Log("report row", row)
				return
			}
		}
	}
	d.Fatal("report missed open session")
}

func (d *drill) checkWorkload() {
	var deploy apps.Deployment
	if json.Unmarshal(d.kubectl("get", "deployment", "demo", "-o", "json"), &deploy) != nil {
		d.Fatal("cannot inspect workload")
	}
	template := deploy.Spec.Template
	if len(template.Spec.Containers) != 1 || template.Spec.Containers[0].Image != "secret-rotator-demo:local" ||
		template.Annotations[rollout.Annotation] != rollout.Hash(d.credential().Data) ||
		deploy.Status.ObservedGeneration < deploy.Generation || deploy.Status.AvailableReplicas != 2 || deploy.Status.UpdatedReplicas != 2 {
		d.Fatal("workload did not converge on healthy image and live Secret")
	}
	d.Log("healthy demo image available on both replicas with the current Secret")
}

func (d *drill) status() api.Status {
	var r api.SecretRotation
	raw := d.kubectl("get", "secretrotation", "demo", "-o", "json")
	d.assertRedacted(raw)
	if json.Unmarshal(raw, &r) != nil || r.UID == "" || d.uid != "" && r.UID != d.uid {
		d.Fatal("status unavailable")
	}
	d.uid = r.UID
	return r.Status
}

func (d *drill) assertRedacted(output []byte) {
	d.Helper()
	for _, value := range d.seen {
		if bytes.Contains(output, value) {
			d.Fatal("sensitive output detected")
		}
	}
}

func (d *drill) scan() {
	for _, scope := range []struct{ ns, label string }{{"rotation-system", "rotator"}, {"apps", "demo"}} {
		d.assertRedacted(d.kubectl("--namespace="+scope.ns, "logs", "-l", "app="+scope.label, "--tail=-1"))
	}
}

func (d *drill) checkTelemetry(mode string) {
	result := "success"
	want := map[string]string{api.Idle: "Normal", api.Rotating: "Normal", api.Verifying: "Normal"}
	if mode == "failure" {
		result = "failed"
		want[api.RollingBack], want[api.Failed] = "Warning", "Warning"
	}
	d.waitFor(func() bool {
		var list events.EventList
		raw := d.kubectl("get", "events.events.k8s.io", "-o", "json")
		d.assertRedacted(raw)
		if json.Unmarshal(raw, &list) != nil {
			d.Fatal("invalid Events response")
		}
		for _, e := range list.Items {
			if e.Regarding.UID == d.uid && e.Action == "Rotate" && want[e.Reason] == e.Type {
				delete(want, e.Reason)
			}
		}
		return len(want) == 0
	})
	pod := d.managerLeader(false).name
	raw := d.kubectl("get", "--raw", "/api/v1/namespaces/rotation-system/pods/"+pod+":8080/proxy/metrics")
	d.assertRedacted(raw)
	sample := func(name string) float64 {
		for line := range strings.SplitSeq(string(raw), "\n") {
			if value, ok := strings.CutPrefix(line, name+" "); ok {
				if n, err := strconv.ParseFloat(value, 64); err == nil {
					return n
				}
			}
		}
		d.Fatal("missing terminal metric", name)
		return 0
	}
	last := sample("secretrot_last_success_timestamp")
	if sample(`secretrot_rotations_total{result="`+result+`"}`) != 1 ||
		sample("secretrot_rotation_duration_seconds_count") < 1 ||
		sample("secretrot_rotation_duration_seconds_sum") <= 0 ||
		(mode == "restart" && last <= 0) ||
		sample(`secretrot_rollouts_blocked{namespace="apps",rotation="demo"}`) != 0 {
		d.Fatal("incorrect terminal metrics")
	}
	d.Log("phase Events and terminal metrics observed", result)
}

type leader struct {
	name, uid, leaseUID string
	transitions         int32
}

// The pinned controller-runtime identifies the holder as hostname_UUID.
// Resolve that identity only against this fixture's ready manager pods.
func (d *drill) managerLeader(requireStandby bool) leader {
	d.Helper()
	const ns = "--namespace=rotation-system"
	var lease coordination.Lease
	var pods core.PodList
	if json.Unmarshal(d.kubectl(ns, "get", "lease", "secret-rotator.apps", "-o", "json"), &lease) != nil ||
		lease.UID == "" || lease.Spec.HolderIdentity == nil || lease.Spec.LeaseTransitions == nil ||
		json.Unmarshal(d.kubectl(ns, "get", "pods", "-l", "app=rotator", "-o", "json"), &pods) != nil {
		d.Fatal("cannot identify manager leadership")
	}
	var holder leader
	ready := 0
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp != nil || pod.Spec.ServiceAccountName != "rotator" {
			continue
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Type == core.PodReady && cond.Status == core.ConditionTrue {
				ready++
				if strings.HasPrefix(*lease.Spec.HolderIdentity, pod.Name+"_") {
					holder = leader{pod.Name, string(pod.UID), string(lease.UID), *lease.Spec.LeaseTransitions}
				}
			}
		}
	}
	if holder.uid == "" || (requireStandby && ready < 2) {
		d.Fatal("missing ready Lease holder or standby")
	}
	return holder
}

func TestRotation(t *testing.T) {
	if os.Getenv("ROTATION_DRILL") != "kind-secret-rotator" || os.Getenv("KUBECONFIG") == "" {
		t.Fatal("explicit disposable fixture required")
	}
	for _, mode := range []string{"restart", "failure"} {
		t.Run(mode, func(t *testing.T) {
			d := &drill{T: t}
			old := d.credential()
			name := d.publishedRequest(old)
			d.login(old, true)
			d.kubectl("create", "-f", "load.yaml")
			d.waitFor(func() bool {
				return string(d.kubectl("get", "pod", "-l", "job-name=load", "-o", "jsonpath={.items[*].status.phase}")) == "Running"
			})
			d.kubectl("create", "-f", "drill.yaml")
			if mode == "failure" {
				d.kubectl("patch", "secretrotation", "demo", "--type=merge", "-p", `{"spec":{"interval":"168h"}}`)
				d.kubectl("annotate", "secretrotation", "demo", api.RotateNow+"=bad-image-drill")
			}
			var candidate *core.Secret
			d.waitFor(func() bool {
				candidate = d.credential()
				d.login(candidate, true)
				return !bytes.Equal(old.Data["password"], candidate.Data["password"])
			})
			start := d.status()
			id := start.RotationID
			if mode == "failure" && start.LastManualRequest != "bad-image-drill" {
				t.Fatal("manual request was not accepted")
			}
			if id == "" || start.Started == nil || start.Retiring || old.UID != candidate.UID || bytes.Equal(old.Data["username"], candidate.Data["username"]) {
				t.Fatal("no slot change")
			}
			d.login(old, true)
			d.Log("new and previous logins both available")
			// Ask the live provisioner to observe a metadata change while both logins work.
			d.kubectl("annotate", "databaserequest", name, "drill="+id, "--overwrite")
			var manager leader
			if mode == "failure" {
				d.kubectl("set", "image", "deployment/demo", "demo=missing:drill")
				d.checkReport(old)
			} else {
				d.scan()
				manager = d.managerLeader(true)
				// Leave the fixture idle after this scheduled rotation.
				d.kubectl("patch", "secretrotation", "demo", "--type=merge", "-p", `{"spec":{"interval":"168h"}}`)
				if current := d.status(); current.RotationID != id || current.Started == nil || current.Retiring {
					t.Fatal("missed manager restart window")
				}
				d.kubectl("--namespace=rotation-system", "delete", "pod", manager.name, "--grace-period=0", "--force", "--wait=false")
			}
			var graceEnd time.Time
			d.waitFor(func() bool {
				st := d.status()
				if st.RotationID != id {
					t.Fatal("ID changed")
				}
				live := d.credential()
				if live.UID != old.UID || (!maps.EqualFunc(live.Data, candidate.Data, bytes.Equal) &&
					(mode != "failure" || !maps.EqualFunc(live.Data, old.Data, bytes.Equal))) {
					t.Fatal("unexpected publication during provisioner reconciliation")
				}
				d.login(live, true)
				if st.GraceEndsAt != nil {
					graceEnd = st.GraceEndsAt.Time
					if st.HealthySince == nil || graceEnd.Before(st.HealthySince.Add(30*time.Second)) {
						t.Fatal("shortened grace deadline")
					}
				}
				// Leave enough time for the four-second connection timeout.
				if st.Phase == api.Verifying && !st.Retiring && (st.GraceEndsAt == nil || time.Until(graceEnd) > 4*time.Second) {
					d.login(old, true)
				}
				return st.Phase == api.Idle || st.Phase == api.Failed
			})
			st := d.status()
			if mode == "failure" {
				if st.Phase != api.Failed || st.LastError == "" || st.LastRotationTime != nil || !maps.EqualFunc(d.credential().Data, old.Data, bytes.Equal) {
					t.Fatal("rollback failed")
				}
				d.login(old, true)
				d.login(candidate, false)
			} else {
				successor := d.managerLeader(false)
				if st.Phase != api.Idle || st.LastRotationTime == nil || successor.uid == manager.uid ||
					successor.leaseUID != manager.leaseUID || successor.transitions <= manager.transitions {
					t.Fatal("rotation did not finish under a new holder of the same Lease")
				}
				d.Log("Lease transferred to another manager and the original rotation ID finished")
				if graceEnd.IsZero() || st.LastRotationTime.Time.Before(graceEnd.Truncate(time.Second)) {
					t.Fatal("did not observe the full configured grace period")
				}
				d.login(candidate, true)
				d.login(old, false)
			}
			if string(d.kubectl("get", "pod", "-l", "job-name=load", "-o", "jsonpath={.items[*].status.phase}")) != "Running" {
				t.Fatal("load ended before rotation")
			}
			d.checkWorkload()
			backups := d.kubectl("--namespace=rotation-system", "get", "secrets", "-o", "name")
			if bytes.Contains(backups, []byte("secret/rotate-")) {
				t.Fatal("recovery Secret retained")
			}
			d.Log("terminal phase", st.Phase, "surviving login confirmed and retired login rejected")
			d.checkTelemetry(mode)
			d.scan()
			d.kubectl("delete", "secretrotation", "demo")
			d.waitFor(func() bool {
				var job struct {
					Status struct{ Succeeded, Failed int }
				}
				if json.Unmarshal(d.kubectl("get", "job", "load", "-o", "json"), &job) != nil {
					t.Fatal("job unavailable")
				}
				if job.Status.Succeeded+job.Status.Failed == 0 {
					return false
				}
				output := d.kubectl("logs", "job/load")
				d.assertRedacted(output)
				t.Logf("%s", output)
				if job.Status.Succeeded != 1 {
					t.Fatal("k6 threshold failed")
				}
				return true
			})
			d.kubectl("delete", "job", "load")
			t.Log(mode, "log scan clean")
		})
		if t.Failed() {
			return
		}
	}
}
