package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"testing"

	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	"github.com/ohanyere/secret-rotator/internal/rollout"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func fixture(t *testing.T, user string) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{api.AddToScheme, apps.AddToScheme, core.AddToScheme} {
		if add(s) != nil {
			t.Fatal("scheme")
		}
	}
	meta := metav1.ObjectMeta{Namespace: "demo", Name: "app"}
	secret := &core.Secret{ObjectMeta: meta, Data: map[string][]byte{"password": []byte(rand.Text())}}
	r := &api.SecretRotation{ObjectMeta: meta, Spec: api.Spec{Type: "random", SecretRef: api.Reference{Name: "app"}, RolloutTargets: []api.Target{{Kind: "StatefulSet", Name: "app"}, {Kind: "Deployment", Name: "app"}}}}
	if user != "" {
		secret.Data["username"] = []byte(user)
		r.Spec.Type = "postgres"
		r.Spec.Postgres = &api.Postgres{Mode: "dual-user"}
	}
	current := &apps.Deployment{ObjectMeta: meta}
	current.Spec.Template.Annotations = map[string]string{rollout.Annotation: rollout.Hash(secret.Data)}
	stale := &apps.StatefulSet{ObjectMeta: meta}
	other := &api.SecretRotation{ObjectMeta: metav1.ObjectMeta{Name: "excluded", Namespace: "other"}, Spec: r.Spec}
	return fake.NewClientBuilder().WithScheme(s).WithObjects(r, other, secret, current, stale).Build()
}

func TestOneStaleWorkload(t *testing.T) {
	c := fixture(t, "")
	var out bytes.Buffer
	if report(t.Context(), c, "demo", &out) != nil || out.String() != "demo/app stale StatefulSet/app\n" {
		t.Fatal("wrong report")
	}
	fmt.Print(out.String())
}

func TestTemplateDrift(t *testing.T) {
	c := fixture(t, "")
	key := client.ObjectKey{Namespace: "demo", Name: "app"}
	secret, sts := new(core.Secret), new(apps.StatefulSet)
	if c.Get(t.Context(), key, secret) != nil || c.Get(t.Context(), key, sts) != nil {
		t.Fatal("fixture unavailable")
	}
	sts.Spec.Template.Annotations = map[string]string{rollout.Annotation: rollout.Hash(secret.Data)}
	if c.Update(t.Context(), sts) != nil {
		t.Fatal("cannot stamp StatefulSet")
	}
	var out bytes.Buffer
	if report(t.Context(), c, "demo", &out) != nil || out.Len() != 0 {
		t.Fatal("current workloads reported as stale")
	}
	secret.Data["password"] = []byte(rand.Text())
	if c.Update(t.Context(), secret) != nil {
		t.Fatal("cannot change Secret")
	}
	if report(t.Context(), c, "demo", &out) != nil || out.String() != "demo/app stale Deployment/app\ndemo/app stale StatefulSet/app\n" {
		t.Fatal("stale targets missing or unsorted")
	}
}

func TestSessionReport(t *testing.T) {
	for _, tc := range []struct {
		user, old string
		count     int
	}{
		{"demo_a", "demo_b", 0}, {"demo_b", "demo_a", 3},
	} {
		t.Run(tc.user, func(t *testing.T) {
			c := fixture(t, tc.user)
			var out bytes.Buffer
			err := writeReport(t.Context(), c, "demo", &out, func(_ context.Context, s *core.Secret) (string, int, error) {
				if string(s.Data["username"]) != tc.user {
					t.Fatal("wrong publication")
				}
				return tc.old, tc.count, nil
			})
			want := fmt.Sprintf("demo/app old-role %s connections=%d\ndemo/app stale StatefulSet/app\n", tc.old, tc.count)
			if err != nil || out.String() != want {
				t.Fatal("incorrect session report")
			}
		})
	}
}

func TestReportFailure(t *testing.T) {
	for _, mode := range []string{"missing-secret", "missing-workload", "unverified-request", "database", "republished"} {
		t.Run(mode, func(t *testing.T) {
			c := fixture(t, "demo_b")
			var out bytes.Buffer
			var err error
			meta := metav1.ObjectMeta{Namespace: "demo", Name: "app"}
			var sensitive string
			switch mode {
			case "missing-secret", "missing-workload", "unverified-request":
				if mode == "missing-secret" && c.Delete(t.Context(), &core.Secret{ObjectMeta: meta}) != nil {
					t.Fatal("remove fake Secret")
				}
				if mode == "missing-workload" && c.Delete(t.Context(), &apps.Deployment{ObjectMeta: meta}) != nil {
					t.Fatal("remove fake workload")
				}
				err = report(t.Context(), c, "demo", &out)
			default:
				err = writeReport(t.Context(), c, "demo", &out, func(ctx context.Context, s *core.Secret) (string, int, error) {
					if mode == "database" {
						sensitive = string(s.Data["password"])
						return "", 0, errors.New(sensitive)
					}
					next := s.DeepCopy()
					next.Data["password"] = []byte(rand.Text())
					if c.Update(ctx, next) != nil {
						t.Fatal("concurrent write")
					}
					return "demo_a", 2, nil
				})
			}
			if err == nil || out.Len() != 0 || !strings.HasPrefix(err.Error(), "demo/app ") {
				t.Fatal("incomplete or unsafe report")
			}
			if mode == "database" && (sensitive == "" || strings.Contains(err.Error(), sensitive)) {
				t.Fatal("database diagnostic was not redacted")
			}
			if mode == "republished" && !strings.Contains(err.Error(), "retry report") {
				t.Fatal("missing retry instruction")
			}
		})
	}
}
