package rollout

import (
	"testing"

	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	apps "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestStatefulSetConvergence(t *testing.T) {
	scheme := runtime.NewScheme()
	if apps.AddToScheme(scheme) != nil {
		t.Fatal("scheme")
	}
	for _, tc := range []struct {
		name      string
		observed  int64
		rev       string
		available int32
		ready     bool
	}{
		{"converged", 2, "new", 2, true}, {"stale-generation", 1, "new", 2, false}, {"partition", 2, "old", 2, false}, {"unavailable", 2, "new", 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := int32(2)
			set := &apps.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "db", Generation: 2}, Spec: apps.StatefulSetSpec{Replicas: &n}, Status: apps.StatefulSetStatus{ObservedGeneration: tc.observed, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: tc.available, CurrentRevision: tc.rev, UpdateRevision: "new"}}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(set).Build()
			_, ready, err := Capture(t.Context(), c, "apps", api.Target{Kind: "StatefulSet", Name: "db"})
			if err != nil || ready != tc.ready {
				t.Fatal("incorrect readiness")
			}
		})
	}
}

func TestHash(t *testing.T) {
	a := map[string][]byte{"ab": []byte("c"), "d": []byte("e")}
	b := map[string][]byte{"d": []byte("e"), "ab": []byte("c")}
	if len(Hash(a)) != 64 || Hash(a) != Hash(b) {
		t.Fatal("unstable hash")
	}
	b["a"] = []byte("bc")
	delete(b, "ab")
	if Hash(a) == Hash(b) {
		t.Fatal("ambiguous key boundaries")
	}
}
