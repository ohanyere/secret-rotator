package v1alpha1

import (
	"bytes"
	"encoding/json"
	"io/fs"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

func manifest(t *testing.T, path string) []byte {
	t.Helper()
	data, err := fs.ReadFile(os.DirFS("../.."), path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := yaml.ToJSON(data)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestAPIContract(t *testing.T) {
	// A field missing from the structural schema can be silently pruned
	// between a checkpoint write and the next manager's read.
	type fields struct{ Properties map[string]json.RawMessage }
	var crd struct {
		Spec struct {
			Group, Scope string
			Names        struct{ Kind, Plural string }
			Versions     []struct {
				Name            string
				Served, Storage bool
				Subresources    map[string]json.RawMessage
				Schema          struct{ OpenAPIV3Schema fields }
			}
		}
	}
	if err := json.Unmarshal(manifest(t, "config/crd.yaml"), &crd); err != nil {
		t.Fatal(err)
	}
	s := crd.Spec
	if s.Group != Group || s.Scope != "Namespaced" || s.Names.Kind != "SecretRotation" ||
		s.Names.Plural != "secretrotations" || len(s.Versions) != 1 {
		t.Fatal("unexpected API identity")
	}
	v := s.Versions[0]
	if v.Name != Version().Version || !v.Storage || !v.Served || v.Subresources["status"] == nil {
		t.Fatal("missing served storage version or status subresource")
	}
	for name, typ := range map[string]reflect.Type{"spec": reflect.TypeFor[Spec](), "status": reflect.TypeFor[Status]()} {
		var schema fields
		if err := json.Unmarshal(v.Schema.OpenAPIV3Schema.Properties[name], &schema); err != nil {
			t.Fatal(err)
		}
		for i := range typ.NumField() {
			key, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
			if schema.Properties[key] == nil {
				t.Errorf("CRD would discard %s.%s", name, key)
			}
			delete(schema.Properties, key)
		}
		for key := range schema.Properties {
			t.Errorf("Go type missing %s.%s", name, key)
		}
	}
}

func TestRotationExamples(t *testing.T) {
	for _, name := range []string{"postgres", "random", "drill"} {
		t.Run(name, func(t *testing.T) {
			var r SecretRotation
			d := json.NewDecoder(bytes.NewReader(manifest(t, "examples/"+name+".yaml")))
			d.DisallowUnknownFields()
			if err := d.Decode(&r); err != nil {
				t.Fatal(err)
			}
			s := r.Spec
			grace, err := time.ParseDuration(s.GracePeriod)
			if r.APIVersion != Version().String() || r.Kind != "SecretRotation" || r.Namespace == "" || r.Name == "" ||
				s.SecretRef.Name == "" || (s.Interval == "") == (s.Schedule == "") || len(s.RolloutTargets) == 0 || err != nil || grace < 0 {
				t.Fatal("incomplete rotation example")
			}
			if name == "random" {
				if s.Type != "random" || s.Postgres != nil {
					t.Fatal("invalid random provider")
				}
			} else if s.Type != "postgres" || s.Postgres == nil || s.Postgres.Mode != "dual-user" {
				t.Fatal("missing dual-user configuration")
			}
		})
	}
}

func TestCheckpointCopy(t *testing.T) {
	end := metav1.NewMicroTime(time.Unix(100, 123456000).UTC())
	l := SecretRotationList{Items: []SecretRotation{{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"owner": "demo"}},
		Spec:       Spec{Owner: &Owner{Type: "human", ID: "demo"}, Postgres: &Postgres{Mode: "dual-user"}, RolloutTargets: []Target{{Name: "demo"}}},
		Status:     Status{RotationID: "one", Retiring: true, GraceEndsAt: &end, HealthyGenerations: []int64{3}},
	}}}
	copyList := l.DeepCopyObject().(*SecretRotationList)
	c := &copyList.Items[0]
	c.Labels["owner"], c.Spec.Owner.ID, c.Spec.Postgres.Mode, c.Spec.RolloutTargets[0].Name = "", "", "", ""
	c.Status.GraceEndsAt.Time, c.Status.HealthyGenerations[0] = time.Time{}, 4
	r := l.Items[0]
	if r.Labels["owner"] != "demo" || r.Spec.Owner.ID != "demo" || r.Spec.Postgres.Mode != "dual-user" ||
		r.Spec.RolloutTargets[0].Name != "demo" || r.Status.GraceEndsAt.IsZero() || r.Status.HealthyGenerations[0] != 3 {
		t.Fatal("checkpoint shared mutable state with cache copy")
	}
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	var live SecretRotation
	if err := json.Unmarshal(raw, &live); err != nil || !live.Status.Retiring || live.Status.RotationID != "one" ||
		live.Status.GraceEndsAt == nil || !live.Status.GraceEndsAt.Time.Equal(end.Time) {
		t.Fatal("lost retirement decision or grace precision")
	}
}
