package provider

import (
	"crypto/rand"
	"maps"
	"net/url"
	"testing"

	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestIdentity(t *testing.T) {
	yes := true
	req := new(unstructured.Unstructured)
	req.SetGroupVersionKind(api.Version().WithKind("DatabaseRequest"))
	req.SetUID("uid")
	req.SetName("db")
	req.SetNamespace("apps")
	req.Object["spec"] = map[string]any{"name": "demo"}
	req.Object["status"] = map[string]any{"phase": "Ready", "credentialsPublished": true, "credentialsSecretRef": map[string]any{"name": "app-db"}}
	scheme := runtime.NewScheme()
	scheme.AddKnownTypeWithName(req.GroupVersionKind(), req)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(req).Build()
	sec := &core.Secret{Data: map[string][]byte{"database": []byte("demo")}, ObjectMeta: metav1.ObjectMeta{Name: "app-db", Namespace: "apps", Labels: map[string]string{api.Group + "/rotatable": "postgres"}, Annotations: map[string]string{api.Group + "/db-request": "apps/db"}, OwnerReferences: []metav1.OwnerReference{{Kind: "DatabaseRequest", APIVersion: api.Version().String(), Name: "db", UID: "uid", Controller: &yes}}}}
	if uid, err := RequestUID(t.Context(), c, sec); err != nil || uid != "uid" {
		t.Fatal("valid owner rejected")
	}
	for _, mode := range []string{"unpublished", "wrong-secret", "wrong-database", "pending", "deleting", "timestamp"} {
		t.Run(mode, func(t *testing.T) {
			changed := req.DeepCopy()
			status := changed.Object["status"].(map[string]any)
			switch mode {
			case "unpublished":
				status["credentialsPublished"] = false
			case "wrong-secret":
				status["credentialsSecretRef"] = map[string]any{"name": "another"}
			case "wrong-database":
				changed.Object["spec"] = map[string]any{"name": "another"}
			case "pending":
				status["phase"] = "Provisioning"
			case "deleting":
				status["phase"] = "Deleting"
			case "timestamp":
				now := metav1.Now()
				changed.SetFinalizers([]string{"platform.ohanyere.cv/database-cleanup"})
				changed.SetDeletionTimestamp(&now)
			}
			reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(changed).Build()
			if _, err := RequestUID(t.Context(), reader, sec); err == nil {
				t.Fatal("unsafe new rotation")
			}
			if mode == "deleting" || mode == "timestamp" {
				uid, stopping, err := request(t.Context(), reader, sec, "uid")
				if err != nil || !stopping || uid != "uid" {
					t.Fatal("pinned cleanup blocked")
				}
				if _, _, err := request(t.Context(), reader, sec, "other"); err == nil {
					t.Fatal("unrelated rotation authorized")
				}
			}
		})
	}
	sec.OwnerReferences[0].UID = "replaced"
	if _, err := RequestUID(t.Context(), c, sec); err == nil {
		t.Fatal("accepted different UID")
	}
	sec.OwnerReferences[0].UID = "uid"
	sec.Annotations[api.Group+"/db-request"] = "other/db"
	if _, err := RequestUID(t.Context(), c, sec); err == nil {
		t.Fatal("accepted cross-namespace request")
	}
}

func TestSlots(t *testing.T) {
	for _, slot := range []string{"a", "b"} {
		pass := rand.Text()
		u := url.URL{Scheme: "postgres", Host: "db.invalid", Path: "/demo", User: url.UserPassword("demo_"+slot, pass), RawQuery: "sslmode=require"}
		c := NewCredential{"database": []byte("demo"), "host": []byte("db.invalid"), "port": []byte("5432"), "username": []byte("demo_" + slot), "password": []byte(pass), "url": []byte(u.String())}
		u.User = url.UserPassword("operator", rand.Text())
		p, err := binding("uid", u.String(), c)
		if err != nil {
			t.Fatal("binding rejected")
		}
		next, err := p.Candidate(c)
		if err != nil || Slot(next) == slot || Slot(c) != slot || string(next["password"]) == pass {
			t.Fatal("invalid slot")
		}
		if p.other(next) != string(c["username"]) || p.other(c) != string(next["username"]) {
			t.Fatal("wrong session report role after publication or rollback")
		}
		for _, key := range []string{"database", "port", "host"} {
			if string(c[key]) != string(next[key]) {
				t.Fatal("provisioner endpoint changed")
			}
			bad := maps.Clone(next)
			bad[key] = []byte("inconsistent")
			if _, err := p.appURL(bad); err == nil {
				t.Fatal("inconsistent endpoint accepted")
			}
		}
		if _, err = p.appURL(next); err != nil {
			t.Fatal("URL not updated")
		}
		next["url"] = append(next["url"], []byte("&host=elsewhere")...)
		if _, err = p.appURL(next); err == nil {
			t.Fatal("host override accepted")
		}
	}
}

func TestApplicationSettings(t *testing.T) {
	pass := rand.Text() + "@:/?#"
	u := url.URL{Scheme: "postgresql", Host: "db.invalid:5432", Path: "/demo", User: url.UserPassword("demo_a", pass), RawQuery: "sslmode=disable&application_name=workload"}
	c := NewCredential{"database": []byte("demo"), "host": []byte("db.invalid"), "port": []byte("5432"), "username": []byte("demo_a"), "password": []byte(pass), "url": []byte(u.String())}
	admin := u
	admin.User = url.UserPassword("operator", rand.Text())
	admin.RawQuery = "sslmode=require&application_name=operator"
	p, err := binding("uid", admin.String(), c)
	if err != nil {
		t.Fatal("valid binding rejected")
	}
	cfg, err := p.appConfig(c)
	if err != nil || cfg.User != "demo_a" || cfg.Password != pass || cfg.RuntimeParams["application_name"] != "workload" || cfg.TLSConfig != nil {
		t.Fatal("workload settings lost")
	}
	if p.config.User != "operator" || p.config.RuntimeParams["application_name"] != "operator" || p.config.TLSConfig == nil {
		t.Fatal("trusted settings changed")
	}
	for _, tc := range []struct {
		name   string
		change func(*url.URL)
	}{
		{"bad-host", func(v *url.URL) { v.Host = "other.invalid" }},
		{"bad-port", func(v *url.URL) { v.Host = "db.invalid:5433" }},
		{"bad-database", func(v *url.URL) { v.Path = "/other" }},
		{"bad-user", func(v *url.URL) { v.User = url.UserPassword("demo_b", pass) }},
		{"bad-password", func(v *url.URL) { v.User = url.UserPassword("demo_a", rand.Text()) }},
		{"invalid-tls", func(v *url.URL) { v.RawQuery = "sslmode=invalid" }},
		{"duplicate", func(v *url.URL) { v.RawQuery = "sslmode=require&sslmode=disable" }},
		{"override", func(v *url.URL) { v.RawQuery = "user=operator" }},
		{"fragment", func(v *url.URL) { v.Fragment = "ignored" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := u
			tc.change(&changed)
			bad := maps.Clone(c)
			bad["url"] = []byte(changed.String())
			if _, err := p.appConfig(bad); err == nil {
				t.Fatal("inconsistent or unsafe credential accepted")
			}
		})
	}
}
