package provider

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	api "github.com/ohanyere/secret-rotator/api/v1alpha1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type Postgres struct {
	Publication
	UID      types.UID
	Deleting bool
	config   *pgx.ConnConfig
	database string
}

// A deleting request can authorize cleanup of its own staged rotation only.
type RequestDeleting struct{}

func (RequestDeleting) Error() string { return "DatabaseRequest deleting" }

// Check both directions of the binding. User-supplied annotations only
// locate the request. The live UID selects operator-managed credentials.
func request(ctx context.Context, c client.Reader, s *core.Secret, pinned types.UID) (types.UID, bool, error) {
	ref := metav1.GetControllerOf(s)
	if s.Labels[api.Group+"/rotatable"] != "postgres" || ref == nil || ref.Kind != "DatabaseRequest" || ref.APIVersion != api.Version().String() || ref.UID == "" || !filepath.IsLocal(string(ref.UID)) || strings.Contains(string(ref.UID), "/") || s.Annotations[api.Group+"/db-request"] != s.Namespace+"/"+ref.Name {
		return "", false, errors.New("invalid request identity")
	}
	req := new(unstructured.Unstructured)
	req.SetGroupVersionKind(api.Version().WithKind("DatabaseRequest"))
	err := c.Get(ctx, client.ObjectKey{Namespace: s.Namespace, Name: ref.Name}, req)
	if err != nil || req.GetUID() != ref.UID || (pinned != "" && pinned != ref.UID) {
		return "", false, errors.New("request unavailable or replaced")
	}
	phase, _, _ := unstructured.NestedString(req.Object, "status", "phase")
	deleting := req.GetDeletionTimestamp() != nil || phase == "Deleting"
	if deleting && pinned == "" {
		return "", false, RequestDeleting{}
	}
	name, _, _ := unstructured.NestedString(req.Object, "status", "credentialsSecretRef", "name")
	published, _, _ := unstructured.NestedBool(req.Object, "status", "credentialsPublished")
	database, _, _ := unstructured.NestedString(req.Object, "spec", "name")
	if !published || name == "" || name != s.Name || database == "" || database != string(s.Data["database"]) ||
		(pinned == "" && phase != "Ready") {
		return "", false, errors.New("unconfirmed credential publication")
	}
	return ref.UID, deleting, nil
}

func RequestUID(ctx context.Context, c client.Reader, s *core.Secret) (types.UID, error) {
	uid, _, err := request(ctx, c, s, "")
	return uid, err
}

func Resolve(ctx context.Context, c client.Reader, s *core.Secret) (*Postgres, error) {
	return ResolveRotation(ctx, c, s, "")
}

func ResolveRotation(ctx context.Context, c client.Reader, s *core.Secret, pinned types.UID) (*Postgres, error) {
	uid, deleting, err := request(ctx, c, s, pinned)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join("bindings", string(uid)))
	if err != nil {
		return nil, errors.New("admin binding unavailable")
	}
	db, err := binding(uid, strings.TrimSpace(string(raw)), s.Data)
	if err != nil {
		return nil, err
	}
	db.Deleting = deleting
	return db, nil
}

func binding(uid types.UID, admin string, data NewCredential) (*Postgres, error) {
	cfg, err := pgx.ParseConfig(admin)
	if err != nil || cfg.Database == "" || cfg.Password == "" {
		return nil, errors.New("invalid admin configuration")
	}
	db := &Postgres{UID: uid, config: cfg, database: cfg.Database}
	if _, err = db.appConfig(data); err != nil {
		return nil, err
	}
	return db, nil
}

func Slot(c NewCredential) string {
	if name := string(c["username"]); strings.HasSuffix(name, "_a") || strings.HasSuffix(name, "_b") {
		return name[len(name)-1:]
	}
	return ""
}

func (p *Postgres) appURL(c NewCredential) (*url.URL, error) {
	u, e := url.Parse(string(c["url"]))
	if e != nil || u.User == nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") ||
		u.Hostname() != p.config.Host || strings.Contains(u.Host, ",") || u.Fragment != "" || u.Path != "/"+p.database {
		return nil, errors.New("invalid application URL")
	}
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	if port != strconv.Itoa(int(p.config.Port)) || string(c["port"]) != port ||
		string(c["host"]) != p.config.Host || string(c["database"]) != p.database {
		return nil, errors.New("inconsistent database endpoint")
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, errors.New("invalid URL query")
	}
	for key, values := range query {
		if len(values) != 1 || (key != "sslmode" && key != "application_name") {
			return nil, errors.New("unsupported URL option")
		}
	}
	pw, ok := u.User.Password()
	if !ok || pw == "" || pw != string(c["password"]) || Slot(c) == "" || u.User.Username() != string(c["username"]) || u.User.Username() != p.database+"_"+Slot(c) {
		return nil, errors.New("slot mismatch")
	}
	return u, nil
}

// Parse the workload URL only after checking the trusted endpoint and
// permitted options. An operator session can have different TLS or role settings.
func (p *Postgres) appConfig(c NewCredential) (*pgx.ConnConfig, error) {
	if _, err := p.appURL(c); err != nil {
		return nil, err
	}
	cfg, err := pgx.ParseConfig(string(c["url"]))
	if err != nil || cfg.Host != p.config.Host || cfg.Port != p.config.Port ||
		cfg.Database != p.database || cfg.User != string(c["username"]) || cfg.Password != string(c["password"]) {
		return nil, errors.New("invalid workload connection settings")
	}
	return cfg, nil
}

func (p *Postgres) Candidate(old NewCredential) (NewCredential, error) {
	u, e := p.appURL(old)
	if e != nil {
		return nil, e
	}
	next, e := Candidate(old)
	if e != nil {
		return nil, e
	}
	name := p.other(old)
	u.User = url.UserPassword(name, string(next["password"]))
	next["url"], next["username"] = []byte(u.String()), []byte(name)
	return next, nil
}
func (p *Postgres) other(c NewCredential) string {
	if Slot(c) == "a" {
		return p.database + "_b"
	}
	return p.database + "_a"
}

func (p *Postgres) Prepare(ctx context.Context) (NewCredential, error) {
	if p.Deleting {
		return nil, RequestDeleting{}
	}
	cfg, err := p.appConfig(p.Next)
	if err != nil {
		return nil, err
	}
	if err := verifyLogin(ctx, cfg); err != nil {
		// A timeout or an unexpected session is not evidence of an inactive
		// role. Leave the database untouched and retry on those failures.
		if !errors.Is(err, LoginRejected{}) {
			return nil, err
		}
		if err := p.alter(ctx, p.Next, true); err != nil {
			return nil, err
		}
	}
	return p.Next, nil
}

func (p *Postgres) Verify(ctx context.Context, c NewCredential) error {
	cfg, err := p.appConfig(c)
	if err != nil {
		return err
	}
	return verifyLogin(ctx, cfg)
}

func verifyLogin(ctx context.Context, cfg *pgx.ConnConfig) error {
	return connect(ctx, cfg, func(ctx context.Context, conn *pgx.Conn) error {
		var role, database string
		err := conn.QueryRow(ctx, "SELECT session_user::text, current_database()::text").Scan(&role, &database)
		if err != nil || role != cfg.User || database != cfg.Database {
			return errors.New("unexpected database session")
		}
		return nil
	})
}

func connect(ctx context.Context, cfg *pgx.ConnConfig, fn func(context.Context, *pgx.Conn) error) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && (pg.Code == "28P01" || pg.Code == "28000") {
			return LoginRejected{}
		}
		return errors.New("database connection unavailable")
	}
	defer func() { _ = conn.Close(ctx) }()
	if fn(ctx, conn) != nil {
		return errors.New("database operation failed")
	}
	return nil
}

func (p *Postgres) Revoke(ctx context.Context, c NewCredential) error {
	if _, err := p.appURL(c); err != nil {
		return err
	}
	return p.alter(ctx, c, false)
}

// Supply sensitive values as bound parameters, never as client SQL text.
// A retry of revocation skips a role that already has NOLOGIN.
func (p *Postgres) alter(ctx context.Context, c NewCredential, enable bool) error {
	pw := c["password"]
	if !enable {
		var err error
		pw, err = password()
		if err != nil {
			return err
		}
	}
	return connect(ctx, p.config, func(ctx context.Context, conn *pgx.Conn) error {
		return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "SELECT set_config('rotation.role', $1, true), set_config('rotation.value', $2, true), set_config('rotation.enabled', $3, true)", string(c["username"]), string(pw), strconv.FormatBool(enable))
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `DO $rotate$
DECLARE target text := current_setting('rotation.role');
        enabled boolean := current_setting('rotation.enabled')::boolean;
        active boolean;
BEGIN
 SELECT rolcanlogin INTO STRICT active FROM pg_catalog.pg_roles WHERE rolname = target;
 IF enabled OR active THEN
  EXECUTE format('ALTER ROLE %I %s PASSWORD %L VALID UNTIL %L', target,
    CASE WHEN enabled THEN 'LOGIN' ELSE 'NOLOGIN' END,
    current_setting('rotation.value'), 'infinity');
 END IF;
 SELECT rolcanlogin INTO STRICT active FROM pg_catalog.pg_roles WHERE rolname = target;
 IF active IS DISTINCT FROM enabled THEN
  RAISE EXCEPTION 'role login state did not converge';
 END IF;
END; $rotate$`)
			return err
		})
	})
}

func (p *Postgres) Sessions(ctx context.Context, current NewCredential) (string, int, error) {
	name := p.other(current)
	var count int
	err := connect(ctx, p.config, func(ctx context.Context, conn *pgx.Conn) error {
		var hidden bool
		err := conn.QueryRow(ctx, `SELECT count(*) FILTER (WHERE backend_type = 'client backend'),
			count(*) FILTER (WHERE backend_type IS NULL) > 0
			FROM pg_catalog.pg_stat_activity WHERE datname = current_database() AND usename = $1`, name).Scan(&count, &hidden)
		if err != nil || hidden {
			return errors.New("cannot determine client session count")
		}
		return nil
	})
	return name, count, err
}
