package provider

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestRandomReplay(t *testing.T) {
	old := NewCredential{"password": []byte(rand.Text()), "extra": []byte("unchanged")}
	next, err := Candidate(old)
	if err != nil {
		t.Fatal("candidate failed")
	}
	raw, err := json.Marshal(next)
	if err != nil {
		t.Fatal("encode candidate")
	}
	live := old
	writes := 0
	for range 2 {
		p := Random{Publication: Publication{
			Old:  old,
			Read: func(context.Context) (NewCredential, error) { return live, nil },
			Update: func(_ context.Context, c NewCredential) error {
				writes++
				live = c
				return nil
			},
		}}
		if json.Unmarshal(raw, &p.Next) != nil || PrepareVerified(t.Context(), p, old, next) != nil {
			t.Fatal("could not replay staged credential")
		}
		if writes != 1 || !bytes.Equal(live["password"], next["password"]) || bytes.Equal(p.Next["password"], old["password"]) ||
			string(p.Next["extra"]) != "unchanged" || p.Revoke(t.Context(), old) != nil || p.Verify(t.Context(), p.Next) != nil {
			t.Fatal("invalid replay")
		}
	}
	if _, err = Candidate(nil); err == nil {
		t.Fatal("missing key accepted")
	}
}

// Inject errors containing a real per-test value so a forwarded diagnostic
// would be caught before it reaches controller-runtime logging.
type probe struct {
	Random
	failAt string
	calls  []string
}

func (p *probe) call(operation string) error {
	p.calls = append(p.calls, operation)
	if p.failAt == "rejected" && operation == "new" {
		return LoginRejected{}
	}
	if operation == p.failAt {
		return errors.New(string(p.Next["password"]))
	}
	return nil
}
func (p *probe) Verify(_ context.Context, c NewCredential) error {
	if bytes.Equal(c["password"], p.Next["password"]) {
		return p.call("new")
	}
	return p.call("old")
}
func (p *probe) Prepare(context.Context) (NewCredential, error) {
	if p.failAt == "drift" {
		other, err := Candidate(p.Next)
		return other, err
	}
	return p.Next, p.call("prepare")
}
func (p *probe) Activate(context.Context) error { return p.call("activate") }

func TestPrepareVerified(t *testing.T) {
	old := NewCredential{"password": []byte(rand.Text())}
	next, err := Candidate(old)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, failAt, want string }{
		{"old-offline", "old", "old"},
		{"missing-password", "missing", ""},
		{"unchanged-password", "unchanged", ""},
		{"prepare-offline", "prepare", "old prepare"},
		{"wrong-candidate", "drift", "old"},
		{"invalid-login", "new", "old prepare new"},
		{"rejected-before-publication", "rejected", "old prepare new"},
		{"activation-failure", "activate", "old prepare new activate"},
		{"success", "", "old prepare new activate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &probe{Random: Random{Publication: Publication{Old: old, Next: next}}, failAt: tc.failAt}
			staged := next
			switch tc.failAt {
			case "missing":
				staged = NewCredential{}
			case "unchanged":
				staged = old
			}
			err := PrepareVerified(t.Context(), p, old, staged)
			if (err != nil) != (tc.failAt != "") || strings.Join(p.calls, " ") != tc.want {
				t.Fatal("unexpected preparation sequence")
			}
			if err != nil && strings.Contains(err.Error(), string(next["password"])) {
				t.Fatal("sensitive provider error escaped")
			}
		})
	}
}

func TestPublication(t *testing.T) {
	old := NewCredential{"password": []byte(rand.Text()), "extra": []byte("keep")}
	next, err := Candidate(old)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"conflict", "lost-reply", "ignored-write", "read-failed", "replaced", "rollback", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			live := old
			if mode == "replaced" {
				live = NewCredential{"password": []byte(rand.Text())}
			}
			writes := 0
			diagnostic := errors.New(string(next["password"]))
			r := Random{Publication: Publication{
				Old: old, Next: next,
				Read: func(context.Context) (NewCredential, error) {
					if mode == "read-failed" {
						return nil, diagnostic
					}
					return live, nil
				},
				Update: func(_ context.Context, c NewCredential) error {
					writes++
					if mode == "conflict" {
						return diagnostic
					}
					if mode != "ignored-write" {
						live = c
					}
					if mode == "lost-reply" {
						return diagnostic
					}
					return nil
				},
			}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "cancelled" {
				cancel()
			}
			if r.Revoke(ctx, old) == nil {
				t.Fatal("revoked live or unconfirmed password")
			}
			if mode == "rollback" {
				if r.Revoke(ctx, next) != nil || r.Revoke(ctx, next) != nil || writes != 0 {
					t.Fatal("failed rollback confirmation")
				}
				return
			}
			if err := r.Activate(ctx); err == nil || strings.Contains(err.Error(), diagnostic.Error()) {
				t.Fatal("false activation or leaked diagnostic")
			}
			switch mode {
			case "lost-reply":
				if r.Activate(ctx) != nil || writes != 1 || r.Revoke(ctx, old) != nil {
					t.Fatal("duplicated or lost committed publication")
				}
			case "conflict", "ignored-write":
				if writes != 1 || r.Revoke(ctx, old) == nil {
					t.Fatal("uncommitted publication treated as active")
				}
			default:
				if writes != 0 {
					t.Fatal("unsafe credential write")
				}
			}
		})
	}
}

func TestRandomValidation(t *testing.T) {
	old := NewCredential{"password": []byte(rand.Text()), "other": []byte("retain")}
	next, err := Candidate(old)
	if err != nil {
		t.Fatal(err)
	}
	r := Random{Publication: Publication{Old: old, Next: next}}
	if r.Activate(t.Context()) == nil || r.Revoke(t.Context(), old) == nil {
		t.Fatal("unbound operations succeeded")
	}
	next["other"] = []byte("changed")
	if _, err = r.Prepare(t.Context()); err == nil {
		t.Fatal("unrelated data changed")
	}
	next["other"] = old["other"]
	next["password"] = []byte("short")
	if _, err = r.Prepare(t.Context()); err == nil {
		t.Fatal("invalid candidate accepted")
	}
	if r.Verify(t.Context(), NewCredential{"password": []byte(rand.Text())}) == nil {
		t.Fatal("unknown credential accepted")
	}
}
