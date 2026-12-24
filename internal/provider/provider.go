// Package provider builds replayable operations from a durable credential pair.
package provider

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"maps"
)

type NewCredential map[string][]byte

// LoginRejected distinguishes an explicit server rejection from an outage.
type LoginRejected struct{}

func (LoginRejected) Error() string { return "database login rejected" }

// A Rotator is bound to a single persisted candidate and rotation ID.
type Rotator interface {
	Prepare(context.Context) (NewCredential, error)
	Verify(context.Context, NewCredential) error
	Activate(context.Context) error
	Revoke(context.Context, NewCredential) error
}

// Publication binds a durable pair to the controller's UID-checked read and
// resource-version-checked update. Both providers switch consumers this way.
type Publication struct {
	Old, Next NewCredential
	Read      func(context.Context) (NewCredential, error)
	Update    func(context.Context, NewCredential) error
}

func (p Publication) current(ctx context.Context) (NewCredential, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.Read == nil || len(p.Old["password"]) == 0 || len(p.Next["password"]) == 0 ||
		bytes.Equal(p.Old["password"], p.Next["password"]) {
		return nil, errors.New("incomplete credential publication")
	}
	data, err := p.Read(ctx)
	if err != nil {
		return nil, errors.New("cannot read published credential")
	}
	return data, nil
}

func (p Publication) Activate(ctx context.Context) error {
	live, err := p.current(ctx)
	if err != nil {
		return err
	}
	if maps.EqualFunc(live, p.Next, bytes.Equal) {
		return nil
	}
	if !maps.EqualFunc(live, p.Old, bytes.Equal) || p.Update == nil || p.Update(ctx, p.Next) != nil {
		return errors.New("cannot publish staged credential")
	}
	live, err = p.current(ctx)
	if err != nil || !maps.EqualFunc(live, p.Next, bytes.Equal) {
		return errors.New("cannot confirm credential publication")
	}
	return nil
}

// PrepareVerified allows publication only for the candidate saved before any
// provider side effects. Keep provider diagnostics out of status and Events.
func PrepareVerified(ctx context.Context, op Rotator, old, staged NewCredential) error {
	if len(old["password"]) == 0 || len(staged["password"]) == 0 || bytes.Equal(old["password"], staged["password"]) {
		return errors.New("missing or unchanged rotation password")
	}
	if op.Verify(ctx, old) != nil {
		return errors.New("current login unavailable")
	}
	candidate, err := op.Prepare(ctx)
	if err != nil || !maps.EqualFunc(candidate, staged, bytes.Equal) {
		return errors.New("candidate preparation failed")
	}
	if op.Verify(ctx, candidate) != nil {
		return errors.New("candidate login failed")
	}
	if op.Activate(ctx) != nil {
		return errors.New("candidate activation failed")
	}
	return ctx.Err()
}

func password() ([]byte, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return nil, errors.New("entropy unavailable")
	}
	return []byte(base64.RawURLEncoding.EncodeToString(b)), nil
}
