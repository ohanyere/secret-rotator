package provider

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"maps"
)

func Candidate(old NewCredential) (NewCredential, error) {
	if len(old["password"]) == 0 {
		return nil, errors.New("missing password key")
	}
	p, err := password()
	if err != nil {
		return nil, err
	}
	next := maps.Clone(old)
	next["password"] = p
	return next, nil
}

// Random changes only the password key. Reuse the staged entropy on retries.
type Random struct{ Publication }

func (r Random) Prepare(ctx context.Context) (NewCredential, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(string(r.Next["password"]))
	expected := maps.Clone(r.Old)
	if err != nil || len(raw) != 32 || len(expected["password"]) == 0 || bytes.Equal(expected["password"], r.Next["password"]) {
		return nil, errors.New("invalid staged password")
	}
	expected["password"] = r.Next["password"]
	if !maps.EqualFunc(expected, r.Next, bytes.Equal) {
		return nil, errors.New("unexpected change to Secret data")
	}
	return expected, nil
}

func (r Random) Verify(ctx context.Context, c NewCredential) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(c["password"]) == 0 || (!maps.EqualFunc(c, r.Old, bytes.Equal) && !maps.EqualFunc(c, r.Next, bytes.Equal)) {
		return errors.New("credential outside staged pair")
	}
	return nil
}

// The Secret is the only credential store for random mode. Confirm that the
// other member of the pair is live before releasing the recovery material.
func (r Random) Revoke(ctx context.Context, retired NewCredential) error {
	live, err := r.current(ctx)
	if err != nil {
		return err
	}
	if maps.EqualFunc(retired, r.Old, bytes.Equal) && maps.EqualFunc(live, r.Next, bytes.Equal) ||
		maps.EqualFunc(retired, r.Next, bytes.Equal) && maps.EqualFunc(live, r.Old, bytes.Equal) {
		return nil
	}
	return errors.New("cannot confirm random credential retirement")
}
