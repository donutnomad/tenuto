// Package svc 是多参数与只返回 error 的 Activity 契约。
package svc

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/donutnomad/tenuto/compiler/sdkgen/testdata/multiparams/kinds"
)

type UpdateCmd struct {
	Note string `json:"note"`
}

type Out struct {
	Note string `json:"note"`
}

type Kind string

// UseCase 记录它的 Activity 收到的参数。
type UseCase struct {
	mu    sync.Mutex
	calls []string
}

func (u *UseCase) Record(format string, args ...any) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.calls = append(u.calls, fmt.Sprintf(format, args...))
}

func (u *UseCase) Calls() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.calls...)
}

// @Activity(type="multi.complete-update",queue="multi")
func (u *UseCase) CompleteUpdate(_ context.Context, cmd UpdateCmd, approved bool) error {
	u.Record("complete %s %v", cmd.Note, approved)
	if !approved {
		return errors.New("not approved: " + cmd.Note)
	}
	return nil
}

// @Activity(type="multi.save",queue="multi")
func (u *UseCase) Save(_ context.Context, cmd UpdateCmd) error {
	u.Record("save %s", cmd.Note)
	return nil
}

// @Activity(type="multi.ping",queue="multi")
func Ping(context.Context) error { return nil }

// @Activity(type="multi.revert",queue="multi")
func Revert(_ context.Context, businessID kinds.ID, id int64, cause string) (Out, error) {
	return Out{Note: fmt.Sprintf("%s/%d/%s", businessID, id, cause)}, nil
}

// @Activity(type="multi.load",queue="multi")
func Load(_ context.Context, id kinds.ID) (Out, error) { return Out{Note: "load " + string(id)}, nil }

// @Activity(type="multi.clash",queue="multi")
func Clash(_ context.Context, kinds kinds.ID, err string, out int64, opts []string, workflow bool) (Out, error) {
	return Out{Note: fmt.Sprint(kinds, " ", err, " ", out, " ", opts, " ", workflow)}, nil
}

// @RemoteActivity(type="multi.notify",queue="multi")
type Notify func(ctx context.Context, kind Kind, tags kinds.Tags) error
