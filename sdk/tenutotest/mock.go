package tenutotest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/sdk/activity"
	"github.com/donutnomad/tenuto/sdk/apperror"
)

// OnActivity 返回 fn 对应 Activity 的替身，I、O 由编译器按 fn 检查。fn 要在 Options.Activities 里直接登记过：
// 多参数或只返回 error 的 Activity 登记的是生成的闭包，查不到，用 OnActivityType。
func (e *Env) OnActivity[I, O any](fn func(context.Context, I) (O, error)) *ActivityMock[I, O] {
	e.t.Helper()
	types := e.activities.TypesOf(fn)
	if len(types) != 1 {
		input := reflect.TypeFor[I]().String()
		if kind := reflect.TypeFor[I]().Kind(); kind != reflect.Struct && kind != reflect.Pointer {
			// 单个非结构体参数登记的入参是生成的结构体。
			input = "<the generated ...Args struct>"
		}
		e.t.Fatalf("tenutotest: OnActivity found %d Activity Types registered for this function in Options.Activities %q; "+
			"name the type instead: env.OnActivityType[%s, %s](\"<activity type>\")",
			len(types), types, input, reflect.TypeFor[O]())
	}
	return e.OnActivityType[I, O](types[0])
}

// OnActivityType 返回 activityType 的替身。类型要么在 Options.Activities 里登记过，要么被某个 Workflow 引用；
// I、O 的结构要与它的契约兼容。同一类型重复调用返回同一个替身。
func (e *Env) OnActivityType[I, O any](activityType string) *ActivityMock[I, O] {
	e.t.Helper()
	e.mu.Lock()
	existing := e.mocks[activityType]
	e.mu.Unlock()
	if existing != nil {
		m, ok := existing.(*ActivityMock[I, O])
		if !ok {
			e.t.Fatalf("tenutotest: activity %q is already mocked as %T", activityType, existing)
		}
		return m
	}
	declared, ok := e.contract(activityType)
	if !ok {
		e.t.Fatalf("tenutotest: unknown activity %q: no Workflow in Options.Workflows calls it and Options.Activities does not register it", activityType)
	}
	m := &ActivityMock[I, O]{}
	// 借登记的编解码：替身与真实 Activity 对自定义编码、大整数与错误的处理必须一致。
	encoded := activity.NewRegistry()
	if err := activity.RegisterActivity(encoded, activityType, m.execute); err != nil {
		e.t.Fatalf("tenutotest: %v", err)
	}
	for _, mismatch := range protocol.CompareActivityContracts(declared, encoded.Contracts()) {
		e.t.Fatalf("tenutotest: activity %q: the %s type of this mock does not match the Activity %v", activityType, mismatch.Field, mismatch.Issues)
	}
	m.encoded, _ = encoded.Get(activityType)
	e.mu.Lock()
	defer e.mu.Unlock()
	e.mocks[activityType] = m
	return m
}

// contract 返回 activityType 的契约：登记了实现的以实现为准，否则取 Program 引用。
func (e *Env) contract(activityType string) (activity.Contract, bool) {
	for _, contract := range e.activities.Contracts() {
		if contract.Type == activityType {
			return contract, true
		}
	}
	ref, ok := e.refs[activityType]
	return activity.Contract{Type: activityType, Input: ref.Input, Output: ref.Output}, ok
}

// dispatch 是登记给 Worker 的实现：有替身用替身，否则用用户登记的实现。
func (e *Env) dispatch(activityType string) protocol.ActivityFunc {
	execute := e.implementation(activityType)
	return func(ctx context.Context, input map[string]any) (map[string]any, error) {
		out, err := execute(ctx, input)
		if attempt := activity.GetInfo(ctx).Attempt; err != nil && int(attempt) >= e.options.MaxActivityAttempts {
			e.fail("attempts "+activityType, "activity %q failed %d attempts in a row, last error: %v; end the retries with apperror.NewNonRetryable "+
				"or RetryPolicy.MaxAttempts, or raise Options.MaxActivityAttempts", activityType, attempt, err)
		}
		return out, err
	}
}

// implementation 返回一次执行要做的事。
func (e *Env) implementation(activityType string) protocol.ActivityFunc {
	return func(ctx context.Context, input map[string]any) (map[string]any, error) {
		e.mu.Lock()
		m := e.mocks[activityType]
		e.mu.Unlock()
		e.guard.beat()
		var actual protocol.ActivityFunc
		if registered, err := e.activities.Get(activityType); err == nil {
			actual = func(ctx context.Context, input map[string]any) (map[string]any, error) {
				e.guard.ran(activityType)
				return registered(ctx, input)
			}
		}
		if m != nil {
			out, err := m.invoke(ctx, input, actual)
			if errors.Is(err, errUsedUp) {
				e.fail("activity "+activityType, "the ReturnOnce results of activity %q are used up at attempt %d: add Return or Do",
					activityType, activity.GetInfo(ctx).Attempt)
				return nil, apperror.NewNonRetryable("the ReturnOnce results of activity "+activityType+" are used up", "tenutotest.Unmocked", nil)
			}
			return out, err
		}
		if actual != nil {
			return actual(ctx, input)
		}
		e.fail("activity "+activityType, "activity %q is neither registered in Options.Activities nor mocked with OnActivity / OnActivityType", activityType)
		return nil, apperror.NewNonRetryable("activity "+activityType+" has no implementation in this test", "tenutotest.Unmocked", nil)
	}
}

// mock 是 ActivityMock 去掉类型参数的部分。
type mock interface {
	invoke(ctx context.Context, input map[string]any, actual protocol.ActivityFunc) (map[string]any, error)
	replaces() bool
}

// ActivityMock 是一个 Activity 的替身。没有用 Return、ReturnOnce 或 Do 给出结果时执行真实实现，只记录输入与
// 延时。方法可以在任何时候调用，对之后开始的执行生效。
type ActivityMock[I, O any] struct {
	encoded protocol.ActivityFunc

	mu   sync.Mutex
	once []func(context.Context, I) (O, error)
	// limited 表示用过 ReturnOnce：once 用完又没有 always 时不能落到真实实现上。
	limited bool
	always  func(context.Context, I) (O, error)
	delay   time.Duration
	inputs  []I
}

// Return 让每次执行返回 out 与 err。err 按真实 Activity 的规则传给 Workflow，包括 apperror 的类型与不重试标记。
func (m *ActivityMock[I, O]) Return(out O, err error) *ActivityMock[I, O] {
	return m.Do(func(context.Context, I) (O, error) { return out, err })
}

// ReturnOnce 让一次执行返回 out 与 err；多次调用按顺序各用一次（重试也算一次执行），用完后回到 Return 或 Do，
// 两者都没有时测试失败。
func (m *ActivityMock[I, O]) ReturnOnce(out O, err error) *ActivityMock[I, O] {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.once = append(m.once, func(context.Context, I) (O, error) { return out, err })
	m.limited = true
	return m
}

// Do 让每次执行调用 fn。并行的 Activity 会并发调用它。
func (m *ActivityMock[I, O]) Do(fn func(context.Context, I) (O, error)) *ActivityMock[I, O] {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.always = fn
	return m
}

// After 让每次执行先花 d（测试里的时间）。超过 StartToCloseTimeout 时 Server 判超时，与真实 Activity 相同。
func (m *ActivityMock[I, O]) After(d time.Duration) *ActivityMock[I, O] {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.delay = d
	return m
}

// Inputs 返回每次执行收到的输入，含重试，按开始顺序。
func (m *ActivityMock[I, O]) Inputs() []I {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.inputs)
}

// replaces 报告替身给过结果，真实实现不再执行。
func (m *ActivityMock[I, O]) replaces() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.always != nil || m.limited
}

// errActual 让 execute 告诉 invoke：这次执行交给真实实现；errUsedUp 表示 ReturnOnce 的结果用完了。
var (
	errActual = errors.New("tenutotest: run the registered activity")
	errUsedUp = errors.New("tenutotest: the ReturnOnce results are used up")
)

func (m *ActivityMock[I, O]) execute(ctx context.Context, in I) (out O, err error) {
	m.mu.Lock()
	m.inputs = append(m.inputs, in)
	result, delay, limited := m.always, m.delay, m.limited
	if len(m.once) > 0 {
		result, m.once = m.once[0], m.once[1:]
	}
	m.mu.Unlock()
	if result == nil && limited {
		return out, errUsedUp
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return out, ctx.Err()
		}
	}
	if result == nil {
		return out, errActual
	}
	return result(ctx, in)
}

func (m *ActivityMock[I, O]) invoke(ctx context.Context, input map[string]any, actual protocol.ActivityFunc) (map[string]any, error) {
	out, err := m.encoded(ctx, input)
	if !errors.Is(err, errActual) {
		return out, err
	}
	if actual == nil {
		return nil, apperror.NewNonRetryable(fmt.Sprintf("mock of %s has no Return or Do and there is no registered activity",
			activity.GetInfo(ctx).ActivityType), "tenutotest.Unmocked", nil)
	}
	return actual(ctx, input)
}
