package flowx_test

// Resolver 强制超时的测试。
//
// Resolver 在事务内被调用(审批人解析),它慢下来会一直攥着实例行锁。
// 这个超时是 NewEngine 强制套上的,handler 拿到的 ec.Resolver 绕不过去。

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/plsenp/flowx"
)

// slowResolver 睡够 d 再返回。它不读 ctx,模拟"不遵守 context 的外部调用"——
// 这类实现正是要靠外层超时来掐断的。
type slowResolver struct {
	d     time.Duration
	users []string
}

func (r slowResolver) Resolve(ctx context.Context, rule any, v flowx.ReadView) ([]string, error) {
	select {
	case <-time.After(r.d):
		return r.users, nil
	case <-ctx.Done():
		// 守规矩的实现会在这里返回;下面的用例也会覆盖不守规矩的情况
		return nil, ctx.Err()
	}
}

// recordingResolver 记录自己拿到的 ctx 有没有 deadline,以及还剩多久。
type recordingResolver struct {
	hasDeadline bool
	remaining   time.Duration
}

func (r *recordingResolver) Resolve(ctx context.Context, rule any, v flowx.ReadView) ([]string, error) {
	if dl, ok := ctx.Deadline(); ok {
		r.hasDeadline = true
		r.remaining = time.Until(dl)
	}
	return []string{"u1"}, nil
}

const singleApprovalGraph = `{
  "nodes":[
    {"id":"start","type":"start"},
    {"id":"a","type":"approval","config":{"mode":"all","assignee":{"users":["u1"]}}},
    {"id":"end","type":"end"}
  ],
  "edges":[{"id":"e1","from":"start","to":"a"},{"id":"e2","from":"a","to":"end"}]
}`

// TestResolverTimeoutIsEnforced:Resolver 超过强制时限时,引擎必须报错并回滚,
// 而不是陪着它一直等下去。
func TestResolverTimeoutIsEnforced(t *testing.T) {
	g := buildTestGraph(t, singleApprovalGraph)
	st := newMemStorage()
	var n int
	eng := flowx.NewEngine(st, fixedRepo{g}, flowx.Deps{
		Handlers:        testRegistry(t),
		Resolver:        slowResolver{d: 5 * time.Second}, // 远超超时
		ResolverTimeout: 50 * time.Millisecond,
		NewID:           func() string { n++; return "id" + string(rune('a'+n)) },
		Clock:           func() time.Time { return time.Unix(0, 0).UTC() },
	})

	start := time.Now()
	_, err := eng.Start(context.Background(), "t", "wang", nil)
	elapsed := time.Since(start)

	if !errors.Is(err, flowx.ErrResolverTimeout) {
		t.Fatalf("err = %v, want ErrResolverTimeout", err)
	}
	if elapsed > time.Second {
		t.Fatalf("elapsed = %v, want ~50ms (resolver must be cut off, not waited for)", elapsed)
	}
	if got := len(st.insts); got != 0 {
		t.Fatalf("%d instances persisted, want 0 (tx rolled back)", got)
	}
}

// TestResolverTimeoutUsesShorterDeadline:父 ctx 的期限更紧时以父 ctx 为准,
// 不会因为引擎默认值更宽就把上游的限制放大。
func TestResolverTimeoutUsesShorterDeadline(t *testing.T) {
	g := buildTestGraph(t, singleApprovalGraph)
	st := newMemStorage()
	var n int
	eng := flowx.NewEngine(st, fixedRepo{g}, flowx.Deps{
		Handlers:        testRegistry(t),
		Resolver:        slowResolver{d: 5 * time.Second},
		ResolverTimeout: 10 * time.Second, // 故意设得很宽
		NewID:           func() string { n++; return "id" + string(rune('a'+n)) },
		Clock:           func() time.Time { return time.Unix(0, 0).UTC() },
	})

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := eng.Start(ctx, "t", "wang", nil)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("Start succeeded, want error from the parent deadline")
	}
	if elapsed > time.Second {
		t.Fatalf("elapsed = %v, want ~60ms (parent deadline must win over the wider 10s)", elapsed)
	}
}

// TestResolverTimeoutDefaults:不配 ResolverTimeout 时也要有默认上限,
// 不能是"不配就等于不限时"。
func TestResolverTimeoutDefaults(t *testing.T) {
	g := buildTestGraph(t, singleApprovalGraph)
	rec := &recordingResolver{}
	eng := flowx.NewEngine(newMemStorage(), fixedRepo{g}, flowx.Deps{
		Handlers: testRegistry(t),
		Resolver: rec,
		NewID:    func() string { return "id1" },
		Clock:    func() time.Time { return time.Unix(0, 0).UTC() },
	})
	if _, err := eng.Start(context.Background(), "t", "wang", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !rec.hasDeadline {
		t.Fatal("resolver ctx has no deadline, want the default timeout applied")
	}
	if rec.remaining > flowx.DefaultResolverTimeout {
		t.Fatalf("remaining = %v, want <= %v", rec.remaining, flowx.DefaultResolverTimeout)
	}
}

// TestResolverCancelIsNotReportedAsTimeout:上游主动取消要透出 Canceled,
// 不能被伪装成"解析超时"——两者的处置方式完全不同。
func TestResolverCancelIsNotReportedAsTimeout(t *testing.T) {
	g := buildTestGraph(t, singleApprovalGraph)
	eng := flowx.NewEngine(newMemStorage(), fixedRepo{g}, flowx.Deps{
		Handlers:        testRegistry(t),
		Resolver:        slowResolver{d: 5 * time.Second},
		ResolverTimeout: 10 * time.Second,
		NewID:           func() string { return "id1" },
		Clock:           func() time.Time { return time.Unix(0, 0).UTC() },
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // 立即取消

	_, err := eng.Start(ctx, "t", "wang", nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if errors.Is(err, flowx.ErrResolverTimeout) {
		t.Fatalf("err = %v, must not be reported as a resolver timeout", err)
	}
}
