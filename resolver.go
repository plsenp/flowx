package flowx

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ═══════════════════════════ Resolver 的强制超时 ═══════════════════════════
//
// Resolver 是外部查询(组织架构 RPC),而它在事务内被调用:
// 它慢下来会一直攥着实例行的行锁,把连接池拖垮(见 issues.md)。
//
// 超时不能指望每个 handler 自己记得设——漏一个就足以拖垮整池。
// 所以由 NewEngine 在构造时给 Resolver 套上超时,handler 通过 ec.Resolver
// 拿到的永远是包装后的版本,绕不过去。

type timeoutResolver struct {
	inner   ApproverResolver
	timeout time.Duration
}

// newResolverWithTimeout 包装 r,使其每次 Resolve 都受时限约束。
// r 为 nil 时返回 nil(没有 Resolver 的流程不需要包装);d <= 0 时用默认值。
func newResolverWithTimeout(r ApproverResolver, d time.Duration) ApproverResolver {
	if r == nil {
		return nil
	}
	if d <= 0 {
		d = DefaultResolverTimeout
	}
	return timeoutResolver{inner: r, timeout: d}
}

// Resolve 在 min(父 ctx 的 deadline, t.timeout) 内完成。
//
// context.WithTimeout 的截止时间不会晚于父 ctx 已有的 deadline,
// 所以"取较小者"是标准库自带的语义,不需要自己比较。
func (t timeoutResolver) Resolve(ctx context.Context, rule any, v ReadView) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()

	people, err := t.inner.Resolve(ctx, rule, v)
	if err == nil {
		return people, nil
	}
	// 以 ctx 的状态为准,而不是 inner 返回的 error:
	// RPC 库常把自己的超时包装得认不出来,而调用方需要能区分
	// "外部系统慢(可重试/降级)"和"规则解析失败(重试没用)"。
	switch ctxErr := ctx.Err(); {
	case errors.Is(ctxErr, context.DeadlineExceeded):
		return nil, fmt.Errorf("%w: %w", ErrResolverTimeout, ctxErr)
	case ctxErr != nil: // 上游主动取消:原样透出,不要伪装成超时
		return nil, ctxErr
	}
	return nil, err
}
