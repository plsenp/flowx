package flowx

import (
	"context"
	"errors"
	"fmt"
)

// GraphRepo 提供流程定义。已发布版本不可变,实现应当永久缓存 Get 的结果;
// 只有 Latest 需要短 TTL 或在发布时刷新。
type GraphRepo interface {
	Get(ctx context.Context, key string, version int) (*Graph, error)
	Latest(ctx context.Context, key string) (*Graph, error)
}

type Tx interface {
	LoadForUpdate(ctx context.Context, instID string) (*Snapshot, error)
	Flush(ctx context.Context, cs ChangeSet) error
}

// Storage 是 Engine 依赖的存储接口,便于用 fake 测试 Engine。
type Storage interface {
	Tx(ctx context.Context, fn func(Tx) error) error
	// InstanceOfTask 在事务外按 task id 定位实例,只用于决定该锁哪个实例,
	// 不参与状态判断(真正的校验在事务内的 Run 里)。
	InstanceOfTask(ctx context.Context, taskID string) (string, error)
	// InstanceDef 返回实例绑定的流程定义。def_key / def_version 创建后永不改变,
	// 所以可以在事务外读取,先把 Graph 准备好再开事务。
	InstanceDef(ctx context.Context, instID string) (defKey string, version int, err error)
}

// maxConflictRetries 是版本冲突/死锁时整体重试的次数。
const maxConflictRetries = 2

// Engine 是长期存活、无状态的外壳:负责事务、行锁、重试、落库。
// 并发安全,可被多个 goroutine 共用。推进逻辑全部在 Run 里。
type Engine struct {
	store  Storage
	graphs GraphRepo
	deps   Deps
}

func NewEngine(store Storage, graphs GraphRepo, deps Deps) *Engine {
	// 强制给 Resolver 套上超时:它在事务内被调用,慢下来会攥着行锁不放。
	// deps 是值拷贝,这里替换不影响调用方持有的 Deps。
	deps.Resolver = newResolverWithTimeout(deps.Resolver, deps.ResolverTimeout)
	return &Engine{store: store, graphs: graphs, deps: deps}
}

// StartOption 调整 Start 的行为。用变参而不是改签名:既有调用方一行都不用动。
type StartOption func(*startOptions)

type startOptions struct{ bizKey string }

// WithBizKey 把实例绑定到一张业务单据(如请假单号)。
//
// biz_key 创建后不可改:它是"这条流程对应哪张单据"的绑定,
// 改了等于让按单据反查的查询指向别处。不传则存空串。
func WithBizKey(bizKey string) StartOption {
	return func(o *startOptions) { o.bizKey = bizKey }
}

// Start 发起流程,绑定当前最新版本,返回实例 ID。
func (e *Engine) Start(ctx context.Context, defKey, starter string, vars map[string]any, opts ...StartOption) (string, error) {
	var o startOptions
	for _, opt := range opts {
		opt(&o)
	}
	g, err := e.graphs.Latest(ctx, defKey)
	if err != nil {
		return "", err
	}
	id := e.deps.NewID()
	err = e.store.Tx(ctx, func(tx Tx) error {
		snap := &Snapshot{
			ID: id, DefKey: g.Key, DefVersion: g.Version,
			Starter: starter, BizKey: o.bizKey,
			Status: StatusRunning, New: true,
		}
		r := newRun(g, newView(snap), e.deps)
		if err := r.start(ctx, starter, vars); err != nil {
			return err
		}
		return e.commit(ctx, tx, r)
	})
	return id, err
}

// CompleteTask 完成一条待办。
func (e *Engine) CompleteTask(ctx context.Context, taskID, user string, act Action, comment string) error {
	instID, err := e.store.InstanceOfTask(ctx, taskID)
	if err != nil {
		return err
	}
	return e.do(ctx, instID, func(r *run) error {
		return r.completeTask(ctx, taskID, user, act, comment)
	})
}

func (e *Engine) Approve(ctx context.Context, taskID, user, comment string) error {
	return e.CompleteTask(ctx, taskID, user, ActionApprove, comment)
}

func (e *Engine) Reject(ctx context.Context, taskID, user, comment string) error {
	return e.CompleteTask(ctx, taskID, user, ActionReject, comment)
}

// Withdraw 撤回:仅发起人可操作。
func (e *Engine) Withdraw(ctx context.Context, instID, user string) error {
	return e.do(ctx, instID, func(r *run) error {
		return r.withdraw(user)
	})
}

// Transfer 转交:仅当前审批人可把自己的一条 pending 待办转给他人。
// 转交不推进流程,只是把待办的归属换人(旧待办作废、另起一条新的)。
func (e *Engine) Transfer(ctx context.Context, taskID, operator, toUser, comment string) error {
	instID, err := e.store.InstanceOfTask(ctx, taskID)
	if err != nil {
		return err
	}
	return e.do(ctx, instID, func(r *run) error {
		return r.transfer(taskID, operator, toUser, comment)
	})
}

// Countersign 加签:仅当前审批人可对自己的 pending 待办加签,目标由 rule 经
// ApproverResolver 解析。before=true 为前加签(加签人先审),false 为后加签。
// 只有会签(all)策略的审批节点允许(由 handler 通过 CountersignPolicy 上报)。
// 加签不推进流程,只增派待办并建立父子门控。
func (e *Engine) Countersign(ctx context.Context, taskID, operator string, rule any, before bool, comment string) error {
	instID, err := e.store.InstanceOfTask(ctx, taskID)
	if err != nil {
		return err
	}
	return e.do(ctx, instID, func(r *run) error {
		return r.countersign(ctx, taskID, operator, rule, before, comment)
	})
}

// do 对一个实例执行一次操作,版本冲突或死锁时整体重试。
// fn 只做纯内存推进、事务回滚后无副作用,所以重试是安全的。
//
// Graph 在开事务之前加载。如果在事务里加载,缓存未命中时会占用第二个连接;
// 连接池被事务占满时,所有事务都在等第二个连接,会造成连接池死锁。
// 实例绑定的 def_key / def_version 创建后不变,所以在事务外读取是安全的。
func (e *Engine) do(ctx context.Context, instID string, fn func(*run) error) error {
	key, ver, err := e.store.InstanceDef(ctx, instID)
	if err != nil {
		return err
	}
	g, err := e.graphs.Get(ctx, key, ver)
	if err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		err := e.once(ctx, g, instID, fn)
		if errors.Is(err, ErrConflict) && attempt < maxConflictRetries {
			continue
		}
		return err
	}
}

func (e *Engine) once(ctx context.Context, g *Graph, instID string, fn func(*run) error) error {
	return e.store.Tx(ctx, func(tx Tx) error {
		snap, err := tx.LoadForUpdate(ctx, instID) // 行锁:同一实例的操作在这里排队
		if err != nil {
			return err
		}
		if snap.DefKey != g.Key || snap.DefVersion != g.Version {
			return fmt.Errorf("%w: instance %s bound to %s@%d, loaded graph is %s@%d",
				ErrInvariant, instID, snap.DefKey, snap.DefVersion, g.Key, g.Version)
		}
		r := newRun(g, newView(snap), e.deps)
		if err := fn(r); err != nil {
			return err
		}
		return e.commit(ctx, tx, r)
	})
}

func (e *Engine) commit(ctx context.Context, tx Tx, r *run) error {
	if err := r.check(); err != nil {
		return err
	}
	return tx.Flush(ctx, r.Changes())
}
