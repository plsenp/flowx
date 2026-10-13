package flowx

import (
	"context"
	"fmt"
	"strings"
	"time"
)

const maxSteps = 500

// Run 是一次操作(发起/审批/撤回/超时)执行单元,用完即弃。
//
// 约束:
//   - 不碰数据库、不开事务、不持有 Engine/Store;外部能力只通过 deps 注入
//   - 不是并发安全的,绝不共享
//   - 同一快照 + 同一事件 => 同一份 Changes(时间、ID 全部来自注入)
//
// 引擎不识别任何具体的节点类型:对每个节点都调用 handler,执行它返回的 Effect 和 Flow。
//
// 约定:advance 队列里的 token "已定位在某个节点上,但还没有调用该节点的 Enter"。
// 不变量:一次 advance 结束时不存在 active token(见 check)。
type run struct {
	g       *Graph
	view    *InstanceView
	deps    Deps
	now     time.Time
	changes []any
	step    int
}

func newRun(g *Graph, view *InstanceView, deps Deps) *run {
	return &run{
		g:    g,
		view: view,
		deps: deps,
		now:  deps.Clock(),
	}
}

func (r *run) start(ctx context.Context, starter string, vars map[string]any) error {
	r.view.initInstance(starter, vars)
	tok := r.newToken(r.g.StartID, "")
	r.history(nil, r.g.Nodes[r.g.StartID], "start", starter, "")
	return r.advance(ctx, []*Token{tok})
}

func (r *run) completeTask(ctx context.Context, taskID, user string, act Action, comment string) error {
	switch act {
	case ActionApprove, ActionReject:
	default:
		return ErrInvalidAction
	}

	task := r.view.Task(taskID)
	switch {
	case task == nil:
		return ErrTaskNotFound
	case task.Status != TaskPending:
		return ErrTaskNotPending
	case task.Assignee != user:
		return ErrForbidden
	}
	tok := r.view.Token(task.TokenID)
	if tok == nil || tok.Status != TokWaiting {
		return ErrStaleToken
	}

	node, ok := r.g.Nodes[tok.NodeID]
	if !ok {
		return fmt.Errorf("workflow: node %q not in graph %q", tok.NodeID, r.g.Key)
	}

	h, ok := r.deps.Handlers.Get(node.Type)
	if !ok {
		return fmt.Errorf("workflow: no handler for node type %q", node.Type)
	}
	// 可选能力:只有会等待外部事件的节点才实现 Resumable。
	// 放在修改任何状态之前判断,失败时不留下半成品。
	rh, ok := h.(Resumable)
	if !ok {
		return fmt.Errorf("workflow: node type %q does not support resume (node %s)", node.Type, node.ID)
	}

	// ① 引擎先把 task 置为 done,handler 才能看到正确的快照
	task.Status, task.Action, task.Comment = TaskDone, act, comment
	r.saveTask(task)
	r.history(tok, node, string(act), user, comment)

	// ② handler 判断节点是否完成
	res, err := rh.Resume(ctx, r.ec(tok), node, TaskAction{
		TaskID: taskID, Action: act, Operator: user, Comment: comment,
	})
	if err != nil {
		return fmt.Errorf("complete %s: %w", node.ID, err)
	}
	if err := r.apply(tok, res.Effects); err != nil {
		return err
	}

	// ③ 节点完成 → 离开并继续推进;未完成 → token 原地等待
	next, err := r.after(tok, node, res)
	if err != nil {
		return err
	}
	return r.advance(ctx, next)
}

func (r *run) withdraw(user string) error {
	if r.view.Finished() {
		return ErrNotRunning
	}
	if r.view.Starter() != user {
		return ErrForbidden
	}
	r.history(nil, nil, "withdraw", user, "")
	r.terminate(StatusWithdrawn)
	return nil
}

// transfer 把一条待办转交给他人:原待办标记为 transferred(保留原 assignee 作为
// 审计痕迹),同一 token 下新建一条 pending 待办给目标人。
//
// 与 completeTask 的区别:转交不动 token、不调用 handler 的 Resume。
// 节点是否完成与"谁在办"无关,所以本次操作不推进流程。
// TaskStats 排除 transferred,旧任务作废、新任务计入,Pending/Total 净额不变,
// 会签/或签/票签的判定口径因此不受转交影响(见 InstanceView.TaskStats)。
func (r *run) transfer(taskID, operator, toUser, comment string) error {
	if r.view.Finished() {
		return ErrNotRunning
	}
	task := r.view.Task(taskID)
	switch {
	case task == nil:
		return ErrTaskNotFound
	case task.Status != TaskPending:
		return ErrTaskNotPending
	case task.Assignee != operator:
		return ErrForbidden
	}
	tok := r.view.Token(task.TokenID)
	if tok == nil || tok.Status != TokWaiting {
		return ErrStaleToken
	}
	node, ok := r.g.Nodes[task.NodeID]
	if !ok {
		return fmt.Errorf("workflow: node %q not in graph %q", task.NodeID, r.g.Key)
	}

	// 目标必须可用:非空,且在本 token 上还没有未取消的待办。
	// 这一条同时拦住"转给本人"和"转给已经投过票的人",否则会出现同节点重复待办。
	if toUser == "" {
		return ErrTransferTarget
	}
	for _, t := range r.view.tasks {
		if t.TokenID == task.TokenID && t.Assignee == toUser && t.Status != TaskCancelled {
			return ErrTransferTarget
		}
	}

	// 原待办:只改状态,保留 Assignee / TokenID / NodeID
	task.Status = TaskTransferred
	r.saveTask(task)
	r.history(tok, node, "transfer", operator, comment)

	nt := &Task{
		ID:         r.deps.NewID(),
		InstanceID: task.InstanceID,
		TokenID:    task.TokenID,
		NodeID:     task.NodeID,
		Assignee:   toUser,
		Status:     TaskPending,
	}
	r.saveTask(nt)

	return r.apply(tok, []Effect{Emit{
		Topic: "task.transferred",
		Payload: map[string]any{
			"task_id": taskID, "from": operator, "to": toUser, "node_id": task.NodeID,
		},
	}})
}

// 循环推进
func (r *run) advance(ctx context.Context, toks []*Token) error {
	for len(toks) > 0 {
		if r.view.Finished() {
			return nil
		}
		if r.step++; r.step > maxSteps {
			return ErrTooManySteps
		}
		t := toks[0]
		toks = toks[1:]
		next, err := r.enter(ctx, t)
		if err != nil {
			return err
		}
		toks = append(toks, next...)
	}
	return nil
}

// enter:token 到达节点。返回值是"需要继续推进的 token"。
func (r *run) enter(ctx context.Context, t *Token) ([]*Token, error) {
	node, ok := r.g.Nodes[t.NodeID]
	if !ok {
		return nil, fmt.Errorf("workflow: node %q not in graph %q", t.NodeID, r.g.Key)
	}
	h, ok := r.deps.Handlers.Get(node.Type)
	if !ok {
		return nil, fmt.Errorf("workflow: no handler for node type %q (node %s)", node.Type, node.ID)
	}
	res, err := h.Enter(ctx, r.ec(t), node)
	if err != nil {
		return nil, fmt.Errorf("enter %s: %w", node.ID, err)
	}
	if err := r.apply(t, res.Effects); err != nil {
		return nil, err
	}
	return r.after(t, node, res)
}

// after 决定 token 的去向,Enter 和 Complete 共用。
// 引擎只认识 Flow 词汇表,不关心是哪种节点返回的。
func (r *run) after(tok *Token, node *Node, res Result) ([]*Token, error) {
	switch f := res.Flow.(type) {
	case nil:
		return r.proceed(tok, node, "")
	case Proceed:
		return r.proceed(tok, node, f.Edge)
	case Split:
		return r.split(tok, node, f.Edges)
	case Wait:
		tok.Status = TokWaiting
		r.saveToken(tok)
		return nil, nil
	case Merge:
		return r.merge(tok, node)
	case Finish:
		r.terminate(f.Status)
		return nil, nil
	default:
		return nil, fmt.Errorf("workflow: unknown flow type %T", f)
	}
}

func (r *run) proceed(tok *Token, node *Node, edgeID string) ([]*Token, error) {
	edge, err := r.outEdge(node, edgeID)
	if err != nil {
		return nil, err
	}
	r.moveTo(tok, edge.To)
	return []*Token{tok}, nil
}

func (r *run) split(tok *Token, node *Node, edgeIDs []string) ([]*Token, error) {
	if len(edgeIDs) == 0 {
		return nil, fmt.Errorf("%w: node %s split into nothing", ErrNoRoute, node.ID)
	}
	edges := make([]*Edge, 0, len(edgeIDs))
	for _, id := range edgeIDs {
		if id == "" {
			return nil, fmt.Errorf("workflow: node %s split with empty edge id", node.ID)
		}
		e, err := r.outEdge(node, id)
		if err != nil {
			return nil, err
		}
		edges = append(edges, e)
	}

	r.consume(tok)
	scope := pushScope(tok.Scope, r.deps.NewID())
	children := make([]*Token, 0, len(edges))
	for _, e := range edges {
		children = append(children, r.newToken(e.To, scope))
	}
	return children, nil
}

// merge 执行汇聚。前置条件:所有分支都已到达(由调用方 handler 判断,
// 见 joinNode.Enter)。这里只做防御性校验,不重复判断"该不该合并":
// 发布校验保证 fork 至少 2 条出边、每个分支恰好送来一个 token,
// 所以一次真正的汇聚至少要汇到 2 个 token(当前 active 的 + 至少一个 waiting 的)。
// 一个 waiting 都没有,说明调用方没等到齐就声明了 Merge,属于引擎或 handler 的 bug。
func (r *run) merge(tok *Token, node *Node) ([]*Token, error) {
	e, err := r.outEdge(node, "")
	if err != nil {
		return nil, err
	}
	arrived := r.view.TokensAt(node.ID, tok.Scope, TokWaiting)
	if len(arrived) == 0 {
		return nil, fmt.Errorf("%w: merge at node %s has no waiting token to join with", ErrInvariant, node.ID)
	}
	for _, t := range arrived {
		r.consume(t)
	}
	r.consume(tok) // 当前 token 是最后到达的,状态仍是 active
	r.history(tok, node, "join", "", "")
	merged := r.newToken(e.To, popScope(tok.Scope))
	return []*Token{merged}, nil
}

func (r *run) outEdge(node *Node, edgeID string) (*Edge, error) {
	edges := r.g.Out[node.ID]
	if edgeID == "" {
		if len(edges) != 1 {
			return nil, fmt.Errorf("%w: node %s expect 1 out edge, got %d", ErrNoRoute, node.ID, len(edges))
		}
		return edges[0], nil
	}
	for _, e := range edges {
		if e.ID == edgeID {
			return e, nil
		}
	}
	return nil, fmt.Errorf("workflow: node %s has no out edge %q", node.ID, edgeID)
}

func (r *run) terminate(status InstanceStatus) {
	alive := r.view.AliveTokens()
	for _, t := range alive {
		r.consume(t)
	}
	for _, tk := range r.view.PendingTasks() {
		tk.Status = TaskCancelled
		r.saveTask(tk)
	}
	r.view.finish(status)
	r.history(nil, nil, "finish", "", string(status))
	r.changes = append(r.changes, FinishInstance{
		Status: status,
	})
}

// 将 effects 应用到changeset供引擎消费落库
func (r *run) apply(t *Token, effects []Effect) error {
	for _, e := range effects {
		switch v := e.(type) {
		case CreateTask:
			task := v.Task
			// ID 是主键:空 ID 第一次能插进去,第二次就主键冲突,而且这条待办
			// 谁也查不到(按 id 查、按 assignee 查都会漏)。这是 handler 的 bug,
			// 必须在落库前拦下来,不能等到数据库报错。
			if task.ID == "" {
				return fmt.Errorf("%w: node %s produced a task without an id", ErrInvariant, t.NodeID)
			}
			task.NodeID = t.NodeID
			task.InstanceID = t.InstanceID
			task.TokenID = t.ID
			task.Status = TaskPending
			r.saveTask(&task)
		case CancelTasks:
			for _, task := range r.view.PendingTasksOf(t.ID) {
				if task.ID != v.ExceptID {
					task.Status = TaskCancelled
					r.saveTask(task)
				}
			}
		case SetVars:
			r.view.mergeVars(v.Vars)
			r.changes = append(r.changes, SaveVars{Vars: v.Vars})
		case Emit:
			r.changes = append(r.changes, Outbox{
				// TODO: 这个id会不会有问题啊???????
				ID:      r.deps.NewID(),
				Topic:   v.Topic,
				Payload: v.Payload,
			})
		}
	}
	return nil
}

func (r *run) newToken(nodeID, scopeID string) *Token {
	tok := &Token{
		ID:         r.deps.NewID(),
		InstanceID: r.view.InstanceID,
		NodeID:     nodeID,
		Scope:      scopeID,
		Status:     TokActive,
	}
	r.saveToken(tok)
	return tok
}

func (r *run) ec(tok *Token) *ExecContext {
	return &ExecContext{
		Graph:    r.g,
		View:     r.view,
		Resolver: r.deps.Resolver,
		Eval:     r.deps.Eval,
		Now:      r.now,
		NewID:    r.deps.NewID,
		TokenID:  tok.ID,
		Scope:    tok.Scope,
	}
}

func (r *run) saveToken(tok *Token) {
	r.view.putToken(tok)
	r.changes = append(r.changes, SaveToken{Token: *tok})
}

func (r *run) saveTask(task *Task) {
	r.view.putTask(task)
	r.changes = append(r.changes, SaveTask{Task: *task})
}

// history 记录一条历史。tok/node 为 nil 表示实例级事件。
func (r *run) history(tok *Token, node *Node, event, operator, comment string) {
	h := AddHistory{Event: event, Operator: operator, Comment: comment}
	if tok != nil {
		h.TokenID = tok.ID
	}
	if node != nil {
		h.NodeID = node.ID
	}
	r.changes = append(r.changes, h)
}

func (r *run) moveTo(t *Token, nodeID string) {
	t.NodeID, t.Status = nodeID, TokActive
	r.saveToken(t)
}

func (r *run) consume(tok *Token) {
	tok.Status = TokConsumed
	r.saveToken(tok)
}

func pushScope(parent, scope string) string {
	if parent == "" {
		return scope
	}
	return parent + "/" + scope
}

func popScope(scope string) string {
	if i := strings.LastIndexByte(scope, '/'); i >= 0 {
		return scope[:i]
	}
	return ""
}

// ═══════════════════════════ 提交前检查与输出 ═══════════════════════════

// check 在 Flush 前调用,拦截引擎 bug,避免脏状态落库。
func (r *run) check() error {
	for _, t := range r.view.tokens {
		if t.Status == TokActive {
			return fmt.Errorf("%w: token %s still active at %s", ErrInvariant, t.ID, t.NodeID)
		}
	}
	alive, pending := len(r.view.AliveTokens()), len(r.view.PendingTasks())
	switch {
	case r.view.Finished() && (alive > 0 || pending > 0):
		return fmt.Errorf("%w: finished but alive=%d pending=%d", ErrInvariant, alive, pending)
	case !r.view.Finished() && alive == 0:
		return fmt.Errorf("%w: running but no alive token", ErrInvariant) // 流程悬空
	}
	return nil
}

func (r *run) Changes() ChangeSet {
	cs := ChangeSet{
		Now: r.now,
		Instance: InstanceChange{
			ID:            r.view.InstanceID,
			DefKey:        r.view.meta.defKey,
			Starter:       r.view.meta.starter,
			Status:        r.view.meta.status,
			DefVersion:    r.view.meta.defVersion,
			New:           r.view.meta.isNew,
			ExpectVersion: r.view.meta.version,
			Vars:          r.view.vars,
			VarsDirty:     r.view.varsDirty || r.view.meta.isNew,
		},
	}

	tokIdx, taskIdx := map[string]int{}, map[string]int{}
	for _, c := range r.changes {
		switch v := c.(type) {
		case SaveToken: // 后写覆盖先写
			if i, ok := tokIdx[v.Token.ID]; ok {
				cs.Tokens[i].Token = v.Token
				break
			}
			tokIdx[v.Token.ID] = len(cs.Tokens)
			cs.Tokens = append(cs.Tokens, TokenChange{v.Token, !r.view.isPersisted(v.Token.ID)})
		case SaveTask:
			if i, ok := taskIdx[v.Task.ID]; ok {
				cs.Tasks[i].Task = v.Task
				break
			}
			taskIdx[v.Task.ID] = len(cs.Tasks)
			cs.Tasks = append(cs.Tasks, TaskChange{v.Task, !r.view.isPersisted(v.Task.ID)})
		case AddHistory:
			cs.History = append(cs.History, v)
		case Outbox:
			cs.Outbox = append(cs.Outbox, v)
			// SaveVars / FinishInstance 无需处理:最终值直接取自 view,
			// 保留在日志里只是为了调试时能看到完整过程
		}
	}
	return cs
}
