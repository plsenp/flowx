package flowx_test

// 执行层(run / engine / builtin 节点)的端到端测试。
//
// 用内存 fake 实现 Storage 与 GraphRepo,不需要数据库,也不依赖 pgx。
// 放在外部测试包 flowx_test,这样可以 import executor 用真实的审批节点,
// 而不会造成 flowx → executor → flowx 的循环导入。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/plsenp/flowx"
	"github.com/plsenp/flowx/executor"
)

// ═══════════════════════════ fake storage ═══════════════════════════

type instRow struct {
	status  string
	starter string
	vars    map[string]any
	ver     int64
}

type tokRow struct {
	id, inst, node, status, scope string
	seq                           int64
}

type taskRow struct {
	id, inst, tok, node, parent, assignee, status, action string
	seq                                                   int64
}

// memStorage 是 flowx.Storage 的内存实现。
//
// 它必须忠实模拟两件事,否则会掩盖引擎的问题:
//   - 行锁:Tx 期间持有一把全局锁。真实实现是 SELECT ... FOR UPDATE 只锁一个实例,
//     这里粗粒度地锁整个 store,对测试而言只会让并发更严格,不会漏掉竞争。
//   - 事务回滚:fn 返回错误时整个 store 回滚到事务开始前的快照。
//     Engine.do 的重试建立在"回滚后无副作用"这个前提上,fake 不回滚就测不出问题。
type memStorage struct {
	mu    sync.Mutex
	insts map[string]*instRow
	toks  map[string]*tokRow
	tasks map[string]*taskRow
	hist  []string
	seq   int64

	// outbox 记录 handler 通过 Emit 产出的事件
	outbox []flowx.Outbox

	// FlushCount 用于断言事务重试次数
	FlushCount int
	// conflictFlushes > 0 时,Flush 直接返回 ErrConflict 而不写入,用于模拟并发冲突
	conflictFlushes int
}

type memSnap struct {
	insts  map[string]*instRow
	toks   map[string]*tokRow
	tasks  map[string]*taskRow
	hist   []string
	outbox []flowx.Outbox
	seq    int64
}

func newMemStorage() *memStorage {
	return &memStorage{
		insts: map[string]*instRow{},
		toks:  map[string]*tokRow{},
		tasks: map[string]*taskRow{},
	}
}

func (m *memStorage) snapshot() *memSnap {
	s := &memSnap{
		insts:  make(map[string]*instRow, len(m.insts)),
		toks:   make(map[string]*tokRow, len(m.toks)),
		tasks:  make(map[string]*taskRow, len(m.tasks)),
		hist:   append([]string(nil), m.hist...),
		outbox: append([]flowx.Outbox(nil), m.outbox...),
		seq:    m.seq,
	}
	for k, v := range m.insts {
		c := *v
		s.insts[k] = &c
	}
	for k, v := range m.toks {
		c := *v
		s.toks[k] = &c
	}
	for k, v := range m.tasks {
		c := *v
		s.tasks[k] = &c
	}
	return s
}

func (m *memStorage) restore(s *memSnap) {
	m.insts, m.toks, m.tasks = s.insts, s.toks, s.tasks
	m.hist, m.outbox, m.seq = s.hist, s.outbox, s.seq
}

func (m *memStorage) Tx(ctx context.Context, fn func(flowx.Tx) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.snapshot()
	if err := fn(&memTx{m: m}); err != nil {
		m.restore(before)
		return err
	}
	return nil
}

func (m *memStorage) InstanceOfTask(ctx context.Context, taskID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.tasks[taskID]; ok {
		return t.inst, nil
	}
	return "", flowx.ErrTaskNotFound
}

func (m *memStorage) InstanceDef(ctx context.Context, instID string) (string, int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.insts[instID]; !ok {
		return "", 0, flowx.ErrInstanceNotFound
	}
	return "t", 1, nil
}

type memTx struct{ m *memStorage }

func (t *memTx) LoadForUpdate(ctx context.Context, instID string) (*flowx.Snapshot, error) {
	r, ok := t.m.insts[instID]
	if !ok {
		return nil, flowx.ErrInstanceNotFound
	}
	s := &flowx.Snapshot{
		ID: instID, DefKey: "t", DefVersion: 1, Starter: r.starter,
		Status: flowx.InstanceStatus(r.status), Vars: r.vars, Version: r.ver,
	}
	var toks []*tokRow
	for _, v := range t.m.toks {
		if v.inst == instID && v.status != "consumed" {
			toks = append(toks, v)
		}
	}
	sort.Slice(toks, func(i, j int) bool { return toks[i].seq < toks[j].seq })
	for _, v := range toks {
		s.Tokens = append(s.Tokens, flowx.Token{
			ID: v.id, InstanceID: instID, NodeID: v.node,
			Status: flowx.TokenStatus(v.status), Scope: v.scope,
		})
	}
	var tasks []*taskRow
	for _, v := range t.m.tasks {
		if v.inst == instID {
			tasks = append(tasks, v)
		}
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].seq < tasks[j].seq })
	for _, v := range tasks {
		s.Tasks = append(s.Tasks, flowx.Task{
			ID: v.id, InstanceID: instID, TokenID: v.tok, NodeID: v.node,
			Assignee: v.assignee, Status: flowx.TaskStatus(v.status), Action: flowx.Action(v.action),
			ParentTaskID: v.parent,
		})
	}
	return s, nil
}

func (t *memTx) Flush(ctx context.Context, cs flowx.ChangeSet) error {
	t.m.FlushCount++
	if t.m.conflictFlushes > 0 { // 模拟版本冲突:不写入,直接失败
		t.m.conflictFlushes--
		return flowx.ErrConflict
	}
	in := cs.Instance
	if in.New {
		if _, dup := t.m.insts[in.ID]; dup {
			return flowx.ErrConflict
		}
		t.m.insts[in.ID] = &instRow{status: string(in.Status), starter: in.Starter, vars: in.Vars, ver: 1}
	} else {
		r, ok := t.m.insts[in.ID]
		if !ok {
			return flowx.ErrInstanceNotFound
		}
		if r.ver != in.ExpectVersion {
			return flowx.ErrConflict // 触发 Engine.do 的重试
		}
		r.status, r.vars, r.ver = string(in.Status), in.Vars, r.ver+1
	}
	for _, c := range cs.Tokens {
		if c.New {
			t.m.seq++
			t.m.toks[c.Token.ID] = &tokRow{
				id: c.Token.ID, inst: c.Token.InstanceID, node: c.Token.NodeID,
				status: string(c.Token.Status), scope: c.Token.Scope, seq: t.m.seq,
			}
		} else {
			v, ok := t.m.toks[c.Token.ID]
			if !ok {
				return fmt.Errorf("%w: token %s not found for update", flowx.ErrInvariant, c.Token.ID)
			}
			v.node, v.status, v.scope = c.Token.NodeID, string(c.Token.Status), c.Token.Scope
		}
	}
	for _, c := range cs.Tasks {
		if c.New {
			t.m.seq++
			t.m.tasks[c.Task.ID] = &taskRow{
				id: c.Task.ID, inst: c.Task.InstanceID, tok: c.Task.TokenID, node: c.Task.NodeID,
				parent:   c.Task.ParentTaskID,
				assignee: c.Task.Assignee, status: string(c.Task.Status), action: string(c.Task.Action), seq: t.m.seq,
			}
		} else {
			v, ok := t.m.tasks[c.Task.ID]
			if !ok {
				return fmt.Errorf("%w: task %s not found for update", flowx.ErrInvariant, c.Task.ID)
			}
			v.status, v.action = string(c.Task.Status), string(c.Task.Action)
		}
	}
	for _, h := range cs.History {
		ev := h.Event
		if h.NodeID != "" {
			ev += "@" + h.NodeID
		}
		t.m.hist = append(t.m.hist, ev)
	}
	for _, o := range cs.Outbox {
		// 真实 store 在这里序列化载荷;fake 必须同样失败,否则测不出回滚
		if _, err := json.Marshal(o.Payload); err != nil {
			return fmt.Errorf("marshal outbox %s: %w", o.ID, err)
		}
	}
	t.m.outbox = append(t.m.outbox, cs.Outbox...)
	return nil
}

// ═══════════════════════════ fake deps ═══════════════════════════

type fixedRepo struct{ g *flowx.Graph }

func (f fixedRepo) Get(ctx context.Context, key string, v int) (*flowx.Graph, error) { return f.g, nil }
func (f fixedRepo) Latest(ctx context.Context, key string) (*flowx.Graph, error)     { return f.g, nil }

// usersResolver 从 assignee 规则里读 {"users":[...]}。
type usersResolver struct{}

func (usersResolver) Resolve(ctx context.Context, rule any, v flowx.ReadView) ([]string, error) {
	b, err := json.Marshal(rule)
	if err != nil {
		return nil, err
	}
	var a struct {
		Users []string `json:"users"`
	}
	if err := json.Unmarshal(b, &a); err != nil {
		return nil, err
	}
	return a.Users, nil
}

type env struct {
	store *memStorage
	eng   *flowx.Engine
	t     *testing.T
}

// buildTestGraph 把图 JSON 构建成运行时 Graph。
func buildTestGraph(t *testing.T, graph string) *flowx.Graph {
	t.Helper()
	def := &flowx.Definition{Key: "t", Version: 1, Name: "test", Graph: json.RawMessage(graph)}
	g, err := flowx.BuildGraph(def)
	if err != nil {
		t.Fatalf("BuildGraph: %v", err)
	}
	return g
}

// testRegistry 构造含 executor 业务节点的注册表,extra 用于追加测试节点。
func testRegistry(t *testing.T, extra ...flowx.NodeHandler) *flowx.Registry {
	t.Helper()
	reg, err := flowx.NewRegistry(append(executor.Defaults(), extra...)...)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	return reg
}

// newEnv 用给定的图 JSON 搭一套引擎,只装 executor 的业务节点。
func newEnv(t *testing.T, graph string) *env {
	t.Helper()
	return newEnvWith(t, graph, nil)
}

// newEnvWith 额外注入求值器和测试用的自定义节点。
func newEnvWith(t *testing.T, graph string, eval flowx.Evaluator, extra ...flowx.NodeHandler) *env {
	t.Helper()
	def := &flowx.Definition{Key: "t", Version: 1, Name: "test", Graph: json.RawMessage(graph)}
	g, err := flowx.BuildGraph(def)
	if err != nil {
		t.Fatalf("BuildGraph: %v", err)
	}
	reg, err := flowx.NewRegistry(append(executor.Defaults(), extra...)...)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	st := newMemStorage()
	var n int64
	var mu sync.Mutex
	e := flowx.NewEngine(st, fixedRepo{g}, flowx.Deps{
		Handlers: reg,
		Resolver: usersResolver{},
		Eval:     eval,
		// 自增 ID 必须并发安全:Deps 被多个 Run 共享,并发测试会同时调用它
		NewID: func() string { mu.Lock(); defer mu.Unlock(); n++; return fmt.Sprintf("id%d", n) },
		Clock: func() time.Time { return time.Unix(0, 0).UTC() },
	})
	return &env{store: st, eng: e, t: t}
}

// passNode 是个空的业务节点:到达即沿唯一出边前进。用来搭不含审批的流程。
type passNode struct{}

func (*passNode) Type() flowx.NodeType { return "pass" }
func (*passNode) Enter(context.Context, *flowx.ExecContext, *flowx.Node) (flowx.Result, error) {
	return flowx.Result{}, nil
}

// mapEval 按表达式字面量查表,用于条件节点测试。
type mapEval map[string]bool

func (m mapEval) Bool(expr string, vars map[string]any) (bool, error) { return m[expr], nil }

func (e *env) start(starter string) string {
	e.t.Helper()
	id, err := e.eng.Start(context.Background(), "t", starter, nil)
	if err != nil {
		e.t.Fatalf("Start: %v", err)
	}
	return id
}

// read 在锁下读 store,避免并发用例里对 map 的裸读被 -race 抓到。
func (m *memStorage) read(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fn()
}

func (e *env) status(instID string) flowx.InstanceStatus {
	e.t.Helper()
	var st flowx.InstanceStatus
	e.store.read(func() {
		r, ok := e.store.insts[instID]
		if !ok {
			e.t.Fatalf("instance %s not found", instID)
		}
		st = flowx.InstanceStatus(r.status)
	})
	return st
}

// taskOf 找到某节点上某个审批人的待办 ID。
func (e *env) taskOf(node, assignee string) string {
	e.t.Helper()
	var ids []string
	e.store.read(func() {
		for id, t := range e.store.tasks {
			if t.node == node && t.assignee == assignee {
				ids = append(ids, id)
			}
		}
	})
	if len(ids) != 1 {
		e.t.Fatalf("want exactly 1 task at %s for %s, got %d", node, assignee, len(ids))
	}
	return ids[0]
}

func (e *env) approve(taskID, user string) error {
	return e.eng.Approve(context.Background(), taskID, user, "ok")
}

func (e *env) reject(taskID, user string) error {
	return e.eng.Reject(context.Background(), taskID, user, "no")
}

func (e *env) withdraw(instID, user string) error {
	return e.eng.Withdraw(context.Background(), instID, user)
}

// tokens 返回 "节点:状态" 的列表,便于断言。
func (e *env) tokens(instID string) []string {
	var out []string
	e.store.read(func() {
		for _, t := range e.store.toks {
			if t.inst == instID && t.status != "consumed" {
				out = append(out, t.node+":"+t.status)
			}
		}
	})
	sort.Strings(out)
	return out
}

func (e *env) pendingTasks() []string {
	var out []string
	e.store.read(func() {
		for _, t := range e.store.tasks {
			if t.status == "pending" {
				out = append(out, t.node+"/"+t.assignee)
			}
		}
	})
	sort.Strings(out)
	return out
}

// openTasks 返回未完结任务(pending + waiting),格式 "节点/审批人:状态"。
func (e *env) openTasks() []string {
	var out []string
	e.store.read(func() {
		for _, t := range e.store.tasks {
			if t.status == "pending" || t.status == "waiting" {
				out = append(out, t.node+"/"+t.assignee+":"+t.status)
			}
		}
	})
	sort.Strings(out)
	return out
}

// parentOf 返回某条待办的 parent_task_id(加签任务树)。
func (e *env) parentOf(taskID string) string {
	e.t.Helper()
	var p string
	e.store.read(func() {
		t, ok := e.store.tasks[taskID]
		if !ok {
			e.t.Fatalf("task %s not found", taskID)
		}
		p = t.parent
	})
	return p
}

// taskState 返回某条待办的状态(pending / done / cancelled)。
func (e *env) taskState(taskID string) string {
	e.t.Helper()
	var st string
	e.store.read(func() {
		t, ok := e.store.tasks[taskID]
		if !ok {
			e.t.Fatalf("task %s not found", taskID)
		}
		st = t.status
	})
	return st
}

// instanceCount 返回已落库的实例数(用于断言事务回滚)。
func (e *env) instanceCount() int {
	var n int
	e.store.read(func() { n = len(e.store.insts) })
	return n
}

// history 返回 "event@node" 的序列,便于断言走了哪条分支。
func (e *env) history() []string {
	var out []string
	e.store.read(func() { out = append([]string(nil), e.store.hist...) })
	return out
}

// outboxTopics 返回已落库的 outbox 事件 topic。
func (e *env) outboxTopics() []string {
	var out []string
	e.store.read(func() {
		for _, o := range e.store.outbox {
			out = append(out, o.Topic)
		}
	})
	return out
}

// vars 返回实例当前变量快照。
func (e *env) vars(instID string) map[string]any {
	var out map[string]any
	e.store.read(func() {
		if r, ok := e.store.insts[instID]; ok {
			out = r.vars
		}
	})
	return out
}

// ═══════════════════════════ 用例 ═══════════════════════════

// TestJoinWaitsForAllBranches 是 fork/join 的核心回归用例:
// 一个分支审批完不能让实例结束,必须等所有分支都到达 join。
func TestJoinWaitsForAllBranches(t *testing.T) {
	e := newEnv(t, `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"f","type":"fork"},
	    {"id":"a","type":"approval","config":{"mode":"all","assignee":{"users":["zhang"]}}},
	    {"id":"b","type":"approval","config":{"mode":"all","assignee":{"users":["li"]}}},
	    {"id":"j","type":"join"},
	    {"id":"end","type":"end"}
	  ],
	  "edges":[
	    {"id":"e1","from":"start","to":"f"},
	    {"id":"e2","from":"f","to":"a"},
	    {"id":"e3","from":"f","to":"b"},
	    {"id":"e4","from":"a","to":"j"},
	    {"id":"e5","from":"b","to":"j"},
	    {"id":"e6","from":"j","to":"end"}
	  ]
	}`)

	inst := e.start("wang")
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after start: status = %s, want running", got)
	}
	if got := strings.Join(e.pendingTasks(), " "); got != "a/zhang b/li" {
		t.Fatalf("after start: pending = %q", got)
	}

	// 审批第一个分支:实例必须还在跑,另一个分支的待办不能被动过
	if err := e.approve(e.taskOf("a", "zhang"), "zhang"); err != nil {
		t.Fatalf("approve a: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after approving one branch: status = %s, want running (join must wait)", got)
	}
	if got := strings.Join(e.pendingTasks(), " "); got != "b/li" {
		t.Fatalf("after approving one branch: pending = %q, want only b/li", got)
	}
	if got := strings.Join(e.tokens(inst), " "); got != "b:waiting j:waiting" {
		t.Fatalf("after approving one branch: tokens = %q, want the arrived token parked at j", got)
	}

	// 审批第二个分支:到齐,join 放行,流程结束
	if err := e.approve(e.taskOf("b", "li"), "li"); err != nil {
		t.Fatalf("approve b: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("after approving all branches: status = %s, want approved", got)
	}
	if got := e.pendingTasks(); len(got) != 0 {
		t.Fatalf("after finish: pending = %q, want none", got)
	}
}

// TestJoinEmptyBranchWaits:fork 直连 join 表示空分支。
// 空分支的 token 会先到 join,它必须等另一个分支。
func TestJoinEmptyBranchWaits(t *testing.T) {
	e := newEnv(t, `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"f","type":"fork"},
	    {"id":"a","type":"approval","config":{"mode":"all","assignee":{"users":["zhang"]}}},
	    {"id":"j","type":"join"},
	    {"id":"end","type":"end"}
	  ],
	  "edges":[
	    {"id":"e1","from":"start","to":"f"},
	    {"id":"e2","from":"f","to":"a"},
	    {"id":"e3","from":"f","to":"j"},
	    {"id":"e4","from":"a","to":"j"},
	    {"id":"e5","from":"j","to":"end"}
	  ]
	}`)

	inst := e.start("wang")
	// 空分支的 token 已经停在 join 上了,不能因此就往下走
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after start: status = %s, want running", got)
	}
	if got := strings.Join(e.tokens(inst), " "); got != "a:waiting j:waiting" {
		t.Fatalf("after start: tokens = %q, want the empty branch parked at j", got)
	}

	if err := e.approve(e.taskOf("a", "zhang"), "zhang"); err != nil {
		t.Fatalf("approve a: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("after approve: status = %s, want approved", got)
	}
}

// TestNestedForkJoin:两层并行,每层都要各自到齐。
func TestNestedForkJoin(t *testing.T) {
	e := newEnv(t, `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"f1","type":"fork"},
	    {"id":"a1","type":"approval","config":{"mode":"all","assignee":{"users":["u1"]}}},
	    {"id":"f2","type":"fork"},
	    {"id":"a2","type":"approval","config":{"mode":"all","assignee":{"users":["u2"]}}},
	    {"id":"a3","type":"approval","config":{"mode":"all","assignee":{"users":["u3"]}}},
	    {"id":"j2","type":"join"},
	    {"id":"j1","type":"join"},
	    {"id":"end","type":"end"}
	  ],
	  "edges":[
	    {"id":"e1","from":"start","to":"f1"},
	    {"id":"e2","from":"f1","to":"a1"},
	    {"id":"e3","from":"f1","to":"f2"},
	    {"id":"e4","from":"f2","to":"a2"},
	    {"id":"e5","from":"f2","to":"a3"},
	    {"id":"e6","from":"a2","to":"j2"},
	    {"id":"e7","from":"a3","to":"j2"},
	    {"id":"e8","from":"j2","to":"j1"},
	    {"id":"e9","from":"a1","to":"j1"},
	    {"id":"e10","from":"j1","to":"end"}
	  ]
	}`)

	inst := e.start("wang")
	if got := len(e.pendingTasks()); got != 3 {
		t.Fatalf("after start: %d pending tasks, want 3", got)
	}

	// 内层只到齐一半:内层 join 不能放行
	if err := e.approve(e.taskOf("a2", "u2"), "u2"); err != nil {
		t.Fatalf("approve a2: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("inner half: status = %s, want running", got)
	}
	if got := strings.Join(e.tokens(inst), " "); got != "a1:waiting a3:waiting j2:waiting" {
		t.Fatalf("inner half: tokens = %q", got)
	}

	// 内层到齐 → 汇合后走到外层 join,但外层还没到齐
	if err := e.approve(e.taskOf("a3", "u3"), "u3"); err != nil {
		t.Fatalf("approve a3: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("inner done: status = %s, want running (outer join must wait)", got)
	}
	if got := strings.Join(e.tokens(inst), " "); got != "a1:waiting j1:waiting" {
		t.Fatalf("inner done: tokens = %q, want merged token parked at j1", got)
	}

	// 外层到齐
	if err := e.approve(e.taskOf("a1", "u1"), "u1"); err != nil {
		t.Fatalf("approve a1: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("all done: status = %s, want approved", got)
	}
}

// TestJoinRejectPropagates:分支内否决要终止整个实例,另一分支的待办被取消。
func TestJoinRejectPropagates(t *testing.T) {
	e := newEnv(t, `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"f","type":"fork"},
	    {"id":"a","type":"approval","config":{"mode":"all","assignee":{"users":["zhang"]}}},
	    {"id":"b","type":"approval","config":{"mode":"all","assignee":{"users":["li"]}}},
	    {"id":"j","type":"join"},
	    {"id":"end","type":"end"}
	  ],
	  "edges":[
	    {"id":"e1","from":"start","to":"f"},
	    {"id":"e2","from":"f","to":"a"},
	    {"id":"e3","from":"f","to":"b"},
	    {"id":"e4","from":"a","to":"j"},
	    {"id":"e5","from":"b","to":"j"},
	    {"id":"e6","from":"j","to":"end"}
	  ]
	}`)

	inst := e.start("wang")
	if err := e.eng.Reject(context.Background(), e.taskOf("a", "zhang"), "zhang", "no"); err != nil {
		t.Fatalf("reject a: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRejected {
		t.Fatalf("status = %s, want rejected", got)
	}
	if got := e.pendingTasks(); len(got) != 0 {
		t.Fatalf("pending = %q, want none (other branch cancelled)", got)
	}
}

// TestMergeWithoutWaitingIsInvariant 验证 run.merge 的兜底:
// 声明 Merge 时一个 waiting 的 token 都没有,说明调用方没等到齐,必须报错而不是静默放行。
func TestMergeWithoutWaitingIsInvariant(t *testing.T) {
	reg, err := flowx.NewRegistry(&eagerMergeNode{})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	def := &flowx.Definition{Key: "t", Version: 1, Graph: json.RawMessage(`{
	  "nodes":[{"id":"start","type":"start"},{"id":"m","type":"eager_merge"},{"id":"end","type":"end"}],
	  "edges":[{"id":"e1","from":"start","to":"m"},{"id":"e2","from":"m","to":"end"}]
	}`)}
	g, err := flowx.BuildGraph(def)
	if err != nil {
		t.Fatalf("BuildGraph: %v", err)
	}
	st := newMemStorage()
	var n int
	eng := flowx.NewEngine(st, fixedRepo{g}, flowx.Deps{
		Handlers: reg,
		NewID:    func() string { n++; return fmt.Sprintf("id%d", n) },
		Clock:    func() time.Time { return time.Unix(0, 0).UTC() },
	})
	_, err = eng.Start(context.Background(), "t", "wang", nil)
	if !errors.Is(err, flowx.ErrInvariant) {
		t.Fatalf("err = %v, want ErrInvariant", err)
	}
}

// eagerMergeNode 是一个"没等到齐就声明 Merge"的错误节点,用来触发引擎兜底。
type eagerMergeNode struct{}

func (*eagerMergeNode) Type() flowx.NodeType { return "eager_merge" }
func (*eagerMergeNode) Enter(context.Context, *flowx.ExecContext, *flowx.Node) (flowx.Result, error) {
	return flowx.Result{Flow: flowx.Merge{}}, nil
}
