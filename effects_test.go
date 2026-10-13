package flowx_test

// Effect 与 Flow 的路径测试:SetVars、Emit/outbox、CancelTasks.ExceptID、
// 分支内的条件分支,以及引擎对 handler 产出数据的校验。

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/plsenp/flowx"
)

// ───────── 测试用节点 ─────────

// setVarsNode 写入流程变量后继续前进。
type setVarsNode struct{}

func (*setVarsNode) Type() flowx.NodeType { return "set_vars" }
func (*setVarsNode) Enter(context.Context, *flowx.ExecContext, *flowx.Node) (flowx.Result, error) {
	return flowx.Result{Effects: []flowx.Effect{flowx.SetVars{Vars: map[string]any{"amount": 100}}}}, nil
}

// emitNode 产出一条 outbox 事件后继续前进。
type emitNode struct{}

func (*emitNode) Type() flowx.NodeType { return "emit" }
func (*emitNode) Enter(context.Context, *flowx.ExecContext, *flowx.Node) (flowx.Result, error) {
	return flowx.Result{Effects: []flowx.Effect{flowx.Emit{Topic: "test.topic", Payload: map[string]any{"k": "v"}}}}, nil
}

// noIDTaskNode 产出一条没有 ID 的待办。引擎必须拒绝,不能静默写库。
type noIDTaskNode struct{}

func (*noIDTaskNode) Type() flowx.NodeType { return "no_id_task" }
func (*noIDTaskNode) Enter(context.Context, *flowx.ExecContext, *flowx.Node) (flowx.Result, error) {
	return flowx.Result{
		Flow:    flowx.Wait{},
		Effects: []flowx.Effect{flowx.CreateTask{Task: flowx.Task{Assignee: "u1"}}},
	}, nil
}

// cancelExceptNode 建三条待办;任一人处理后,取消其余但保留 keep 指定的那个。
type cancelExceptNode struct{ keep string }

func (n *cancelExceptNode) Type() flowx.NodeType { return "cancel_except" }
func (n *cancelExceptNode) Enter(_ context.Context, ec *flowx.ExecContext, _ *flowx.Node) (flowx.Result, error) {
	effs := make([]flowx.Effect, 0, 3)
	for _, u := range []string{"u1", "u2", "u3"} {
		effs = append(effs, flowx.CreateTask{Task: flowx.Task{ID: ec.NewID(), Assignee: u}})
	}
	return flowx.Result{Flow: flowx.Wait{}, Effects: effs}, nil
}
func (n *cancelExceptNode) Resume(_ context.Context, ec *flowx.ExecContext, _ *flowx.Node, _ flowx.Event) (flowx.Result, error) {
	var keepID string
	for _, t := range ec.View.Tasks(ec.TokenID) {
		if t.Assignee == n.keep {
			keepID = t.ID
		}
	}
	return flowx.Result{Flow: flowx.Wait{}, Effects: []flowx.Effect{flowx.CancelTasks{ExceptID: keepID}}}, nil
}

// varsMutatorNode 修改 View.Vars() 返回的 map。那必须是个副本,
// 改它不能影响流程变量。
type varsMutatorNode struct{}

func (*varsMutatorNode) Type() flowx.NodeType { return "vars_mutator" }
func (*varsMutatorNode) Enter(_ context.Context, ec *flowx.ExecContext, _ *flowx.Node) (flowx.Result, error) {
	ec.View.Vars()["leaked"] = true
	return flowx.Result{}, nil
}

// varsKeeper / laterMutator 成对使用:前者交出变量并留着引用,
// 后者在引擎已经收下之后再改那个 map。引擎保存的必须是那一刻的快照。
type varsKeeper struct{ m map[string]any }

func (*varsKeeper) Type() flowx.NodeType { return "vars_keeper" }
func (n *varsKeeper) Enter(context.Context, *flowx.ExecContext, *flowx.Node) (flowx.Result, error) {
	n.m = map[string]any{"k": "original"}
	return flowx.Result{Effects: []flowx.Effect{flowx.SetVars{Vars: n.m}}}, nil
}

type laterMutator struct{ k *varsKeeper }

func (*laterMutator) Type() flowx.NodeType { return "later_mutator" }
func (n *laterMutator) Enter(context.Context, *flowx.ExecContext, *flowx.Node) (flowx.Result, error) {
	if n.k != nil && n.k.m != nil {
		n.k.m["k"] = "mutated"
	}
	return flowx.Result{}, nil
}

// orphanTaskNode 建了待办却不等待,直接往前走。这是 handler 的契约错误:
// 引擎管不了 handler 写不写 Wait,但实例结束时不能留下悬空的 pending 待办。
type orphanTaskNode struct{}

func (*orphanTaskNode) Type() flowx.NodeType { return "orphan_task" }
func (*orphanTaskNode) Enter(_ context.Context, ec *flowx.ExecContext, _ *flowx.Node) (flowx.Result, error) {
	return flowx.Result{Effects: []flowx.Effect{
		flowx.CreateTask{Task: flowx.Task{ID: ec.NewID(), Assignee: "u1"}},
	}}, nil
}

// badPayloadNode 产出一个无法序列化的 outbox 载荷。
type badPayloadNode struct{}

func (*badPayloadNode) Type() flowx.NodeType { return "bad_payload" }
func (*badPayloadNode) Enter(context.Context, *flowx.ExecContext, *flowx.Node) (flowx.Result, error) {
	return flowx.Result{Effects: []flowx.Effect{flowx.Emit{Topic: "t", Payload: map[string]any{"f": func() {}}}}}, nil
}

// funcEval 把表达式和变量交给一个函数判断,便于断言 handler 看到的变量。
type funcEval struct {
	f func(expr string, vars map[string]any) (bool, error)
}

func (e funcEval) Bool(expr string, vars map[string]any) (bool, error) { return e.f(expr, vars) }

// ───────── 用例 ─────────

// TestSetVarsReachesLaterCondition:一个节点写入的变量,后面的条件节点必须能看到。
func TestSetVarsReachesLaterCondition(t *testing.T) {
	var seen map[string]any
	e := newEnvWith(t, `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"sv","type":"set_vars"},
	    {"id":"c","type":"condition"},
	    {"id":"hit","type":"approval","config":{"mode":"all","assignee":{"users":["u1"]}}},
	    {"id":"miss","type":"approval","config":{"mode":"all","assignee":{"users":["u2"]}}},
	    {"id":"end","type":"end"}
	  ],
	  "edges":[
	    {"id":"e1","from":"start","to":"sv"},
	    {"id":"e2","from":"sv","to":"c"},
	    {"id":"e3","from":"c","to":"hit","condition":"big"},
	    {"id":"e4","from":"c","to":"miss","default":true},
	    {"id":"e5","from":"hit","to":"end"},
	    {"id":"e6","from":"miss","to":"end"}
	  ]
	}`, funcEval{f: func(expr string, vars map[string]any) (bool, error) {
		seen = vars
		return vars["amount"] == 100, nil
	}}, &setVarsNode{})

	inst := e.start("wang")
	if got := seen["amount"]; got != 100 {
		t.Fatalf("condition saw amount = %v, want 100 (SetVars must reach later nodes)", got)
	}
	if got := e.vars(inst)["amount"]; got != 100 {
		t.Fatalf("persisted vars amount = %v, want 100", got)
	}
	if got := e.pendingTasks(); len(got) != 1 || got[0] != "hit/u1" {
		t.Fatalf("pending = %q, want [hit/u1]", got)
	}
}

// TestVarsFromStartAreVisible:Start 时传入的变量要能到达条件节点。
func TestVarsFromStartAreVisible(t *testing.T) {
	var seen map[string]any
	e := newEnvWith(t, `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"c","type":"condition"},
	    {"id":"hit","type":"pass"},
	    {"id":"miss","type":"pass"},
	    {"id":"end","type":"end"}
	  ],
	  "edges":[
	    {"id":"e1","from":"start","to":"c"},
	    {"id":"e2","from":"c","to":"hit","condition":"vip"},
	    {"id":"e3","from":"c","to":"miss","default":true},
	    {"id":"e4","from":"hit","to":"end"},
	    {"id":"e5","from":"miss","to":"end"}
	  ]
	}`, funcEval{f: func(expr string, vars map[string]any) (bool, error) {
		seen = vars
		return vars["level"] == "vip", nil
	}}, &passNode{})

	if _, err := e.eng.Start(context.Background(), "t", "wang", map[string]any{"level": "vip"}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := seen["level"]; got != "vip" {
		t.Fatalf("condition saw level = %v, want vip", got)
	}
}

// TestEmitWritesOutbox:Emit 产出的事件要在同一个事务里落库。
func TestEmitWritesOutbox(t *testing.T) {
	e := newEnvWith(t, `{
	  "nodes":[{"id":"start","type":"start"},{"id":"em","type":"emit"},{"id":"end","type":"end"}],
	  "edges":[{"id":"e1","from":"start","to":"em"},{"id":"e2","from":"em","to":"end"}]
	}`, nil, &emitNode{})

	e.start("wang")
	if got := e.outboxTopics(); len(got) != 1 || got[0] != "test.topic" {
		t.Fatalf("outbox = %q, want [test.topic]", got)
	}
}

// TestOutboxRolledBackWithFailedRun:事务回滚时 outbox 不能留下半条消息。
func TestOutboxRolledBackWithFailedRun(t *testing.T) {
	// start → emit → approval(解析不到人,且没有 on_empty)→ 整个事务失败
	e := newEnvWith(t, `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"em","type":"emit"},
	    {"id":"a","type":"approval","config":{"mode":"all","assignee":{"none":true}}},
	    {"id":"end","type":"end"}
	  ],
	  "edges":[{"id":"e1","from":"start","to":"em"},{"id":"e2","from":"em","to":"a"},{"id":"e3","from":"a","to":"end"}]
	}`, nil, &emitNode{})

	if _, err := e.eng.Start(context.Background(), "t", "wang", nil); err == nil {
		t.Fatal("Start succeeded, want error")
	}
	if got := e.outboxTopics(); len(got) != 0 {
		t.Fatalf("outbox = %q, want empty (tx rolled back)", got)
	}
	if got := e.instanceCount(); got != 0 {
		t.Fatalf("%d instances persisted, want 0", got)
	}
}

// TestCreateTaskWithoutIDIsRejected:handler 产出没有 ID 的待办时引擎必须报错,
// 否则会往主键列写空串——第一次能过,第二次就主键冲突,而且没人能查到这条待办。
func TestCreateTaskWithoutIDIsRejected(t *testing.T) {
	e := newEnvWith(t, `{
	  "nodes":[{"id":"start","type":"start"},{"id":"bad","type":"no_id_task"},{"id":"end","type":"end"}],
	  "edges":[{"id":"e1","from":"start","to":"bad"},{"id":"e2","from":"bad","to":"end"}]
	}`, nil, &noIDTaskNode{})

	if _, err := e.eng.Start(context.Background(), "t", "wang", nil); err == nil {
		t.Fatal("Start succeeded, want error: task has no id")
	}
	if got := e.instanceCount(); got != 0 {
		t.Fatalf("%d instances persisted, want 0", got)
	}
}

// TestCancelTasksKeepsExcept:ExceptID 指定的待办要留下,其余取消。
func TestCancelTasksKeepsExcept(t *testing.T) {
	e := newEnvWith(t, `{
	  "nodes":[{"id":"start","type":"start"},{"id":"ce","type":"cancel_except"},{"id":"end","type":"end"}],
	  "edges":[{"id":"e1","from":"start","to":"ce"},{"id":"e2","from":"ce","to":"end"}]
	}`, nil, &cancelExceptNode{keep: "u2"})

	inst := e.start("wang")
	if got := len(e.pendingTasks()); got != 3 {
		t.Fatalf("pending = %d, want 3", got)
	}
	// u1 表态 → handler 取消其余但保留 u2
	if err := e.approve(e.taskOf("ce", "u1"), "u1"); err != nil {
		t.Fatalf("approve: %v", err)
	}
	if got := e.taskState(e.taskOf("ce", "u2")); got != "pending" {
		t.Fatalf("u2 = %s, want pending (explicitly kept)", got)
	}
	if got := e.taskState(e.taskOf("ce", "u3")); got != "cancelled" {
		t.Fatalf("u3 = %s, want cancelled", got)
	}
	_ = inst
}

// TestConditionInsideParallelBranch:分支内可以有条件分支,join 仍要正确汇聚。
func TestConditionInsideParallelBranch(t *testing.T) {
	e := newEnvWith(t, `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"f","type":"fork"},
	    {"id":"c","type":"condition"},
	    {"id":"x","type":"pass"},
	    {"id":"y","type":"pass"},
	    {"id":"a","type":"approval","config":{"mode":"all","assignee":{"users":["u1"]}}},
	    {"id":"j","type":"join"},
	    {"id":"end","type":"end"}
	  ],
	  "edges":[
	    {"id":"e1","from":"start","to":"f"},
	    {"id":"e2","from":"f","to":"c"},
	    {"id":"e3","from":"f","to":"a"},
	    {"id":"e4","from":"c","to":"x","condition":"flag"},
	    {"id":"e5","from":"c","to":"y","default":true},
	    {"id":"e6","from":"x","to":"j"},
	    {"id":"e7","from":"y","to":"j"},
	    {"id":"e8","from":"a","to":"j"},
	    {"id":"e9","from":"j","to":"end"}
	  ]
	}`, mapEval{"flag": true}, &passNode{})

	inst := e.start("wang")
	// 分支 1 经过条件直接走到 join 等待;分支 2 停在审批节点
	if got := strings.Join(e.tokens(inst), " "); got != "a:waiting j:waiting" {
		t.Fatalf("tokens = %q, want a:waiting j:waiting", got)
	}
	if err := e.approve(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("approve: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
}

// TestUnserializableOutboxRollsBack:outbox 载荷序列化失败时,整个事务必须回滚,
// 不能留下"流程推进了但消息没发出去"的半成品。
func TestUnserializableOutboxRollsBack(t *testing.T) {
	e := newEnvWith(t, `{
	  "nodes":[{"id":"start","type":"start"},{"id":"bp","type":"bad_payload"},{"id":"end","type":"end"}],
	  "edges":[{"id":"e1","from":"start","to":"bp"},{"id":"e2","from":"bp","to":"end"}]
	}`, nil, &badPayloadNode{})

	if _, err := e.eng.Start(context.Background(), "t", "wang", nil); err == nil {
		t.Fatal("Start succeeded, want error: outbox payload cannot be marshaled")
	}
	if got := e.instanceCount(); got != 0 {
		t.Fatalf("%d instances persisted, want 0", got)
	}
	if got := e.outboxTopics(); len(got) != 0 {
		t.Fatalf("outbox = %q, want empty", got)
	}
}

// TestVarsDeepCopyIsolatesCaller:Start 传入的变量被引擎深拷贝,
// 调用方之后再改自己的 map 不能影响流程变量。
func TestVarsDeepCopyIsolatesCaller(t *testing.T) {
	// JSON 原生类型:map[string]any
	plain := map[string]any{"outer": map[string]any{"k": "old"}}
	e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
	inst, err := e.eng.Start(context.Background(), "t", "wang", plain)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	plain["outer"].(map[string]any)["k"] = "new"
	if got := e.vars(inst)["outer"].(map[string]any)["k"]; got != "old" {
		t.Fatalf("vars leaked: outer.k = %v, want old", got)
	}

	// 具名复合类型:map[string]string。JSON 编解码不会产生它,
	// 但调用方可以直接传进来,引擎同样不能与之共享引用。
	named := map[string]any{"outer": map[string]string{"k": "old"}}
	e2 := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
	inst2, err := e2.eng.Start(context.Background(), "t", "wang", named)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	named["outer"].(map[string]string)["k"] = "new"
	if got := e2.vars(inst2)["outer"].(map[string]string)["k"]; got != "old" {
		t.Fatalf("vars leaked: outer.k = %v, want old (named map type must be copied too)", got)
	}
}

// TestApproveAfterFinished:实例结束后,残留的待办必须不能再被处理。
func TestApproveAfterFinished(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1", "u2"}, ``))
	inst := e.start("wang")
	if err := e.reject(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("reject: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRejected {
		t.Fatalf("status = %s, want rejected", got)
	}
	// u2 的待办已被取消,再点必须报错而不是重新激活流程
	err := e.approve(e.taskOf("a", "u2"), "u2")
	if !errors.Is(err, flowx.ErrTaskNotPending) {
		t.Fatalf("err = %v, want ErrTaskNotPending", err)
	}
}

// TestHandlerVarsCopyIsIsolated:handler 拿到的 Vars() 是副本,改它无效。
func TestHandlerVarsCopyIsIsolated(t *testing.T) {
	e := newEnvWith(t, `{
	  "nodes":[{"id":"start","type":"start"},{"id":"vm","type":"vars_mutator"},{"id":"end","type":"end"}],
	  "edges":[{"id":"e1","from":"start","to":"vm"},{"id":"e2","from":"vm","to":"end"}]
	}`, nil, &varsMutatorNode{})

	inst := e.start("wang")
	if _, leaked := e.vars(inst)["leaked"]; leaked {
		t.Fatalf("vars = %v, handler mutated the live vars through Vars()", e.vars(inst))
	}
}

// TestSetVarsSnapshotIsolatesHandler:SetVars 保存的是快照,handler 事后改自己
// 的 map 不能回溯地改掉流程变量。
func TestSetVarsSnapshotIsolatesHandler(t *testing.T) {
	keeper := &varsKeeper{}
	e := newEnvWith(t, `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"sv","type":"vars_keeper"},
	    {"id":"lm","type":"later_mutator"},
	    {"id":"end","type":"end"}
	  ],
	  "edges":[{"id":"e1","from":"start","to":"sv"},{"id":"e2","from":"sv","to":"lm"},{"id":"e3","from":"lm","to":"end"}]
	}`, nil, keeper, &laterMutator{k: keeper})

	inst := e.start("wang")
	if got := e.vars(inst)["k"]; got != "original" {
		t.Fatalf("vars[k] = %v, want original (engine must snapshot SetVars)", got)
	}
}

// TestOrphanTaskIsCancelled:handler 建了待办却不等待,实例结束时不能留下
// 悬空的 pending 待办(否则"我的待办"里会出现永远处理不了的单子)。
func TestOrphanTaskIsCancelled(t *testing.T) {
	e := newEnvWith(t, `{
	  "nodes":[{"id":"start","type":"start"},{"id":"ot","type":"orphan_task"},{"id":"end","type":"end"}],
	  "edges":[{"id":"e1","from":"start","to":"ot"},{"id":"e2","from":"ot","to":"end"}]
	}`, nil, &orphanTaskNode{})

	inst := e.start("wang")
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
	if got := e.pendingTasks(); len(got) != 0 {
		t.Fatalf("pending = %q, want none (orphan task must be cancelled)", got)
	}
	if got := e.taskState(e.taskOf("ot", "u1")); got != "cancelled" {
		t.Fatalf("orphan task = %s, want cancelled", got)
	}
}

// TestWithdrawWhileWaitingAtJoin:并行中途撤回,所有存活 token 和待办都要收干净。
func TestWithdrawWhileWaitingAtJoin(t *testing.T) {
	e := newEnv(t, `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"f","type":"fork"},
	    {"id":"a","type":"approval","config":{"mode":"all","assignee":{"users":["u1"]}}},
	    {"id":"b","type":"approval","config":{"mode":"all","assignee":{"users":["u2"]}}},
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

	// 一个分支走完停在 join,另一个还在审批
	if err := e.approve(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("approve: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("status = %s, want running", got)
	}

	if err := e.withdraw(inst, "wang"); err != nil {
		t.Fatalf("withdraw: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusWithdrawn {
		t.Fatalf("status = %s, want withdrawn", got)
	}
	if got := e.tokens(inst); len(got) != 0 {
		t.Fatalf("alive tokens = %q, want none", got)
	}
	if got := e.pendingTasks(); len(got) != 0 {
		t.Fatalf("pending = %q, want none", got)
	}
}

// TestHistoryOrder:历史序列要可读、有序,实例级事件不带节点。
func TestHistoryOrder(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
	e.start("wang")
	if err := e.approve(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("approve: %v", err)
	}
	got := strings.Join(e.history(), " -> ")
	want := "start@start -> approve@a -> finish"
	if got != want {
		t.Fatalf("history = %q, want %q", got, want)
	}
}
