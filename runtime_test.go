package flowx_test

// 运行时行为测试:审批模式(会签/或签/票签)、错误路径、条件节点、
// 冲突重试、并发。目标是逼出隐藏问题,所以刻意覆盖边界和异常分支。

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/plsenp/flowx"
)

// approvalGraph 生成 start → a(审批) → end 的图。mode/assignee/ratio 可配。
func approvalGraph(mode string, users []string, extra string) string {
	assignee := `{`
	if len(users) > 0 {
		assignee += `"users":[`
		for i, u := range users {
			if i > 0 {
				assignee += ","
			}
			assignee += `"` + u + `"`
		}
		assignee += `]`
	} else {
		assignee += `"none":true`
	}
	assignee += `}`
	return `{
	  "nodes":[
	    {"id":"start","type":"start"},
	    {"id":"a","type":"approval","config":{"mode":"` + mode + `","assignee":` + assignee + extra + `}},
	    {"id":"end","type":"end"}
	  ],
	  "edges":[{"id":"e1","from":"start","to":"a"},{"id":"e2","from":"a","to":"end"}]
	}`
}

// ═══════════════════════════ 会签 (all) ═══════════════════════════

func TestApprovalAllNeedsEveryone(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1", "u2", "u3"}, ``))
	inst := e.start("wang")

	if got := len(e.pendingTasks()); got != 3 {
		t.Fatalf("pending = %d, want 3", got)
	}
	// 一人同意不够
	if err := e.approve(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("approve u1: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after 1/3: status = %s, want running", got)
	}
	// 两人同意还不够
	if err := e.approve(e.taskOf("a", "u2"), "u2"); err != nil {
		t.Fatalf("approve u2: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after 2/3: status = %s, want running", got)
	}
	// 最后一人同意 → 通过
	if err := e.approve(e.taskOf("a", "u3"), "u3"); err != nil {
		t.Fatalf("approve u3: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("after 3/3: status = %s, want approved", got)
	}
}

func TestApprovalAllRejectOnFirstReject(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1", "u2", "u3"}, ``))
	inst := e.start("wang")

	if err := e.approve(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("approve: %v", err)
	}
	// 会签:任一人拒绝立即否决,其余待办作废
	if err := e.reject(e.taskOf("a", "u2"), "u2"); err != nil {
		t.Fatalf("reject: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRejected {
		t.Fatalf("status = %s, want rejected", got)
	}
	if got := e.pendingTasks(); len(got) != 0 {
		t.Fatalf("pending = %q, want none", got)
	}
}

// ═══════════════════════════ 或签 (any) ═══════════════════════════

func TestApprovalAnyPassesOnFirstApprove(t *testing.T) {
	e := newEnv(t, approvalGraph("any", []string{"u1", "u2", "u3"}, ``))
	inst := e.start("wang")

	if err := e.approve(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("approve: %v", err)
	}
	// 或签:一人同意即通过,其余待办被取消(cancelled,不是 done)
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
	if got := e.pendingTasks(); len(got) != 0 {
		t.Fatalf("pending = %q, want none", got)
	}
	if got := e.taskState(e.taskOf("a", "u2")); got != "cancelled" {
		t.Fatalf("u2 task = %s, want cancelled", got)
	}
}

func TestApprovalAnyRejectsWhenAllReject(t *testing.T) {
	e := newEnv(t, approvalGraph("any", []string{"u1", "u2"}, ``))
	inst := e.start("wang")

	// 一人拒绝还不够:还有人没表态
	if err := e.reject(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("reject u1: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after 1 reject: status = %s, want running", got)
	}
	// 全部拒绝 → 否决
	if err := e.reject(e.taskOf("a", "u2"), "u2"); err != nil {
		t.Fatalf("reject u2: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRejected {
		t.Fatalf("after all reject: status = %s, want rejected", got)
	}
}

// ═══════════════════════════ 票签 (ratio) ═══════════════════════════

func TestApprovalRatioReachesThreshold(t *testing.T) {
	// 50% of 3 → 向上取整需要 2 票
	e := newEnv(t, approvalGraph("ratio", []string{"u1", "u2", "u3"}, `,"ratio_percent":50`))
	inst := e.start("wang")

	if err := e.approve(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("approve u1: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after 1/3: status = %s, want running (need 2)", got)
	}
	if err := e.approve(e.taskOf("a", "u2"), "u2"); err != nil {
		t.Fatalf("approve u2: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("after 2/3: status = %s, want approved", got)
	}
}

func TestApprovalRatioRejectsWhenUnreachable(t *testing.T) {
	// 60% of 3 → 需要 2 票;两人拒绝后只剩 1 票可投,凑不够 → 立即否决
	e := newEnv(t, approvalGraph("ratio", []string{"u1", "u2", "u3"}, `,"ratio_percent":60`))
	inst := e.start("wang")

	if err := e.reject(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("reject u1: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after 1 reject: status = %s, want running", got)
	}
	if err := e.reject(e.taskOf("a", "u2"), "u2"); err != nil {
		t.Fatalf("reject u2: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRejected {
		t.Fatalf("after 2 rejects: status = %s, want rejected (threshold unreachable)", got)
	}
}

// ═══════════════════════════ 审批人解析 ═══════════════════════════

func TestApprovalOnEmptyPass(t *testing.T) {
	e := newEnv(t, approvalGraph("all", nil, `,"on_empty":"pass"`))
	inst := e.start("wang")
	// 解析不到审批人且配置了 pass:节点直接通过
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
}

func TestApprovalOnEmptyFails(t *testing.T) {
	e := newEnv(t, approvalGraph("all", nil, ``))
	// 没有 on_empty:解析不到人就是错误,事务回滚,实例不被创建
	if _, err := e.eng.Start(context.Background(), "t", "wang", nil); err == nil {
		t.Fatal("Start succeeded, want error when no approver resolved")
	}
	if got := e.instanceCount(); got != 0 {
		t.Fatalf("%d instances persisted, want 0 (tx rolled back)", got)
	}
}

func TestApprovalDedupesAssignees(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1", "u1"}, ``))
	inst := e.start("wang")
	// 同一个人重复出现只应生成一条待办,否则会签永远凑不齐
	if got := e.pendingTasks(); strings.Join(got, " ") != "a/u1" {
		t.Fatalf("pending = %q, want a single a/u1", got)
	}
	if err := e.approve(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("approve: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
}

// ═══════════════════════════ 错误路径 ═══════════════════════════

func TestCompleteTaskErrors(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1", "u2"}, ``))
	e.start("wang")
	task := e.taskOf("a", "u1")

	t.Run("unknown task", func(t *testing.T) {
		if err := e.approve("nope", "u1"); !errors.Is(err, flowx.ErrTaskNotFound) {
			t.Fatalf("err = %v, want ErrTaskNotFound", err)
		}
	})
	t.Run("wrong operator", func(t *testing.T) {
		// 不是这条待办的审批人
		if err := e.approve(task, "someone-else"); !errors.Is(err, flowx.ErrForbidden) {
			t.Fatalf("err = %v, want ErrForbidden", err)
		}
	})
	t.Run("invalid action", func(t *testing.T) {
		err := e.eng.CompleteTask(context.Background(), task, "u1", flowx.Action("transfer"), "")
		if !errors.Is(err, flowx.ErrInvalidAction) {
			t.Fatalf("err = %v, want ErrInvalidAction", err)
		}
	})
	t.Run("done twice", func(t *testing.T) {
		if err := e.approve(task, "u1"); err != nil {
			t.Fatalf("first approve: %v", err)
		}
		if err := e.approve(task, "u1"); !errors.Is(err, flowx.ErrTaskNotPending) {
			t.Fatalf("second approve: err = %v, want ErrTaskNotPending", err)
		}
	})
}

func TestWithdraw(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1", "u2"}, ``))
	inst := e.start("wang")

	// 非发起人不能撤回
	if err := e.withdraw(inst, "u1"); !errors.Is(err, flowx.ErrForbidden) {
		t.Fatalf("err = %v, want ErrForbidden", err)
	}
	// 发起人撤回
	if err := e.withdraw(inst, "wang"); err != nil {
		t.Fatalf("withdraw: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusWithdrawn {
		t.Fatalf("status = %s, want withdrawn", got)
	}
	if got := e.pendingTasks(); len(got) != 0 {
		t.Fatalf("pending = %q, want none", got)
	}
	// 已结束的实例不能再撤回
	if err := e.withdraw(inst, "wang"); !errors.Is(err, flowx.ErrNotRunning) {
		t.Fatalf("err = %v, want ErrNotRunning", err)
	}
}

func TestWithdrawUnknownInstance(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
	if err := e.withdraw("nope", "wang"); !errors.Is(err, flowx.ErrInstanceNotFound) {
		t.Fatalf("err = %v, want ErrInstanceNotFound", err)
	}
}

// ═══════════════════════════ 条件节点 ═══════════════════════════

// condGraph:a / b 是审批节点,便于用"谁的待办还挂着"判断走了哪条路。
const condGraph = `{
  "nodes":[
    {"id":"start","type":"start"},
    {"id":"c","type":"condition"},
    {"id":"a","type":"approval","config":{"mode":"all","assignee":{"users":["u1"]}}},
    {"id":"b","type":"approval","config":{"mode":"all","assignee":{"users":["u2"]}}},
    {"id":"end","type":"end"}
  ],
  "edges":[
    {"id":"e1","from":"start","to":"c"},
    {"id":"e2","from":"c","to":"a","condition":"flag"},
    {"id":"e3","from":"c","to":"b","default":true},
    {"id":"e4","from":"a","to":"end"},
    {"id":"e5","from":"b","to":"end"}
  ]
}`

func TestConditionTakesMatchingEdge(t *testing.T) {
	e := newEnvWith(t, condGraph, mapEval{"flag": true})
	e.start("wang")
	if got := strings.Join(e.pendingTasks(), " "); got != "a/u1" {
		t.Fatalf("pending = %q, want a/u1 (condition true)", got)
	}
}

func TestConditionFallsBackToDefault(t *testing.T) {
	e := newEnvWith(t, condGraph, mapEval{"flag": false})
	e.start("wang")
	if got := strings.Join(e.pendingTasks(), " "); got != "b/u2" {
		t.Fatalf("pending = %q, want b/u2 (default edge)", got)
	}
}

func TestConditionWithoutEvaluatorFails(t *testing.T) {
	e := newEnvWith(t, condGraph, nil) // 没注入求值器
	if _, err := e.eng.Start(context.Background(), "t", "wang", nil); err == nil {
		t.Fatal("Start succeeded, want error: condition node has no evaluator")
	}
}

func TestConditionNoRouteWithoutDefault(t *testing.T) {
	// 两条边都要条件、且都是假,没有兜底边 → ErrNoRoute
	g := `{
	  "nodes":[{"id":"start","type":"start"},{"id":"c","type":"condition"},{"id":"end","type":"end"}],
	  "edges":[
	    {"id":"e1","from":"start","to":"c"},
	    {"id":"e2","from":"c","to":"end","condition":"x"},
	    {"id":"e3","from":"c","to":"end","condition":"y"}
	  ]
	}`
	e := newEnvWith(t, g, mapEval{"x": false, "y": false})
	if _, err := e.eng.Start(context.Background(), "t", "wang", nil); !errors.Is(err, flowx.ErrNoRoute) {
		t.Fatalf("err = %v, want ErrNoRoute", err)
	}
}

// ═══════════════════════════ 边界 ═══════════════════════════

func TestStartToEndFinishesImmediately(t *testing.T) {
	e := newEnv(t, `{
	  "nodes":[{"id":"start","type":"start"},{"id":"end","type":"end"}],
	  "edges":[{"id":"e1","from":"start","to":"end"}]
	}`)
	inst := e.start("wang")
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
}

func TestCyclicGraphHitsStepLimit(t *testing.T) {
	// 发布校验会拒绝有环的图,但 BuildGraph 不查环(它只信任已发布的数据)。
	// 库里的数据若被破坏成环,引擎必须撞到步数上限而不是死循环。
	e := newEnvWith(t, `{
	  "nodes":[{"id":"start","type":"start"},{"id":"p1","type":"pass"},{"id":"p2","type":"pass"}],
	  "edges":[{"id":"e1","from":"start","to":"p1"},{"id":"e2","from":"p1","to":"p2"},{"id":"e3","from":"p2","to":"p1"}]
	}`, nil, &passNode{})
	_, err := e.eng.Start(context.Background(), "t", "wang", nil)
	if !errors.Is(err, flowx.ErrTooManySteps) {
		t.Fatalf("err = %v, want ErrTooManySteps", err)
	}
}

// ═══════════════════════════ 冲突重试 ═══════════════════════════

func TestEngineRetriesOnConflict(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
	inst := e.start("wang")
	before := e.store.FlushCount

	e.store.conflictFlushes = 1 // 注入一次冲突
	if err := e.approve(e.taskOf("a", "u1"), "u1"); err != nil {
		t.Fatalf("approve: %v", err)
	}
	if got := e.store.FlushCount - before; got != 2 {
		t.Fatalf("flushes = %d, want 2 (one conflict + one success)", got)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved after retry", got)
	}
	// 重试不能留下重复数据:只有一条 token 和一条 task
	if got := len(e.tokens(inst)); got != 0 {
		t.Fatalf("alive tokens = %v, want none", got)
	}
}

func TestEngineGivesUpAfterMaxRetries(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
	_ = e.start("wang")
	before := e.store.FlushCount

	e.store.conflictFlushes = 99 // 永远冲突
	err := e.approve(e.taskOf("a", "u1"), "u1")
	if !errors.Is(err, flowx.ErrConflict) {
		t.Fatalf("err = %v, want ErrConflict", err)
	}
	// maxConflictRetries = 2 → 共尝试 3 次
	if got := e.store.FlushCount - before; got != 3 {
		t.Fatalf("flushes = %d, want 3 (1 + 2 retries)", got)
	}
}

// ═══════════════════════════ 并发 ═══════════════════════════

// TestConcurrentApproveSameTask:两个人同时点同一条待办,只能有一个成功。
func TestConcurrentApproveSameTask(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1", "u2"}, ``))
	inst := e.start("wang")
	task := e.taskOf("a", "u1")

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = e.approve(task, "u1")
		}(i)
	}
	wg.Wait()

	ok := 0
	for _, err := range errs {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, flowx.ErrTaskNotPending):
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if ok != 1 {
		t.Fatalf("%d succeeded, want exactly 1", ok)
	}
	// 只有一条待办被处理,实例还在跑
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("status = %s, want running", got)
	}
	if got := len(e.pendingTasks()); got != 1 {
		t.Fatalf("pending = %d, want 1", got)
	}
}

// TestConcurrentApproveSameNode:会签的两条待办被同时审批,两个都要生效。
func TestConcurrentApproveSameNode(t *testing.T) {
	e := newEnv(t, approvalGraph("all", []string{"u1", "u2"}, ``))
	inst := e.start("wang")
	t1, t2 := e.taskOf("a", "u1"), e.taskOf("a", "u2")

	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Add(2)
	go func() { defer wg.Done(); errs[0] = e.approve(t1, "u1") }()
	go func() { defer wg.Done(); errs[1] = e.approve(t2, "u2") }()
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("approve %d: %v", i, err)
		}
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
}
