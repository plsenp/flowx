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

// ═══════════════════════════ 转交 ═══════════════════════════

// TestTransferHappyPath:转交把原待办作废(保留审计),在同一节点给目标人另起一条待办;
// 流程不推进,实例仍在跑。
func TestTransferHappyPath(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, approvalGraph("all", []string{"u1", "u2"}, ``))
	inst := e.start("wang")
	old := e.taskOf("a", "u1")

	if err := e.eng.Transfer(ctx, old, "u1", "u3", "交给 u3"); err != nil {
		t.Fatalf("transfer: %v", err)
	}
	if got := e.taskState(old); got != "transferred" {
		t.Fatalf("old task = %s, want transferred", got)
	}
	// 旧待办作废,新待办出现;u2 的待办不受影响
	if got := strings.Join(e.pendingTasks(), " "); got != "a/u2 a/u3" {
		t.Fatalf("pending = %q, want a/u2 a/u3", got)
	}
	// 转交不推进流程
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("status = %s, want running", got)
	}
	if got := strings.Join(e.tokens(inst), " "); got != "a:waiting" {
		t.Fatalf("tokens = %q, want a:waiting", got)
	}
	if got := strings.Join(e.history(), " "); !strings.Contains(got, "transfer@a") {
		t.Fatalf("history = %q, want it to contain transfer@a", got)
	}
	if got := strings.Join(e.outboxTopics(), " "); !strings.Contains(got, "task.transferred") {
		t.Fatalf("outbox = %q, want task.transferred", got)
	}
}

func TestTransferErrors(t *testing.T) {
	ctx := context.Background()
	newStarted := func(t *testing.T) (*env, string) {
		t.Helper()
		e := newEnv(t, approvalGraph("all", []string{"u1", "u2"}, ``))
		return e, e.start("wang")
	}

	t.Run("unknown task", func(t *testing.T) {
		e, _ := newStarted(t)
		if err := e.eng.Transfer(ctx, "nope", "u1", "u3", ""); !errors.Is(err, flowx.ErrTaskNotFound) {
			t.Fatalf("err = %v, want ErrTaskNotFound", err)
		}
	})
	t.Run("not the assignee", func(t *testing.T) {
		e, _ := newStarted(t)
		if err := e.eng.Transfer(ctx, e.taskOf("a", "u1"), "u2", "u3", ""); !errors.Is(err, flowx.ErrForbidden) {
			t.Fatalf("err = %v, want ErrForbidden", err)
		}
	})
	t.Run("target is self", func(t *testing.T) {
		e, _ := newStarted(t)
		if err := e.eng.Transfer(ctx, e.taskOf("a", "u1"), "u1", "u1", ""); !errors.Is(err, flowx.ErrTransferTarget) {
			t.Fatalf("err = %v, want ErrTransferTarget", err)
		}
	})
	t.Run("target already has a task on this token", func(t *testing.T) {
		e, _ := newStarted(t)
		if err := e.eng.Transfer(ctx, e.taskOf("a", "u1"), "u1", "u2", ""); !errors.Is(err, flowx.ErrTransferTarget) {
			t.Fatalf("err = %v, want ErrTransferTarget", err)
		}
	})
	t.Run("empty target", func(t *testing.T) {
		e, _ := newStarted(t)
		if err := e.eng.Transfer(ctx, e.taskOf("a", "u1"), "u1", "", ""); !errors.Is(err, flowx.ErrTransferTarget) {
			t.Fatalf("err = %v, want ErrTransferTarget", err)
		}
	})
	t.Run("task not pending", func(t *testing.T) {
		e, _ := newStarted(t)
		done := e.taskOf("a", "u2")
		if err := e.approve(done, "u2"); err != nil {
			t.Fatalf("approve: %v", err)
		}
		if err := e.eng.Transfer(ctx, done, "u2", "u3", ""); !errors.Is(err, flowx.ErrTaskNotPending) {
			t.Fatalf("err = %v, want ErrTaskNotPending", err)
		}
	})
	t.Run("finished instance", func(t *testing.T) {
		e, inst := newStarted(t)
		old := e.taskOf("a", "u1")
		if err := e.withdraw(inst, "wang"); err != nil {
			t.Fatalf("withdraw: %v", err)
		}
		if err := e.eng.Transfer(ctx, old, "u1", "u3", ""); !errors.Is(err, flowx.ErrNotRunning) {
			t.Fatalf("err = %v, want ErrNotRunning", err)
		}
	})
}

// TestTransferThenApproveByTarget:转交后原审批人不能再操作,新审批人可以正常审批并推进流程。
func TestTransferThenApproveByTarget(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, approvalGraph("all", []string{"u1", "u2"}, ``))
	inst := e.start("wang")
	old := e.taskOf("a", "u1")

	if err := e.eng.Transfer(ctx, old, "u1", "u3", "交给 u3"); err != nil {
		t.Fatalf("transfer: %v", err)
	}
	if err := e.approve(old, "u1"); !errors.Is(err, flowx.ErrTaskNotPending) {
		t.Fatalf("approve old: err = %v, want ErrTaskNotPending", err)
	}
	if err := e.approve(e.taskOf("a", "u3"), "u3"); err != nil {
		t.Fatalf("approve u3: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after u3: status = %s, want running (u2 still pending)", got)
	}
	if err := e.approve(e.taskOf("a", "u2"), "u2"); err != nil {
		t.Fatalf("approve u2: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
}

// TestTransferKeepsRatioDenominator:转交后 transferred 不计入 TaskStats.Total,
// 票签分母不变。60% of 3 → 需 2 票;若旧任务被错误计入(Total=4)则会需要 3 票,
// 本例就会卡在 running。
func TestTransferKeepsRatioDenominator(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, approvalGraph("ratio", []string{"u1", "u2", "u3"}, `,"ratio_percent":60`))
	inst := e.start("wang")

	if err := e.eng.Transfer(ctx, e.taskOf("a", "u1"), "u1", "u4", ""); err != nil {
		t.Fatalf("transfer: %v", err)
	}
	if err := e.approve(e.taskOf("a", "u2"), "u2"); err != nil {
		t.Fatalf("approve u2: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after 1/3: status = %s, want running (need 2)", got)
	}
	// 第 2 票(转交后的 u4)→ 达到阈值通过
	if err := e.approve(e.taskOf("a", "u4"), "u4"); err != nil {
		t.Fatalf("approve u4: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved (denominator must stay 3)", got)
	}
}

// TestTransferThenAnyPasses:或签模式下转交后新审批人首肯即通过。
func TestTransferThenAnyPasses(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, approvalGraph("any", []string{"u1", "u2"}, ``))
	inst := e.start("wang")

	if err := e.eng.Transfer(ctx, e.taskOf("a", "u1"), "u1", "u3", ""); err != nil {
		t.Fatalf("transfer: %v", err)
	}
	if err := e.approve(e.taskOf("a", "u3"), "u3"); err != nil {
		t.Fatalf("approve u3: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
}

// ═══════════════════════════ 加签 ═══════════════════════════

// csRule 构造加签目标规则(usersResolver 读 {"users":[...]})。
func csRule(users ...string) map[string]any { return map[string]any{"users": users} }

// TestCountersignBefore:前加签——加签人先审,原审批人被阻塞,全部审完后才轮到原审批人。
func TestCountersignBefore(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
	inst := e.start("wang")
	u1 := e.taskOf("a", "u1")

	if err := e.eng.Countersign(ctx, u1, "u1", csRule("v1", "v2"), true, "请二位先审"); err != nil {
		t.Fatalf("countersign: %v", err)
	}
	if got := e.taskState(u1); got != "waiting" {
		t.Fatalf("u1 task = %s, want waiting", got)
	}
	if got := strings.Join(e.pendingTasks(), " "); got != "a/v1 a/v2" {
		t.Fatalf("pending = %q, want a/v1 a/v2", got)
	}
	if got := strings.Join(e.openTasks(), " "); got != "a/u1:waiting a/v1:pending a/v2:pending" {
		t.Fatalf("open = %q", got)
	}
	if got := strings.Join(e.tokens(inst), " "); got != "a:waiting" {
		t.Fatalf("tokens = %q, want a:waiting (token must not move)", got)
	}
	if got := e.parentOf(e.taskOf("a", "v1")); got != u1 {
		t.Fatalf("parent of v1 = %q, want %q", got, u1)
	}
	if got := strings.Join(e.history(), " "); !strings.Contains(got, "countersign@a") {
		t.Fatalf("history = %q, want countersign@a", got)
	}
	if got := strings.Join(e.outboxTopics(), " "); !strings.Contains(got, "task.countersigned") {
		t.Fatalf("outbox = %q, want task.countersigned", got)
	}

	// 第一个加签人审完:仍未通过,原审批人仍阻塞
	if err := e.approve(e.taskOf("a", "v1"), "v1"); err != nil {
		t.Fatalf("approve v1: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after v1: status = %s, want running", got)
	}
	if got := e.taskState(u1); got != "waiting" {
		t.Fatalf("u1 after v1 = %s, want still waiting", got)
	}

	// 第二个加签人审完:原审批人解锁
	if err := e.approve(e.taskOf("a", "v2"), "v2"); err != nil {
		t.Fatalf("approve v2: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after v2: status = %s, want running (u1 still owes a vote)", got)
	}
	if got := e.taskState(u1); got != "pending" {
		t.Fatalf("u1 after v2 = %s, want pending (unblocked)", got)
	}

	if err := e.approve(u1, "u1"); err != nil {
		t.Fatalf("approve u1: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
}

// TestCountersignAfter:后加签——原审批人先审;关键回归是"原审批人审完后绝不能提前通过"。
func TestCountersignAfter(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
	inst := e.start("wang")
	u1 := e.taskOf("a", "u1")

	if err := e.eng.Countersign(ctx, u1, "u1", csRule("v1", "v2"), false, ""); err != nil {
		t.Fatalf("countersign: %v", err)
	}
	if got := e.taskState(u1); got != "pending" {
		t.Fatalf("u1 task = %s, want pending", got)
	}
	if got := strings.Join(e.openTasks(), " "); got != "a/u1:pending a/v1:waiting a/v2:waiting" {
		t.Fatalf("open = %q", got)
	}

	// 原审批人审完:此时绝不能通过,加签人解锁后继续等
	if err := e.approve(u1, "u1"); err != nil {
		t.Fatalf("approve u1: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after u1: status = %s, want running (must not pass before countersigners)", got)
	}
	if got := strings.Join(e.pendingTasks(), " "); got != "a/v1 a/v2" {
		t.Fatalf("pending = %q, want a/v1 a/v2 (unblocked)", got)
	}

	if err := e.approve(e.taskOf("a", "v1"), "v1"); err != nil {
		t.Fatalf("approve v1: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRunning {
		t.Fatalf("after v1: status = %s, want running", got)
	}
	if err := e.approve(e.taskOf("a", "v2"), "v2"); err != nil {
		t.Fatalf("approve v2: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusApproved {
		t.Fatalf("status = %s, want approved", got)
	}
}

// TestCountersignRejectCancels:加签人否决 → 整个实例否决,且被阻塞的 waiting 任务也必须被取消。
func TestCountersignRejectCancels(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
	inst := e.start("wang")
	u1 := e.taskOf("a", "u1")

	if err := e.eng.Countersign(ctx, u1, "u1", csRule("v1"), true, ""); err != nil {
		t.Fatalf("countersign: %v", err)
	}
	if err := e.reject(e.taskOf("a", "v1"), "v1"); err != nil {
		t.Fatalf("reject v1: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusRejected {
		t.Fatalf("status = %s, want rejected", got)
	}
	if got := e.taskState(u1); got != "cancelled" {
		t.Fatalf("u1 task = %s, want cancelled (blocked task must be cancelled too)", got)
	}
	if got := e.openTasks(); len(got) != 0 {
		t.Fatalf("open = %v, want none", got)
	}
}

// TestCountersignWithdraw:加签中途撤回,waiting 任务同样要被取消。
func TestCountersignWithdraw(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
	inst := e.start("wang")
	u1 := e.taskOf("a", "u1")

	if err := e.eng.Countersign(ctx, u1, "u1", csRule("v1"), false, ""); err != nil {
		t.Fatalf("countersign: %v", err)
	}
	if err := e.withdraw(inst, "wang"); err != nil {
		t.Fatalf("withdraw: %v", err)
	}
	if got := e.status(inst); got != flowx.StatusWithdrawn {
		t.Fatalf("status = %s, want withdrawn", got)
	}
	if got := e.openTasks(); len(got) != 0 {
		t.Fatalf("open = %v, want none (waiting child must be cancelled)", got)
	}
}

// TestCountersignModeUnsupported:仅会签(all)允许加签;或签/票签拒绝且不产生任何副作用。
func TestCountersignModeUnsupported(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ mode, extra string }{
		{"any", ``},
		{"ratio", `,"ratio_percent":50`},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			e := newEnv(t, approvalGraph(tc.mode, []string{"u1", "u2"}, tc.extra))
			e.start("wang")
			before := len(e.pendingTasks())
			err := e.eng.Countersign(ctx, e.taskOf("a", "u1"), "u1", csRule("v1"), true, "")
			if !errors.Is(err, flowx.ErrCountersignUnsupported) {
				t.Fatalf("err = %v, want ErrCountersignUnsupported", err)
			}
			if got := len(e.pendingTasks()); got != before {
				t.Fatalf("pending changed: %d -> %d", before, got)
			}
		})
	}
}

func TestCountersignErrors(t *testing.T) {
	ctx := context.Background()
	newStarted := func(t *testing.T) (*env, string) {
		t.Helper()
		e := newEnv(t, approvalGraph("all", []string{"u1", "u2"}, ``))
		return e, e.start("wang")
	}

	t.Run("unknown task", func(t *testing.T) {
		e, _ := newStarted(t)
		if err := e.eng.Countersign(ctx, "nope", "u1", csRule("v1"), true, ""); !errors.Is(err, flowx.ErrTaskNotFound) {
			t.Fatalf("err = %v, want ErrTaskNotFound", err)
		}
	})
	t.Run("not the assignee", func(t *testing.T) {
		e, _ := newStarted(t)
		if err := e.eng.Countersign(ctx, e.taskOf("a", "u1"), "u2", csRule("v1"), true, ""); !errors.Is(err, flowx.ErrForbidden) {
			t.Fatalf("err = %v, want ErrForbidden", err)
		}
	})
	t.Run("empty target set", func(t *testing.T) {
		e, _ := newStarted(t)
		if err := e.eng.Countersign(ctx, e.taskOf("a", "u1"), "u1", csRule(), true, ""); !errors.Is(err, flowx.ErrCountersignTarget) {
			t.Fatalf("err = %v, want ErrCountersignTarget", err)
		}
	})
	t.Run("target is self", func(t *testing.T) {
		e, _ := newStarted(t)
		if err := e.eng.Countersign(ctx, e.taskOf("a", "u1"), "u1", csRule("u1"), true, ""); !errors.Is(err, flowx.ErrCountersignTarget) {
			t.Fatalf("err = %v, want ErrCountersignTarget", err)
		}
	})
	t.Run("target already has a task on this node", func(t *testing.T) {
		e, _ := newStarted(t)
		if err := e.eng.Countersign(ctx, e.taskOf("a", "u1"), "u1", csRule("u2"), true, ""); !errors.Is(err, flowx.ErrCountersignTarget) {
			t.Fatalf("err = %v, want ErrCountersignTarget", err)
		}
	})
	t.Run("task not pending", func(t *testing.T) {
		e, _ := newStarted(t)
		done := e.taskOf("a", "u1")
		if err := e.approve(done, "u1"); err != nil {
			t.Fatalf("approve: %v", err)
		}
		if err := e.eng.Countersign(ctx, done, "u1", csRule("v1"), true, ""); !errors.Is(err, flowx.ErrTaskNotPending) {
			t.Fatalf("err = %v, want ErrTaskNotPending", err)
		}
	})
	t.Run("finished instance", func(t *testing.T) {
		e, inst := newStarted(t)
		t1 := e.taskOf("a", "u1")
		if err := e.withdraw(inst, "wang"); err != nil {
			t.Fatalf("withdraw: %v", err)
		}
		if err := e.eng.Countersign(ctx, t1, "u1", csRule("v1"), true, ""); !errors.Is(err, flowx.ErrNotRunning) {
			t.Fatalf("err = %v, want ErrNotRunning", err)
		}
	})
	t.Run("repeat countersign", func(t *testing.T) {
		e, _ := newStarted(t)
		u1 := e.taskOf("a", "u1")
		// 后加签:原待办保持 pending,可以再被加签 → 被"单层"守卫拒绝
		if err := e.eng.Countersign(ctx, u1, "u1", csRule("v1"), false, ""); err != nil {
			t.Fatalf("first countersign: %v", err)
		}
		if err := e.eng.Countersign(ctx, u1, "u1", csRule("v2"), false, ""); !errors.Is(err, flowx.ErrCountersignTarget) {
			t.Fatalf("second countersign: err = %v, want ErrCountersignTarget", err)
		}
	})
	t.Run("countersign on a countersigned child", func(t *testing.T) {
		e, _ := newStarted(t)
		u1 := e.taskOf("a", "u1")
		if err := e.eng.Countersign(ctx, u1, "u1", csRule("v1"), true, ""); err != nil {
			t.Fatalf("countersign: %v", err)
		}
		// v1 是前加签出来的孩子(pending),对它再加签 = 嵌套 → 拒绝
		if err := e.eng.Countersign(ctx, e.taskOf("a", "v1"), "v1", csRule("w1"), true, ""); !errors.Is(err, flowx.ErrCountersignTarget) {
			t.Fatalf("err = %v, want ErrCountersignTarget", err)
		}
	})
}

// TestCountersignBlocksTransfer:参与加签的待办不可转交,否则门控永远打不开(死锁)。
func TestCountersignBlocksTransfer(t *testing.T) {
	ctx := context.Background()

	t.Run("parent with children", func(t *testing.T) {
		e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
		e.start("wang")
		u1 := e.taskOf("a", "u1")
		if err := e.eng.Countersign(ctx, u1, "u1", csRule("v1"), false, ""); err != nil {
			t.Fatalf("countersign: %v", err)
		}
		if err := e.eng.Transfer(ctx, u1, "u1", "x", ""); !errors.Is(err, flowx.ErrTransferTarget) {
			t.Fatalf("transfer parent: err = %v, want ErrTransferTarget", err)
		}
	})
	t.Run("child with parent", func(t *testing.T) {
		e := newEnv(t, approvalGraph("all", []string{"u1"}, ``))
		e.start("wang")
		u1 := e.taskOf("a", "u1")
		if err := e.eng.Countersign(ctx, u1, "u1", csRule("v1"), true, ""); err != nil {
			t.Fatalf("countersign: %v", err)
		}
		child := e.taskOf("a", "v1")
		if err := e.eng.Transfer(ctx, child, "v1", "x", ""); !errors.Is(err, flowx.ErrTransferTarget) {
			t.Fatalf("transfer child: err = %v, want ErrTransferTarget", err)
		}
	})
}
