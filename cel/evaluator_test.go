package cel_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/plsenp/flowx"
	"github.com/plsenp/flowx/cel"
	"github.com/plsenp/flowx/executor"
)

func TestBool(t *testing.T) {
	ev := cel.New()
	cases := []struct {
		name string
		expr string
		vars map[string]any
		want bool
	}{
		{"数字大于", "amount > 100", map[string]any{"amount": 200}, true},
		{"数字小于", "amount > 100", map[string]any{"amount": 50}, false},
		{"字符串相等", `level == "vip"`, map[string]any{"level": "vip"}, true},
		{"字符串不等", `level == "vip"`, map[string]any{"level": "normal"}, false},
		{"直接引用布尔变量", "flag", map[string]any{"flag": true}, true},
		{"逻辑与", `amount > 100 && level == "vip"`, map[string]any{"amount": 200, "level": "vip"}, true},
		{"逻辑与不成立", `amount > 100 && level == "vip"`, map[string]any{"amount": 200, "level": "x"}, false},
		{"逻辑或", `level == "vip" || amount > 1000`, map[string]any{"level": "x", "amount": 2000}, true},
		{"取反", `!(amount > 100)`, map[string]any{"amount": 50}, true},
		{"字符串方法", `level.startsWith("vi")`, map[string]any{"level": "vip"}, true},
		{"in 操作符", "level in [\"vip\", \"svip\"]", map[string]any{"level": "svip"}, true},
		{"三目", `amount > 100 ? true : false`, map[string]any{"amount": 200}, true},
		{"整数入参", "amount > 100", map[string]any{"amount": int64(200)}, true},
		{"小数入参", "amount > 100.5", map[string]any{"amount": 100.6}, true},
		{"整数与小数混比", "amount > 100", map[string]any{"amount": 200.0}, true},
		{"json.Number 整数", "amount > 100", map[string]any{"amount": json.Number("200")}, true},
		{"json.Number 小数", "amount > 100", map[string]any{"amount": json.Number("200.5")}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := ev.Bool(c.expr, c.vars)
			if err != nil {
				t.Fatalf("Bool(%q) error: %v", c.expr, err)
			}
			if got != c.want {
				t.Fatalf("Bool(%q) = %v, want %v", c.expr, got, c.want)
			}
		})
	}
}

func TestBoolErrors(t *testing.T) {
	ev := cel.New()
	cases := []struct {
		name string
		expr string
		vars map[string]any
		want error
	}{
		{"语法错", "amount >", map[string]any{"amount": 1}, cel.ErrBadExpression},
		{"引用未声明的变量", "missing > 1", map[string]any{"amount": 1}, cel.ErrBadExpression},
		{"返回数字不是布尔", "amount + 1", map[string]any{"amount": 1}, cel.ErrNotBool},
		{"返回字符串不是布尔", "level", map[string]any{"level": "vip"}, cel.ErrNotBool},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := ev.Bool(c.expr, c.vars)
			if !errors.Is(err, c.want) {
				t.Fatalf("err = %v, want %v", err, c.want)
			}
		})
	}
}

// TestBoolRuntimeTypeMismatch:变量声明宽松(dyn)时,类型错误在运行时才暴露。
func TestBoolRuntimeTypeMismatch(t *testing.T) {
	ev := cel.New()
	// level 是字符串,却拿来和数字比。dyn 环境编译得过,求值时会失败。
	if _, err := ev.Bool("level > 100", map[string]any{"level": "vip"}); err == nil {
		t.Fatal("want error for comparing a string with a number")
	}
}

func TestCheck(t *testing.T) {
	ev := cel.New()
	cases := []struct {
		name string
		expr string
		vars map[string]flowx.VarType
		ok   bool
	}{
		{"用声明过的变量", "amount > 100", map[string]flowx.VarType{"amount": flowx.VarNumber}, true},
		{"字符串比较", `level == "vip"`, map[string]flowx.VarType{"level": flowx.VarString}, true},
		{"布尔变量", "flag", map[string]flowx.VarType{"flag": flowx.VarBool}, true},
		{"多个变量", `amount > 100 && level == "vip"`, map[string]flowx.VarType{
			"amount": flowx.VarNumber, "level": flowx.VarString,
		}, true},
		{"number 与整数字面量", "amount > 100", map[string]flowx.VarType{"amount": flowx.VarNumber}, true},
		{"未声明的变量", "missing > 1", map[string]flowx.VarType{"amount": flowx.VarNumber}, false},
		{"空变量表", "amount > 1", map[string]flowx.VarType{}, false},
		{"类型不匹配", "level > 100", map[string]flowx.VarType{"level": flowx.VarString}, false},
		{"返回非布尔", "amount + 1", map[string]flowx.VarType{"amount": flowx.VarNumber}, false},
		{"语法错", "amount >", map[string]flowx.VarType{"amount": flowx.VarNumber}, false},
		{"未知变量类型", "x > 1", map[string]flowx.VarType{"x": flowx.VarType("object")}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := ev.Check(c.expr, c.vars)
			if c.ok && err != nil {
				t.Fatalf("Check(%q) = %v, want nil", c.expr, err)
			}
			if !c.ok && err == nil {
				t.Fatalf("Check(%q) = nil, want error", c.expr)
			}
		})
	}
}

// TestCheckThenBool:发布时校验通过的表达式,运行时用同类型的值也要能算出结果。
func TestCheckThenBool(t *testing.T) {
	ev := cel.New()
	decl := map[string]flowx.VarType{"amount": flowx.VarNumber, "level": flowx.VarString}
	expr := `amount > 100 && level == "vip"`
	if err := ev.Check(expr, decl); err != nil {
		t.Fatalf("Check: %v", err)
	}
	got, err := ev.Bool(expr, map[string]any{"amount": int64(200), "level": "vip"})
	if err != nil {
		t.Fatalf("Bool: %v", err)
	}
	if !got {
		t.Fatal("Bool = false, want true")
	}
}

// TestConcurrentEval:Evaluator 被多个 Run 共用,必须并发安全(配合 -race 跑)。
func TestConcurrentEval(t *testing.T) {
	ev := cel.New()
	const goroutines, iters = 8, 50

	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				// 故意让不同 goroutine 命中不同的表达式和变量集合,
				// 触发缓存的并发写入
				expr := "amount > 100"
				if i%2 == 0 {
					expr = `level == "vip"`
				}
				if _, err := ev.Bool(expr, map[string]any{"amount": 200, "level": "vip"}); err != nil {
					t.Errorf("Bool(%q): %v", expr, err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

// TestRepeatedEvalIsStable:缓存命中不能改变结果。
func TestRepeatedEvalIsStable(t *testing.T) {
	ev := cel.New()
	expr := `amount > 100 && level == "vip"`
	vars := map[string]any{"amount": 200, "level": "vip"}
	for i := 0; i < 3; i++ {
		got, err := ev.Bool(expr, vars)
		if err != nil || !got {
			t.Fatalf("round %d: got=%v err=%v", i, got, err)
		}
	}
	// 同一表达式换一组值,结果要跟着变(证明没有把第一次的结果缓存住)
	got, err := ev.Bool(expr, map[string]any{"amount": 10, "level": "vip"})
	if err != nil {
		t.Fatalf("Bool: %v", err)
	}
	if got {
		t.Fatal("Bool = true, want false with amount=10")
	}
}

// ───────── 与 Validator 的集成 ─────────

// condDoc 构造 start → condition → {a, b} → end 的图,c→a 的边带 cond 表达式。
func condDoc(cond string, vars ...flowx.VarDef) *flowx.GraphDoc {
	approvalCfg := json.RawMessage(`{"mode":"all","assignee":{"users":["u1"]}}`)
	return &flowx.GraphDoc{
		Variables: vars,
		Nodes: []flowx.NodeDoc{
			{ID: "start", Type: flowx.NodeStart},
			{ID: "c", Type: flowx.NodeCond},
			{ID: "a", Type: "approval", Config: approvalCfg},
			{ID: "b", Type: "approval", Config: approvalCfg},
			{ID: "end", Type: flowx.NodeEnd},
		},
		Edges: []flowx.EdgeDoc{
			{ID: "e1", From: "start", To: "c"},
			{ID: "e2", From: "c", To: "a", Condition: cond},
			{ID: "e3", From: "c", To: "b", Default: true},
			{ID: "e4", From: "a", To: "end"},
			{ID: "e5", From: "b", To: "end"},
		},
	}
}

func newValidator(t *testing.T, ev flowx.Evaluator) *flowx.Validator {
	t.Helper()
	reg, err := flowx.NewRegistry(executor.Defaults()...)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	return flowx.NewValidator(reg, ev)
}

func hasCode(is []flowx.Issue, code string) bool {
	for _, i := range is {
		if i.Code == code {
			return true
		}
	}
	return false
}

// TestValidatorUsesExprChecker:注入 cel 求值器后,发布校验要能提前发现
// 表达式里的问题,而不是等流程跑起来才炸。
func TestValidatorUsesExprChecker(t *testing.T) {
	ev := cel.New()
	val := newValidator(t, ev)
	vars := []flowx.VarDef{{Name: "amount", Type: flowx.VarNumber}}

	t.Run("合法表达式通过", func(t *testing.T) {
		is := val.Validate(condDoc("amount > 100", vars...))
		if hasCode(is, flowx.CodeBadExpression) {
			t.Fatalf("unexpected expression issue: %+v", is)
		}
		if len(is) != 0 {
			t.Fatalf("unexpected issues: %+v", is)
		}
	})

	t.Run("引用未声明的变量", func(t *testing.T) {
		is := val.Validate(condDoc("missing > 100", vars...))
		if !hasCode(is, flowx.CodeBadExpression) {
			t.Fatalf("want %s, got %+v", flowx.CodeBadExpression, is)
		}
	})

	t.Run("类型对不上", func(t *testing.T) {
		doc := condDoc("level > 100", flowx.VarDef{Name: "level", Type: flowx.VarString})
		is := val.Validate(doc)
		if !hasCode(is, flowx.CodeBadExpression) {
			t.Fatalf("want %s, got %+v", flowx.CodeBadExpression, is)
		}
	})

	t.Run("表达式不是布尔", func(t *testing.T) {
		is := val.Validate(condDoc("amount + 1", vars...))
		if !hasCode(is, flowx.CodeBadExpression) {
			t.Fatalf("want %s, got %+v", flowx.CodeBadExpression, is)
		}
	})
}

// ───────── 与条件节点的对接 ─────────

// fakeView 实现 flowx.ReadView,用来直接驱动条件节点,不牵扯数据库。
type fakeView struct{ vars map[string]any }

func (v fakeView) Vars() map[string]any                    { return v.vars }
func (v fakeView) Starter() string                         { return "" }
func (v fakeView) WaitingCount(nodeID, scope string) int   { return 0 }
func (v fakeView) Tasks(tokenID string) []flowx.Task       { return nil }
func (v fakeView) TaskStats(tokenID string) flowx.TaskStat { return flowx.TaskStat{} }

// TestCondNodePicksEdgeWithCEL:把 cel 求值器接进引擎的条件节点,
// 验证它真的按表达式选出了对应的出边(这是 Bool 在真实链路上的用法)。
func TestCondNodePicksEdgeWithCEL(t *testing.T) {
	const graph = `{
	  "nodes":[{"id":"start","type":"start"},{"id":"c","type":"condition"},
	           {"id":"a","type":"x"},{"id":"b","type":"y"},{"id":"end","type":"end"}],
	  "edges":[{"id":"e1","from":"start","to":"c"},
	           {"id":"e_cond","from":"c","to":"a","condition":"amount > 100"},
	           {"id":"e_def","from":"c","to":"b","default":true},
	           {"id":"e4","from":"a","to":"end"},{"id":"e5","from":"b","to":"end"}]
	}`
	g, err := flowx.BuildGraph(&flowx.Definition{
		Key: "t", Version: 1, Name: "t", Graph: json.RawMessage(graph),
	})
	if err != nil {
		t.Fatalf("BuildGraph: %v", err)
	}
	reg, err := flowx.NewRegistry()
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	h, ok := reg.Get(flowx.NodeCond)
	if !ok {
		t.Fatal("condition handler not registered")
	}

	cases := []struct {
		name string
		vars map[string]any
		want string
	}{
		{"条件成立走条件边", map[string]any{"amount": 200}, "e_cond"},
		{"条件不成立走兜底边", map[string]any{"amount": 50}, "e_def"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ec := &flowx.ExecContext{
				Graph: g, View: fakeView{vars: c.vars}, Eval: cel.New(),
				TokenID: "tok1", Now: time.Now(),
			}
			res, err := h.Enter(context.Background(), ec, g.Nodes["c"])
			if err != nil {
				t.Fatalf("Enter: %v", err)
			}
			p, ok := res.Flow.(flowx.Proceed)
			if !ok {
				t.Fatalf("Flow = %#v, want Proceed", res.Flow)
			}
			if p.Edge != c.want {
				t.Fatalf("edge = %q, want %q", p.Edge, c.want)
			}
		})
	}
}

// TestCondNodeFailsOnBadExpression:表达式在运行时算不出来时(比如类型对不上),
// 条件节点要报错而不是随便选一条边。
func TestCondNodeFailsOnBadExpression(t *testing.T) {
	const graph = `{
	  "nodes":[{"id":"start","type":"start"},{"id":"c","type":"condition"},
	           {"id":"a","type":"x"},{"id":"b","type":"y"},{"id":"end","type":"end"}],
	  "edges":[{"id":"e1","from":"start","to":"c"},
	           {"id":"e_cond","from":"c","to":"a","condition":"level > 100"},
	           {"id":"e_def","from":"c","to":"b","default":true},
	           {"id":"e4","from":"a","to":"end"},{"id":"e5","from":"b","to":"end"}]
	}`
	g, err := flowx.BuildGraph(&flowx.Definition{
		Key: "t", Version: 1, Name: "t", Graph: json.RawMessage(graph),
	})
	if err != nil {
		t.Fatalf("BuildGraph: %v", err)
	}
	reg, _ := flowx.NewRegistry()
	h, _ := reg.Get(flowx.NodeCond)

	ec := &flowx.ExecContext{
		Graph: g, View: fakeView{vars: map[string]any{"level": "vip"}}, Eval: cel.New(),
		TokenID: "tok1", Now: time.Now(),
	}
	if _, err := h.Enter(context.Background(), ec, g.Nodes["c"]); err == nil {
		t.Fatal("Enter succeeded, want error: string compared with a number")
	}
}

// TestValidatorWithoutEvaluatorSkipsExprCheck:不注入求值器时跳过表达式检查,
// 不能因为少了它就报一堆错。
func TestValidatorWithoutEvaluatorSkipsExprCheck(t *testing.T) {
	val := newValidator(t, nil)
	is := val.Validate(condDoc("totally bogus (((", flowx.VarDef{Name: "amount", Type: flowx.VarNumber}))
	if hasCode(is, flowx.CodeBadExpression) {
		t.Fatalf("expression check must be skipped without an evaluator: %+v", is)
	}
}
