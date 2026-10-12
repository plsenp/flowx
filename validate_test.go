package flowx_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/plsenp/flowx"
	"github.com/plsenp/flowx/executor"
)

// ───────── 构造图的小工具 ─────────

const okApprovalConfig = `{"mode":"all","assignee":{"type":"user","ids":["u1"]}}`

func nd(id string, typ flowx.NodeType) flowx.NodeDoc { return flowx.NodeDoc{ID: id, Type: typ} }
func ap(id string) flowx.NodeDoc {
	return flowx.NodeDoc{ID: id, Type: executor.NodeApproval, Config: []byte(okApprovalConfig)}
}
func ed(id, from, to string) flowx.EdgeDoc { return flowx.EdgeDoc{ID: id, From: from, To: to} }
func cd(id, from, to, expr string) flowx.EdgeDoc {
	return flowx.EdgeDoc{ID: id, From: from, To: to, Condition: expr}
}
func df(id, from, to string) flowx.EdgeDoc {
	return flowx.EdgeDoc{ID: id, From: from, To: to, Default: true}
}

// nestedDoc 构造 levels 层嵌套的并行:f1 -> [f2, y1],f2 -> [f3, y2] ...,最内层 f_n -> [x, y_n]。
func nestedDoc(levels int) *flowx.GraphDoc {
	d := &flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("e", flowx.NodeEnd), ap("x")}}
	d.Edges = append(d.Edges, ed("e_s", "s", "f1"))
	for i := 1; i <= levels; i++ {
		f, j, y := fmt.Sprintf("f%d", i), fmt.Sprintf("j%d", i), fmt.Sprintf("y%d", i)
		d.Nodes = append(d.Nodes, nd(f, flowx.NodeFork), nd(j, flowx.NodeJoin), ap(y))
		d.Edges = append(d.Edges, ed("ey"+f, f, y), ed("ej"+y, y, j))
		next := "x"
		if i < levels {
			next = fmt.Sprintf("f%d", i+1)
		}
		d.Edges = append(d.Edges, ed("en"+f, f, next))
	}
	d.Edges = append(d.Edges, ed("ex", "x", fmt.Sprintf("j%d", levels)))
	for i := levels; i > 1; i-- {
		d.Edges = append(d.Edges, ed(fmt.Sprintf("ej%d", i), fmt.Sprintf("j%d", i), fmt.Sprintf("j%d", i-1)))
	}
	d.Edges = append(d.Edges, ed("eend", "j1", "e"))
	return d
}

func hasCode(is []flowx.Issue, code string) bool {
	for _, i := range is {
		if i.Code == code {
			return true
		}
	}
	return false
}

func codesOf(is []flowx.Issue) string {
	var cs []string
	for _, i := range is {
		cs = append(cs, i.Code+"("+i.NodeID+i.EdgeID+")")
	}
	return strings.Join(cs, ", ")
}

func newTestValidator(t *testing.T, eval flowx.Evaluator) *flowx.Validator {
	t.Helper()
	reg, err := flowx.NewRegistry(executor.Defaults()...)
	if err != nil {
		t.Fatal(err)
	}
	return flowx.NewValidator(reg, eval)
}

// fakeEval 同时实现 Evaluator 和 ExprChecker;含 "BAD" 的表达式视为非法。
type fakeEval struct{}

func (fakeEval) Bool(string, map[string]any) (bool, error) { return false, nil }
func (fakeEval) Check(expr string, _ map[string]flowx.VarType) error {
	if strings.Contains(expr, "BAD") {
		return errors.New("syntax error")
	}
	return nil
}

// ───────── Registry:保留原语不可被业务 handler 顶替 ─────────

// reservedHijack 试图注册一个 Type()=="fork" 的业务 handler。
type reservedHijack struct{}

func (reservedHijack) Type() flowx.NodeType { return flowx.NodeFork }
func (reservedHijack) Enter(context.Context, *flowx.ExecContext, *flowx.Node) (flowx.Result, error) {
	return flowx.Result{}, nil
}

func TestRegistryRejectsReservedType(t *testing.T) {
	// 即使只传这个 handler(没带 Defaults),原语也已自动内置;
	// 业务方占用保留类型必须被直接拒绝,而不是静默替换拓扑语义。
	_, err := flowx.NewRegistry(reservedHijack{})
	if err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("want reserved-type registration error, got %v", err)
	}

	// 正常组合(原语 + 业务)应当成功,且五个原语都在。
	reg, err := flowx.NewRegistry(executor.Defaults()...)
	if err != nil {
		t.Fatal(err)
	}
	for _, typ := range []flowx.NodeType{flowx.NodeStart, flowx.NodeEnd, flowx.NodeCond, flowx.NodeFork, flowx.NodeJoin, executor.NodeApproval} {
		if !reg.Has(typ) {
			t.Errorf("registry missing handler for %q", typ)
		}
	}
}

// ───────── 合法的图 ─────────

func TestValidateAcceptsValidGraphs(t *testing.T) {
	cases := map[string]*flowx.GraphDoc{
		"线性": {
			Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), ap("a"), nd("e", flowx.NodeEnd)},
			Edges: []flowx.EdgeDoc{ed("1", "s", "a"), ed("2", "a", "e")},
		},
		"基本 fork/join": {
			Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f", flowx.NodeFork), ap("a"), ap("b"), nd("j", flowx.NodeJoin), nd("e", flowx.NodeEnd)},
			Edges: []flowx.EdgeDoc{ed("1", "s", "f"), ed("2", "f", "a"), ed("3", "f", "b"), ed("4", "a", "j"), ed("5", "b", "j"), ed("6", "j", "e")},
		},
		"空分支(fork 直连 join)": {
			Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f", flowx.NodeFork), ap("a"), nd("j", flowx.NodeJoin), nd("e", flowx.NodeEnd)},
			Edges: []flowx.EdgeDoc{ed("1", "s", "f"), ed("2", "f", "a"), ed("3", "f", "j"), ed("4", "a", "j"), ed("5", "j", "e")},
		},
		"分支内条件,两条路都直连 join": {
			Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f", flowx.NodeFork), nd("c", flowx.NodeCond), ap("x"), ap("y"), ap("b"), nd("j", flowx.NodeJoin), nd("e", flowx.NodeEnd)},
			Edges: []flowx.EdgeDoc{
				ed("1", "s", "f"), ed("2", "f", "c"), ed("3", "f", "b"),
				cd("4", "c", "x", "amount > 1"), df("5", "c", "y"),
				ed("6", "x", "j"), ed("7", "y", "j"), ed("8", "b", "j"), ed("9", "j", "e"),
			},
		},
		"顶层条件后汇合到普通节点": {
			Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("c", flowx.NodeCond), ap("x"), ap("y"), ap("m"), nd("e", flowx.NodeEnd)},
			Edges: []flowx.EdgeDoc{ed("1", "s", "c"), cd("2", "c", "x", "amount > 1"), df("3", "c", "y"), ed("4", "x", "m"), ed("5", "y", "m"), ed("6", "m", "e")},
		},
		"顶层条件分支直接走向不同的 End": {
			Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("c", flowx.NodeCond), ap("x"), nd("e1", flowx.NodeEnd), nd("e2", flowx.NodeEnd)},
			Edges: []flowx.EdgeDoc{ed("1", "s", "c"), cd("2", "c", "x", "amount > 1"), df("3", "c", "e2"), ed("4", "x", "e1")},
		},
		"嵌套 4 层(上限)": nestedDoc(4),
	}
	v := newTestValidator(t, fakeEval{})
	for name, doc := range cases {
		t.Run(name, func(t *testing.T) {
			if is := v.Validate(doc); len(is) != 0 {
				t.Fatalf("expected no issues, got: %s", codesOf(is))
			}
		})
	}
}

// ───────── 非法的图:每个用例必须报出指定的类型码 ─────────

func TestValidateRejects(t *testing.T) {
	cases := []struct {
		name string
		doc  *flowx.GraphDoc
		want string
	}{
		{"没有 End",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), ap("a")}, Edges: []flowx.EdgeDoc{ed("1", "s", "a")}},
			flowx.CodeNoEnd},
		{"没有 Start",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{ap("a"), nd("e", flowx.NodeEnd)}, Edges: []flowx.EdgeDoc{ed("1", "a", "e")}},
			flowx.CodeNoStart},
		{"多个 Start",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s1", flowx.NodeStart), nd("s2", flowx.NodeStart), nd("e", flowx.NodeEnd)}, Edges: []flowx.EdgeDoc{ed("1", "s1", "e"), ed("2", "s2", "e")}},
			flowx.CodeMultipleStart},
		{"未注册的节点类型",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("x", "mystery"), nd("e", flowx.NodeEnd)}, Edges: []flowx.EdgeDoc{ed("1", "s", "x"), ed("2", "x", "e")}},
			flowx.CodeUnknownNodeType},
		{"审批节点配置非法",
			&flowx.GraphDoc{
				Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), {ID: "a", Type: executor.NodeApproval, Config: []byte(`{"mode":"ratio","ratio_percent":0,"assignee":{"type":"user"}}`)}, nd("e", flowx.NodeEnd)},
				Edges: []flowx.EdgeDoc{ed("1", "s", "a"), ed("2", "a", "e")}},
			flowx.CodeBadConfig},
		{"条件节点缺少默认边",
			&flowx.GraphDoc{
				Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("c", flowx.NodeCond), ap("a"), ap("b"), nd("e", flowx.NodeEnd)},
				Edges: []flowx.EdgeDoc{ed("1", "s", "c"), cd("2", "c", "a", "x > 1"), cd("3", "c", "b", "x < 1"), ed("4", "a", "e"), ed("5", "b", "e")}},
			flowx.CodeDefaultEdge},
		{"条件边缺少表达式",
			&flowx.GraphDoc{
				Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("c", flowx.NodeCond), ap("a"), nd("e", flowx.NodeEnd)},
				Edges: []flowx.EdgeDoc{ed("1", "s", "c"), ed("2", "c", "a"), df("3", "c", "e"), ed("4", "a", "e")}},
			flowx.CodeMissingCond},
		{"普通节点的出边带了条件",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), ap("a"), nd("e", flowx.NodeEnd)}, Edges: []flowx.EdgeDoc{cd("1", "s", "a", "x > 1"), ed("2", "a", "e")}},
			flowx.CodeEdgeCondition},
		{"成环",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), ap("a"), ap("b"), nd("e", flowx.NodeEnd)}, Edges: []flowx.EdgeDoc{ed("1", "s", "a"), ed("2", "a", "b"), ed("3", "b", "a"), ed("4", "b", "e")}},
			flowx.CodeCycle},
		{"节点不可达",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), ap("a"), ap("z"), nd("e", flowx.NodeEnd)}, Edges: []flowx.EdgeDoc{ed("1", "s", "a"), ed("2", "a", "e"), ed("3", "z", "e")}},
			flowx.CodeUnreachable},
		{"悬空的边",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("e", flowx.NodeEnd)}, Edges: []flowx.EdgeDoc{ed("1", "s", "e"), ed("2", "s", "nowhere")}},
			flowx.CodeDanglingEdge},
		{"重复的节点 id",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), ap("a"), ap("a"), nd("e", flowx.NodeEnd)}, Edges: []flowx.EdgeDoc{ed("1", "s", "a"), ed("2", "a", "e")}},
			flowx.CodeDuplicateID},
		{"变量类型未知",
			&flowx.GraphDoc{Variables: []flowx.VarDef{{Name: "amount", Type: "int"}}, Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("e", flowx.NodeEnd)}, Edges: []flowx.EdgeDoc{ed("1", "s", "e")}},
			flowx.CodeBadVariable},
		{"fork 没有对应的 join",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f", flowx.NodeFork), ap("a"), ap("b"), nd("e", flowx.NodeEnd)},
				Edges: []flowx.EdgeDoc{ed("1", "s", "f"), ed("2", "f", "a"), ed("3", "f", "b"), ed("4", "a", "e"), ed("5", "b", "e")}},
			flowx.CodeForkJoin},
		{"并行区域内出现 End",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f", flowx.NodeFork), ap("a"), ap("b"), nd("j", flowx.NodeJoin), nd("e", flowx.NodeEnd), nd("e2", flowx.NodeEnd)},
				Edges: []flowx.EdgeDoc{ed("1", "s", "f"), ed("2", "f", "a"), ed("3", "f", "b"), ed("4", "a", "j"), ed("5", "b", "e2"), ed("6", "j", "e")}},
			flowx.CodeEndInParallel},
		{"两个并行分支汇入同一个普通节点",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f", flowx.NodeFork), ap("a"), ap("b"), ap("m"), nd("j", flowx.NodeJoin), nd("e", flowx.NodeEnd)},
				Edges: []flowx.EdgeDoc{ed("1", "s", "f"), ed("2", "f", "a"), ed("3", "f", "b"), ed("4", "a", "m"), ed("5", "b", "m"), ed("6", "m", "j"), ed("7", "j", "e")}},
			flowx.CodeForkJoin},
		{"两个分支汇入不同的 join",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f", flowx.NodeFork), ap("a"), ap("b"), nd("j1", flowx.NodeJoin), nd("j2", flowx.NodeJoin), nd("e", flowx.NodeEnd)},
				Edges: []flowx.EdgeDoc{ed("1", "s", "f"), ed("2", "f", "a"), ed("3", "f", "b"), ed("4", "a", "j1"), ed("5", "b", "j2"), ed("6", "j1", "e"), ed("7", "j2", "e")}},
			flowx.CodeForkJoin},
		{"孤立的 join",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), ap("a"), nd("j", flowx.NodeJoin), nd("e", flowx.NodeEnd)}, Edges: []flowx.EdgeDoc{ed("1", "s", "a"), ed("2", "a", "j"), ed("3", "j", "e")}},
			flowx.CodeJoinUnpaired},
		{"内层分支跳过内层 join 直达外层 join",
			&flowx.GraphDoc{Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f1", flowx.NodeFork), nd("f2", flowx.NodeFork), ap("a"), ap("b"), ap("c"), nd("j2", flowx.NodeJoin), nd("j1", flowx.NodeJoin), nd("e", flowx.NodeEnd)},
				Edges: []flowx.EdgeDoc{ed("1", "s", "f1"), ed("2", "f1", "f2"), ed("3", "f1", "c"), ed("4", "f2", "a"), ed("5", "f2", "b"),
					ed("6", "a", "j2"), ed("7", "b", "j1"), ed("8", "c", "j1"), ed("9", "j2", "j1"), ed("10", "j1", "e")}},
			flowx.CodeForkJoin},
		{"并行嵌套超过 4 层", nestedDoc(5), flowx.CodeForkDepth},
	}
	v := newTestValidator(t, nil)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			is := v.Validate(c.doc)
			if !hasCode(is, c.want) {
				t.Fatalf("want issue %q, got: [%s]", c.want, codesOf(is))
			}
		})
	}
}

// 一个 fork 配对失败时,不应该再连带报出一堆"join 没有配对 fork"。
func TestValidateNoCascadingJoinNoise(t *testing.T) {
	doc := &flowx.GraphDoc{
		Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f", flowx.NodeFork), ap("a"), ap("b"), nd("j1", flowx.NodeJoin), nd("j2", flowx.NodeJoin), nd("e", flowx.NodeEnd)},
		Edges: []flowx.EdgeDoc{ed("1", "s", "f"), ed("2", "f", "a"), ed("3", "f", "b"), ed("4", "a", "j1"), ed("5", "b", "j2"), ed("6", "j1", "e"), ed("7", "j2", "e")},
	}
	is := newTestValidator(t, nil).Validate(doc)
	if hasCode(is, flowx.CodeJoinUnpaired) {
		t.Fatalf("join_unpaired is a cascading error and should be suppressed, got: [%s]", codesOf(is))
	}
}

// ───────── 条件表达式检查 ─────────

func TestValidateExpressions(t *testing.T) {
	doc := func(expr string) *flowx.GraphDoc {
		return &flowx.GraphDoc{
			Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("c", flowx.NodeCond), ap("a"), nd("e", flowx.NodeEnd)},
			Edges: []flowx.EdgeDoc{ed("1", "s", "c"), cd("2", "c", "a", expr), df("3", "c", "e"), ed("4", "a", "e")},
		}
	}
	if is := newTestValidator(t, fakeEval{}).Validate(doc("amount > 1")); len(is) != 0 {
		t.Fatalf("valid expression rejected: [%s]", codesOf(is))
	}
	if is := newTestValidator(t, fakeEval{}).Validate(doc("BAD ==")); !hasCode(is, flowx.CodeBadExpression) {
		t.Fatalf("invalid expression not detected: [%s]", codesOf(is))
	}
	// 没有 Evaluator(或它没实现 ExprChecker)时跳过表达式检查,不能 panic
	if is := newTestValidator(t, nil).Validate(doc("BAD ==")); hasCode(is, flowx.CodeBadExpression) {
		t.Fatalf("expression check should be skipped without an ExprChecker")
	}
}

// ───────── BuildGraph ─────────

func TestBuildGraph(t *testing.T) {
	doc := &flowx.GraphDoc{
		Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f", flowx.NodeFork), ap("a"), ap("b"), nd("j", flowx.NodeJoin), nd("e", flowx.NodeEnd)},
		Edges: []flowx.EdgeDoc{ed("1", "s", "f"), ed("2", "f", "a"), ed("3", "f", "b"), ed("4", "a", "j"), ed("5", "b", "j"), ed("6", "j", "e")},
	}
	raw, _ := json.Marshal(doc)
	g, err := flowx.BuildGraph(&flowx.Definition{Key: "k", Version: 3, Name: "demo", Graph: raw})
	if err != nil {
		t.Fatal(err)
	}
	if g.Key != "k" || g.Version != 3 || g.Name != "demo" || g.StartID != "s" {
		t.Errorf("unexpected graph header: %+v", g)
	}
	if g.ForkOf["j"] != "f" {
		t.Errorf("ForkOf[j] = %q, want f", g.ForkOf["j"])
	}
	if len(g.Out["f"]) != 2 || len(g.In["j"]) != 2 {
		t.Errorf("adjacency not built: out(f)=%d in(j)=%d", len(g.Out["f"]), len(g.In["j"]))
	}
}

func TestBuildGraphSortsOutEdgesByPriority(t *testing.T) {
	doc := &flowx.GraphDoc{
		Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("c", flowx.NodeCond), ap("a"), nd("e", flowx.NodeEnd)},
		Edges: []flowx.EdgeDoc{
			ed("1", "s", "c"),
			{ID: "late", From: "c", To: "a", Condition: "x > 1", Priority: 2},
			{ID: "first", From: "c", To: "e", Default: true, Priority: 1},
			ed("4", "a", "e"),
		},
	}
	raw, _ := json.Marshal(doc)
	g, err := flowx.BuildGraph(&flowx.Definition{Key: "k", Version: 1, Graph: raw})
	if err != nil {
		t.Fatal(err)
	}
	if got := g.Out["c"][0].ID; got != "first" {
		t.Errorf("out edges should be sorted by priority, first = %q", got)
	}
}

func TestBuildGraphRejectsBrokenDefinition(t *testing.T) {
	doc := &flowx.GraphDoc{ // fork 没有 join:库里不该有这种数据,出现了就要明确报错
		Nodes: []flowx.NodeDoc{nd("s", flowx.NodeStart), nd("f", flowx.NodeFork), ap("a"), ap("b"), nd("e", flowx.NodeEnd)},
		Edges: []flowx.EdgeDoc{ed("1", "s", "f"), ed("2", "f", "a"), ed("3", "f", "b"), ed("4", "a", "e"), ed("5", "b", "e")},
	}
	raw, _ := json.Marshal(doc)
	_, err := flowx.BuildGraph(&flowx.Definition{Key: "k", Version: 1, Graph: raw})
	var ve *flowx.ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("want *ValidationError, got %v", err)
	}
}

func TestParseGraphDocRejectsUnknownFieldsAndTrailingData(t *testing.T) {
	for name, raw := range map[string]string{
		"未知字段":  `{"nodes":[],"edges":[],"bogus":1}`,
		"拼错的字段": `{"nodes":[],"edges":[{"id":"1","from":"a","to":"b","defualt":true}]}`,
		"语法错误":  `{"nodes":`,
		"多余内容":  `{"nodes":[],"edges":[]} {}`,
	} {
		if _, err := flowx.ParseGraphDoc([]byte(raw)); !errors.Is(err, flowx.ErrInvalidGraphJSON) {
			t.Errorf("%s: want ErrInvalidGraphJSON, got %v", name, err)
		}
	}
}
