package flowx

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// 校验问题的类型码。前端设计器可以按 Code 做定位和高亮,所以这些值是对外契约,不要随意改名。
const (
	CodeEmptyID         = "empty_id"
	CodeDuplicateID     = "duplicate_id"
	CodeDanglingEdge    = "dangling_edge"
	CodeNoStart         = "no_start"
	CodeMultipleStart   = "multiple_start"
	CodeNoEnd           = "no_end"
	CodeUnknownNodeType = "unknown_node_type"
	CodeBadConfig       = "bad_config"
	CodeBadDegree       = "bad_degree"
	CodeEdgeCondition   = "edge_condition"
	CodeDefaultEdge     = "default_edge"
	CodeMissingCond     = "missing_condition"
	CodeBadExpression   = "bad_expression"
	CodeCycle           = "cycle"
	CodeUnreachable     = "unreachable"
	CodeDeadEnd         = "dead_end"
	CodeForkJoin        = "fork_join"
	CodeEndInParallel   = "end_in_parallel"
	CodeJoinUnpaired    = "join_unpaired"
	CodeForkDepth       = "fork_depth"
	CodeBadVariable     = "bad_variable"
	CodeBadForm         = "bad_form"
)

// Issue 是一条校验问题。NodeID / EdgeID 指出问题位置,设计器据此高亮。
type Issue struct {
	Code    string `json:"code"`
	NodeID  string `json:"node_id,omitempty"`
	EdgeID  string `json:"edge_id,omitempty"`
	Message string `json:"message"`
}

// ValidationError 携带全部问题。发布失败时一次性返回所有问题,
// 而不是修一个、报下一个——这对设计器的体验很重要。
type ValidationError struct{ Issues []Issue }

func (e *ValidationError) Error() string {
	if len(e.Issues) == 0 {
		return "workflow: invalid definition"
	}
	return fmt.Sprintf("workflow: invalid definition (%d issue(s)), first: %s", len(e.Issues), e.Issues[0].Message)
}

type issueList []Issue

func (l *issueList) add(code, nodeID, edgeID, format string, args ...any) {
	*l = append(*l, Issue{Code: code, NodeID: nodeID, EdgeID: edgeID, Message: fmt.Sprintf(format, args...)})
}

func dedupeIssues(in []Issue) []Issue {
	seen := make(map[Issue]bool, len(in))
	out := make([]Issue, 0, len(in))
	for _, is := range in {
		if !seen[is] {
			seen[is] = true
			out = append(out, is)
		}
	}
	return out
}

func finalize(is issueList) []Issue {
	out := dedupeIssues(is)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		switch {
		case a.NodeID != b.NodeID:
			return a.NodeID < b.NodeID
		case a.EdgeID != b.EdgeID:
			return a.EdgeID < b.EdgeID
		case a.Code != b.Code:
			return a.Code < b.Code
		}
		return a.Message < b.Message
	})
	return out
}

// ExprChecker 是可选能力:在发布时编译条件表达式,提前发现语法错误和未声明的变量。
// Validator 通过类型断言判断 Evaluator 是否实现了它;没有实现则跳过表达式检查。
// vars 是流程里声明的变量(名称 → 类型),实现应当把它们作为类型环境,
// 这样引用未声明变量、类型不匹配的表达式会在这里被拦下,而不是运行时卡住流程。
type ExprChecker interface {
	Check(expr string, vars map[string]VarType) error
}

// Validator 在发布时检查流程定义。
//
// 它需要知道 start / end / condition / fork / join 这五种结构性节点的拓扑含义
// (入度出度、条件边、配对),这是图分析本身的需要;运行时引擎不依赖这些知识。
// 业务节点(审批、抄送等)通过 Registry 和 ConfigValidator 以通用方式处理。
type Validator struct {
	reg  *Registry
	eval Evaluator // 可为 nil;若实现了 ExprChecker 则用于检查条件表达式
}

func NewValidator(reg *Registry, eval Evaluator) *Validator {
	return &Validator{reg: reg, eval: eval}
}

// Validate 返回全部问题;空切片表示通过。
func (v *Validator) Validate(doc *GraphDoc) []Issue {
	var is issueList

	vars := checkVariables(doc, &is)
	checkForm(doc, &is)

	g, idx := buildIndex(doc, "", 0)
	is = append(is, idx...)
	if len(idx) > 0 {
		// 重复 id、悬空边这类结构性错误会让后续分析失去意义,先修它们
		return finalize(is)
	}

	v.checkNodes(doc, &is)
	checkTopology(doc, g, &is)
	v.checkExpressions(doc, g, vars, &is)

	if cyc := findCycle(doc, g); len(cyc) > 0 {
		is.add(CodeCycle, cyc[0], "", "graph has a cycle involving: %s", strings.Join(cyc, ", "))
		return finalize(is) // 有环时可达性和配对分析没有意义
	}
	checkReachability(doc, g, &is)
	is = append(is, matchForks(g)...)
	return finalize(is)
}

// ───────── 变量与表单 ─────────

var identRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func checkVariables(doc *GraphDoc, is *issueList) map[string]VarType {
	vars := make(map[string]VarType, len(doc.Variables))
	for _, d := range doc.Variables {
		if !identRe.MatchString(d.Name) {
			is.add(CodeBadVariable, "", "", "invalid variable name %q: use letters, digits and underscores, not starting with a digit", d.Name)
			continue
		}
		if _, dup := vars[d.Name]; dup {
			is.add(CodeBadVariable, "", "", "variable %q is declared more than once", d.Name)
			continue
		}
		if d.Type != VarString && d.Type != VarNumber && d.Type != VarBool {
			is.add(CodeBadVariable, "", "", "variable %q has unknown type %q (want string, number or bool)", d.Name, d.Type)
			continue
		}
		vars[d.Name] = d.Type
	}
	return vars
}

func checkForm(doc *GraphDoc, is *issueList) {
	if f := doc.Form; f != nil && (f.Key == "" || f.Version <= 0) {
		is.add(CodeBadForm, "", "", "form reference needs a key and a positive version")
	}
}

// ───────── 节点:类型与配置 ─────────

func (v *Validator) checkNodes(doc *GraphDoc, is *issueList) {
	for _, n := range doc.Nodes {
		h, ok := v.reg.Get(n.Type)
		if !ok {
			is.add(CodeUnknownNodeType, n.ID, "", "no handler registered for node type %q", n.Type)
			continue
		}
		if cv, ok := h.(ConfigValidator); ok {
			if err := cv.Validate(n.Config); err != nil {
				is.add(CodeBadConfig, n.ID, "", "invalid config: %v", err)
			}
		}
	}
}

// ───────── 拓扑:入度、出度、条件边 ─────────

func checkTopology(doc *GraphDoc, g *Graph, is *issueList) {
	starts, ends := 0, 0
	for _, n := range doc.Nodes {
		in, out := g.In[n.ID], g.Out[n.ID]
		switch n.Type {
		case NodeStart:
			starts++
			if len(in) != 0 {
				is.add(CodeBadDegree, n.ID, "", "start node must not have incoming edges")
			}
			wantOneOut(is, n.ID, out)
			noConditions(is, n.ID, out) // start 只有唯一出边,带条件只会被静默忽略
		case NodeEnd:
			ends++
			if len(out) != 0 {
				is.add(CodeBadDegree, n.ID, "", "end node must not have outgoing edges")
			}
		case NodeCond:
			checkCondition(is, n.ID, out)
		case NodeFork:
			if len(out) < 2 {
				is.add(CodeBadDegree, n.ID, "", "fork node needs at least 2 outgoing edges, has %d", len(out))
			}
			noConditions(is, n.ID, out)
		case NodeJoin:
			wantOneOut(is, n.ID, out)
			if len(in) < 2 {
				is.add(CodeBadDegree, n.ID, "", "join node needs at least 2 incoming edges, has %d", len(in))
			}
			noConditions(is, n.ID, out)
		default: // 审批、抄送等业务节点:恰好一条出边
			wantOneOut(is, n.ID, out)
			noConditions(is, n.ID, out)
		}
	}

	switch {
	case starts == 0:
		is.add(CodeNoStart, "", "", "graph needs exactly one start node, found none")
	case starts > 1:
		for _, n := range doc.Nodes {
			if n.Type == NodeStart {
				is.add(CodeMultipleStart, n.ID, "", "graph needs exactly one start node, found %d", starts)
			}
		}
	}
	if ends == 0 {
		is.add(CodeNoEnd, "", "", "graph needs at least one end node")
	}
}

func wantOneOut(is *issueList, id string, out []*Edge) {
	if len(out) != 1 {
		is.add(CodeBadDegree, id, "", "node needs exactly one outgoing edge, has %d", len(out))
	}
}

// 只有条件节点的出边可以带条件或标记为默认边:
// 其他节点的出边带了条件,运行时引擎并不会去求值,这是个静默的误配置。
func noConditions(is *issueList, id string, out []*Edge) {
	for _, e := range out {
		if e.Condition != "" || e.IsDefault {
			is.add(CodeEdgeCondition, id, e.ID, "only edges leaving a condition node may carry a condition or be marked as default")
		}
	}
}

func checkCondition(is *issueList, id string, out []*Edge) {
	if len(out) < 2 {
		is.add(CodeBadDegree, id, "", "condition node needs at least 2 outgoing edges, has %d", len(out))
	}
	defaults := 0
	for _, e := range out {
		switch {
		case e.IsDefault:
			defaults++
			if e.Condition != "" {
				is.add(CodeDefaultEdge, id, e.ID, "the default edge must not have a condition")
			}
		case strings.TrimSpace(e.Condition) == "":
			is.add(CodeMissingCond, id, e.ID, "a non-default edge of a condition node needs a condition expression")
		}
	}
	switch {
	case defaults == 0:
		// 没有兜底边,所有条件都不满足时流程会卡死
		is.add(CodeDefaultEdge, id, "", "condition node needs a default edge, otherwise the flow gets stuck when no condition matches")
	case defaults > 1:
		is.add(CodeDefaultEdge, id, "", "condition node has %d default edges, it needs exactly one", defaults)
	}
}

// ───────── 条件表达式 ─────────

func (v *Validator) checkExpressions(doc *GraphDoc, g *Graph, vars map[string]VarType, is *issueList) {
	chk, ok := v.eval.(ExprChecker) // v.eval 为 nil 接口时断言得到 ok=false,不会 panic
	if !ok {
		return
	}
	for _, n := range doc.Nodes {
		if n.Type != NodeCond {
			continue
		}
		for _, e := range g.Out[n.ID] {
			if e.IsDefault || strings.TrimSpace(e.Condition) == "" {
				continue
			}
			if err := chk.Check(e.Condition, vars); err != nil {
				is.add(CodeBadExpression, n.ID, e.ID, "invalid condition %q: %v", e.Condition, err)
			}
		}
	}
}

// ───────── 无环与可达性 ─────────

// findCycle 用拓扑排序(Kahn)检测环,返回环上及环下游的节点。
func findCycle(doc *GraphDoc, g *Graph) []string {
	indeg := make(map[string]int, len(doc.Nodes))
	var queue []string
	for _, n := range doc.Nodes {
		indeg[n.ID] = len(g.In[n.ID])
		if indeg[n.ID] == 0 {
			queue = append(queue, n.ID)
		}
	}
	done := 0
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		done++
		for _, e := range g.Out[id] {
			if indeg[e.To]--; indeg[e.To] == 0 {
				queue = append(queue, e.To)
			}
		}
	}
	if done == len(doc.Nodes) {
		return nil
	}
	var rest []string
	for _, n := range doc.Nodes {
		if indeg[n.ID] > 0 {
			rest = append(rest, n.ID)
		}
	}
	return rest
}

func reachable(from []string, next func(string) []string) map[string]bool {
	seen := map[string]bool{}
	stack := append([]string(nil), from...)
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[n] {
			continue
		}
		seen[n] = true
		stack = append(stack, next(n)...)
	}
	return seen
}

// checkReachability 检查:从 start 出发能到达每个节点;每个节点都能到达某个 end。
func checkReachability(doc *GraphDoc, g *Graph, is *issueList) {
	if g.StartID == "" {
		return // 起点数量不对已经报过了
	}
	fwd := reachable([]string{g.StartID}, func(id string) []string {
		out := g.Out[id]
		ts := make([]string, len(out))
		for i, e := range out {
			ts[i] = e.To
		}
		return ts
	})

	var ends []string
	for _, n := range doc.Nodes {
		if n.Type == NodeEnd {
			ends = append(ends, n.ID)
		}
	}
	bwd := reachable(ends, func(id string) []string {
		in := g.In[id]
		ss := make([]string, len(in))
		for i, e := range in {
			ss[i] = e.From
		}
		return ss
	})

	for _, n := range doc.Nodes {
		switch {
		case !fwd[n.ID]:
			is.add(CodeUnreachable, n.ID, "", "node cannot be reached from the start node")
		case !bwd[n.ID]:
			is.add(CodeDeadEnd, n.ID, "", "no path from this node leads to an end node")
		}
	}
}
