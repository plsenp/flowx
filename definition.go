package flowx

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
)

// maxForkDepth 限制并行嵌套层数。token 的 scope 每经过一个 fork 追加一段 ID,
// wf_token.scope 是 VARCHAR(255);按 26 字符的 ULID 估算,4 层约 107 字符,留有余量。
const maxForkDepth = 4

// ═══════════════════════════ 存储格式 ═══════════════════════════
//
// GraphDoc 是 wf_definition.graph / wf_definition_draft.graph 里的 JSON 文档。
// 它和运行时的 Graph 是两回事:文档是"设计时冻结的数据",Graph 是加载后构建的索引。
// 把两者分开,运行时结构的调整就不会影响已发布的数据。

type GraphDoc struct {
	Variables []VarDef  `json:"variables,omitempty"`
	Form      *FormRef  `json:"form,omitempty"`
	Nodes     []NodeDoc `json:"nodes"`
	Edges     []EdgeDoc `json:"edges"`
}

type VarType string

const (
	VarString VarType = "string"
	VarNumber VarType = "number"
	VarBool   VarType = "bool"
)

// VarDef 声明一个流程变量。声明让条件表达式能在发布时做类型检查,
// 也让发起流程时能按类型校验并转换表单输入。
type VarDef struct {
	Name     string  `json:"name"`
	Type     VarType `json:"type"`
	Required bool    `json:"required,omitempty"`
}

// FormRef 只存表单的引用,不存表单本身,但必须钉住版本:
// 表单改版后,旧版流程定义配上新版表单,变量名和类型就对不上了。
type FormRef struct {
	Key     string `json:"key"`
	Version int    `json:"version"`
}

type NodeDoc struct {
	ID     string          `json:"id"`
	Type   NodeType        `json:"type"`
	Name   string          `json:"name,omitempty"`
	Config json.RawMessage `json:"config,omitempty"` // 由各 handler 自己解析和校验
}

type EdgeDoc struct {
	ID        string `json:"id"`
	From      string `json:"from"`
	To        string `json:"to"`
	Condition string `json:"condition,omitempty"`
	Default   bool   `json:"default,omitempty"`
	Priority  int    `json:"priority,omitempty"`
}

// ParseGraphDoc 解析并做语法级校验:JSON 合法、没有未知字段、没有多余内容。
// 注意它不要求图"完整"——草稿可以是半成品,完整性由 Validator 在发布时检查。
// config 内部是各节点自己的格式,这里不检查。
func ParseGraphDoc(raw []byte) (*GraphDoc, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields() // 拼错字段名(比如 "defualt")要立刻报错,而不是被悄悄忽略
	var doc GraphDoc
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidGraphJSON, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: unexpected data after the top-level value", ErrInvalidGraphJSON)
	}
	return &doc, nil
}

// ═══════════════════════════ 构建运行时 Graph ═══════════════════════════

// BuildGraph 把已发布的定义构建成运行时的 Graph。
// 已发布的定义在发布时已通过完整校验,这里只做构建所必需的检查
// (索引、fork/join 配对),任何失败都说明库里的数据被破坏了。
func BuildGraph(def *Definition) (*Graph, error) {
	doc, err := ParseGraphDoc(def.Graph)
	if err != nil {
		return nil, err
	}
	g, issues := buildIndex(doc, def.Key, def.Version)
	if len(issues) == 0 && g.StartID == "" {
		issues = append(issues, Issue{Code: CodeNoStart, Message: "graph must have exactly one start node"})
	}
	if len(issues) == 0 {
		issues = matchForks(g)
	}
	if len(issues) > 0 {
		return nil, &ValidationError{Issues: issues}
	}
	g.Name = def.Name
	return g, nil
}

// buildIndex 构建 Out / In 邻接表,并报告会让索引无法构建的结构性错误
// (空 id、重复 id、悬空的边)。出边按 Priority 稳定排序,同优先级保持文档顺序。
func buildIndex(doc *GraphDoc, key string, version int) (*Graph, []Issue) {
	var is issueList
	g := &Graph{
		Key: key, Version: version, Vars: doc.Variables,
		Nodes:  make(map[string]*Node, len(doc.Nodes)),
		Out:    map[string][]*Edge{},
		In:     map[string][]*Edge{},
		ForkOf: map[string]string{},
	}

	starts := 0
	for i, n := range doc.Nodes {
		if n.ID == "" {
			is.add(CodeEmptyID, "", "", "nodes[%d] has an empty id", i)
			continue
		}
		if _, dup := g.Nodes[n.ID]; dup {
			is.add(CodeDuplicateID, n.ID, "", "duplicate node id %q", n.ID)
			continue
		}
		g.Nodes[n.ID] = &Node{ID: n.ID, Type: n.Type, Name: n.Name, Config: n.Config}
		if n.Type == NodeStart {
			starts++
			g.StartID = n.ID
		}
	}
	if starts != 1 {
		g.StartID = "" // 0 个或多个起点:由校验器报告
	}

	seen := make(map[string]bool, len(doc.Edges))
	for i, e := range doc.Edges {
		if e.ID == "" {
			is.add(CodeEmptyID, "", "", "edges[%d] has an empty id", i)
			continue
		}
		if seen[e.ID] {
			is.add(CodeDuplicateID, "", e.ID, "duplicate edge id %q", e.ID)
			continue
		}
		seen[e.ID] = true
		_, fromOK := g.Nodes[e.From]
		_, toOK := g.Nodes[e.To]
		if !fromOK || !toOK {
			is.add(CodeDanglingEdge, "", e.ID, "edge %q connects %q -> %q, but one of the nodes does not exist", e.ID, e.From, e.To)
			continue
		}
		edge := &Edge{ID: e.ID, From: e.From, To: e.To, Condition: e.Condition, IsDefault: e.Default, Priority: e.Priority}
		g.Out[e.From] = append(g.Out[e.From], edge)
		g.In[e.To] = append(g.In[e.To], edge)
	}
	for id := range g.Out {
		out := g.Out[id]
		sort.SliceStable(out, func(i, j int) bool { return out[i].Priority < out[j].Priority })
	}
	return g, is
}

// ═══════════════════════════ fork / join 配对 ═══════════════════════════
//
// 运行时的 joinNode 靠 Graph.ForkOf 找到配对的 fork,从而知道"应到达几个 token",
// 所以配对必须在这里算出来(计数本身由 View.WaitingCount 在运行时查)。
//
// 规则(并行区域必须是良构嵌套的):
//  1. fork 的每个分支恰好汇入同一个 join,且所有分支汇入的是同一个;
//  2. 各分支包含的节点互不相交,否则某个节点会同时收到两个 token;
//  3. 并行区域内不能出现 End(会在其他分支还在运行时终止整个实例);
//  4. join 的所有入边必须来自该 fork 的区域内;
//  5. 每个 join 恰好配对一个 fork;嵌套不超过 maxForkDepth 层。
//
// 分支内可以有条件分支,且条件的各条路径可以直接连到 join:
// 条件每次只会选一条路,每个分支仍然只送来一个 token。
// JoinHandler 数的是 token,不是入边,所以入边数可以多于分支数。

type forkRegion struct {
	join  string
	nodes map[string]struct{} // 该 fork 各分支包含的全部节点(不含 fork 和 join 自身)
}

type forkMatcher struct {
	g      *Graph
	issues issueList
	memo   map[string]*forkRegion // 值为 nil 表示该 fork 匹配失败
	inProg map[string]bool        // 防止成环时无限递归
}

// matchForks 计算 g.ForkOf,返回发现的问题。可以安全地用于有环的图(不会死循环)。
func matchForks(g *Graph) []Issue {
	m := &forkMatcher{g: g, memo: map[string]*forkRegion{}, inProg: map[string]bool{}}

	var forks, joins []string
	for id, n := range g.Nodes {
		switch n.Type {
		case NodeFork:
			forks = append(forks, id)
		case NodeJoin:
			joins = append(joins, id)
		}
	}
	sort.Strings(forks) // map 遍历顺序随机,排序保证结果和报错顺序确定
	sort.Strings(joins)

	for _, f := range forks {
		m.match(f)
	}
	matchFailed := len(m.issues) > 0

	// 嵌套深度 = 1 + 包含它的区域数
	for _, f := range forks {
		if m.memo[f] == nil {
			continue
		}
		depth := 1
		for _, other := range forks {
			if other == f {
				continue
			}
			if o := m.memo[other]; o != nil {
				if _, inside := o.nodes[f]; inside {
					depth++
				}
			}
		}
		if depth > maxForkDepth {
			m.issues.add(CodeForkDepth, f, "", "parallel branches are nested %d levels deep, the maximum is %d", depth, maxForkDepth)
		}
	}

	// 孤立的 join 只在 fork 都配对成功时才报告,否则它们是连带错误,只会制造噪音
	if !matchFailed {
		for _, j := range joins {
			if _, ok := g.ForkOf[j]; !ok {
				m.issues.add(CodeJoinUnpaired, j, "", "join has no paired fork")
			}
		}
	}
	return dedupeIssues(m.issues)
}

func (m *forkMatcher) targets(id string) []string {
	out := m.g.Out[id]
	ts := make([]string, len(out))
	for i, e := range out {
		ts[i] = e.To
	}
	return ts
}

// explore 从 start 出发探索一个分支,返回分支包含的节点,以及它抵达的 join(作为终点,不继续往下)。
// 遇到嵌套的 fork 时,递归匹配它,把它的整个区域并入当前分支,然后从它的 join 之后继续。
func (m *forkMatcher) explore(start, owner string) (nodes, hits map[string]struct{}) {
	nodes, hits = map[string]struct{}{}, map[string]struct{}{}
	seen := map[string]bool{}
	stack := []string{start}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[n] {
			continue
		}
		seen[n] = true

		switch m.g.Nodes[n].Type {
		case NodeJoin:
			hits[n] = struct{}{}
			continue
		case NodeEnd:
			m.issues.add(CodeEndInParallel, n, "", "end node is inside the parallel branches of fork %q: it would terminate the whole instance while other branches are still running", owner)
			continue
		}

		nodes[n] = struct{}{}
		if m.g.Nodes[n].Type == NodeFork {
			r := m.match(n)
			if r == nil {
				continue
			}
			for k := range r.nodes {
				nodes[k] = struct{}{}
			}
			nodes[r.join] = struct{}{}
			stack = append(stack, m.targets(r.join)...)
			continue
		}
		stack = append(stack, m.targets(n)...)
	}
	return nodes, hits
}

func (m *forkMatcher) match(f string) *forkRegion {
	if r, done := m.memo[f]; done {
		return r
	}
	fail := func(format string, args ...any) *forkRegion {
		m.issues.add(CodeForkJoin, f, "", format, args...)
		m.memo[f] = nil
		return nil
	}
	if m.inProg[f] {
		return fail("fork is nested inside itself")
	}
	m.inProg[f] = true
	defer delete(m.inProg, f)

	type branch struct{ nodes, hits map[string]struct{} }
	outs := m.g.Out[f]
	if len(outs) == 0 {
		return fail("fork has no outgoing edges")
	}
	bs := make([]branch, 0, len(outs))
	for _, e := range outs {
		n, h := m.explore(e.To, f)
		bs = append(bs, branch{n, h})
	}

	// 每个分支恰好汇入一个 join,且所有分支汇入同一个
	var join string
	for i, b := range bs {
		if len(b.hits) != 1 {
			return fail("branch %d must end at exactly one join, but reaches %d", i+1, len(b.hits))
		}
		for j := range b.hits {
			switch {
			case join == "":
				join = j
			case join != j:
				return fail("branches end at different joins (%s and %s)", join, j)
			}
		}
	}

	// 各分支互不相交
	for i := 0; i < len(bs); i++ {
		for k := i + 1; k < len(bs); k++ {
			var common []string
			for n := range bs[i].nodes {
				if _, ok := bs[k].nodes[n]; ok {
					common = append(common, n)
				}
			}
			if len(common) > 0 {
				sort.Strings(common)
				return fail("node %s can be reached from two parallel branches and would receive two tokens", common[0])
			}
		}
	}

	region := map[string]struct{}{}
	for _, b := range bs {
		for n := range b.nodes {
			region[n] = struct{}{}
		}
	}
	// join 的入边必须来自本 fork 的区域(fork 直连 join 表示一个空分支,也是合法的)
	for _, e := range m.g.In[join] {
		if _, ok := region[e.From]; !ok && e.From != f {
			return fail("join %s has an incoming edge from %s, which is outside the branches of this fork", join, e.From)
		}
	}
	if prev, ok := m.g.ForkOf[join]; ok && prev != f {
		return fail("join %s is already paired with fork %s", join, prev)
	}

	m.g.ForkOf[join] = f
	r := &forkRegion{join: join, nodes: region}
	m.memo[f] = r
	return r
}
