package flowx

import (
	"context"
	"fmt"
)

// 内置原语节点:start / end / condition / fork / join。
//
// 它们不是"一种可替换的业务节点",而是流程这门语言的五个关键字(保留字):
// 没有业务语义,只构成控制流拓扑。Validator 的拓扑校验和 BuildGraph 的
// fork/join 配对都按这五个类型 switch,所以它们的语义由内核钉死,
// 不允许业务方提供第二种实现(见 NewRegistry 对保留类型的保护)。
//
// 运行时仍和业务节点一样走 Registry 统一调度:引擎只解释 handler 返回的
// Flow 词汇表,不认识任何具体节点类型。

var _ NodeHandler = (*startNode)(nil)

type startNode struct{}

func (*startNode) Type() NodeType { return NodeStart }

// Enter 发起节点没有业务逻辑:发布校验保证它恰好一条出边,
// 返回空 Result(nil Flow)即让引擎沿唯一出边推进。
func (*startNode) Enter(context.Context, *ExecContext, *Node) (Result, error) {
	return Result{}, nil
}

var _ NodeHandler = (*endNode)(nil)

type endNode struct{}

func (*endNode) Type() NodeType { return NodeEnd }

// Enter token 到达结束节点:整个实例正常通过。
// Finish 由引擎执行(消费全部存活 token、取消剩余待办),handler 只声明意图。
func (*endNode) Enter(context.Context, *ExecContext, *Node) (Result, error) {
	return Result{Flow: Finish{Status: StatusApproved}}, nil
}

var _ NodeHandler = (*forkNode)(nil)

type forkNode struct{}

func (*forkNode) Type() NodeType { return NodeFork }

// Enter 并行拆分:每条出边生成一个子 token,共享新的作用域。
// 出边在发布构建时已按 Priority 排序;作用域压栈与 token 生成都由引擎完成。
func (*forkNode) Enter(_ context.Context, ec *ExecContext, n *Node) (Result, error) {
	edges := ec.Graph.Out[n.ID]
	ids := make([]string, 0, len(edges))
	for _, e := range edges {
		ids = append(ids, e.ID)
	}
	return Result{Flow: Split{Edges: ids}}, nil
}

var _ NodeHandler = (*joinNode)(nil)

type joinNode struct{}

func (*joinNode) Type() NodeType { return NodeJoin }

// Enter 汇聚:等所有分支都到达后,消费它们并合并成一个继续前进。
//
// 分工:
//   - 统计口径(按 scope + 节点数到达数)在引擎侧:handler 不自己维护计数器,
//     只调用 View.WaitingCount 查询"已到达几个";
//   - 合并动作(消费 token、弹出 scope、生成新 token)也在引擎侧,handler 只声明意图;
//   - 但"现在到齐了没有"只能由 handler 判断:引擎的 Merge 假定被调用时已经到齐
//     (见 run.merge 的 ErrInvariant 兜底),这个前置条件由调用方保证。
//
// 期望到达数 = 配对 fork 的出边数。发布校验保证每个分支恰好送来一个 token,
// 分支内可以有条件分支(每次只走一条),也允许 fork 直连 join 表示空分支。
func (*joinNode) Enter(_ context.Context, ec *ExecContext, n *Node) (Result, error) {
	fork, ok := ec.Graph.ForkOf[n.ID]
	if !ok {
		return Result{}, fmt.Errorf("join node %s has no paired fork", n.ID)
	}
	want := len(ec.Graph.Out[fork])
	// +1 是当前这个 token:它此刻是 active,还没被计入 WaitingCount
	if ec.View.WaitingCount(n.ID, ec.Scope)+1 < want {
		return Result{Flow: Wait{}}, nil
	}
	return Result{Flow: Merge{}}, nil
}

var _ NodeHandler = (*condNode)(nil)

type condNode struct{}

func (*condNode) Type() NodeType { return NodeCond }

// Enter 按出边 Priority 顺序求条件表达式,第一个为真的边即去向;
// 都不满足则走兜底边。发布校验已保证:至少两条出边、非兜底边都有表达式、
// 恰有一条兜底边,这里仍防御性地处理缺失求值器与兜底边的情况。
func (*condNode) Enter(_ context.Context, ec *ExecContext, n *Node) (Result, error) {
	if ec.Eval == nil {
		return Result{}, fmt.Errorf("condition node %s: no evaluator injected", n.ID)
	}
	vars := ec.View.Vars()
	defaultEdge := ""
	for _, e := range ec.Graph.Out[n.ID] {
		if e.IsDefault {
			defaultEdge = e.ID
			continue
		}
		ok, err := ec.Eval.Bool(e.Condition, vars)
		if err != nil {
			return Result{}, fmt.Errorf("condition node %s edge %s: %w", n.ID, e.ID, err)
		}
		if ok {
			return Result{Flow: Proceed{Edge: e.ID}}, nil
		}
	}
	if defaultEdge == "" {
		return Result{}, fmt.Errorf("%w: condition node %s matched no edge and has no default edge", ErrNoRoute, n.ID)
	}
	return Result{Flow: Proceed{Edge: defaultEdge}}, nil
}

// reservedNodeTypes 是引擎保留的关键字集合:任何 Registry 都必须内置它们的
// 唯一实现,且业务 handler 不得用这些 Type() 注册。
var reservedNodeTypes = map[NodeType]struct{}{
	NodeStart: {}, NodeEnd: {}, NodeCond: {}, NodeFork: {}, NodeJoin: {},
}

// IsReservedNodeType 报告 t 是否为引擎保留的原语节点类型。
// 设计器/接入方在自定义节点时可用它提前避开保留字。
func IsReservedNodeType(t NodeType) bool {
	_, ok := reservedNodeTypes[t]
	return ok
}

// builtinHandlers 返回五个原语的唯一实现,由 NewRegistry 自动装入。
func builtinHandlers() []NodeHandler {
	return []NodeHandler{
		&startNode{},
		&endNode{},
		&condNode{},
		&forkNode{},
		&joinNode{},
	}
}
