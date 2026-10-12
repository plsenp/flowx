package executor

import "github.com/plsenp/flowx"

// Defaults 返回本包提供的全部业务节点处理器。
//
// start/end/condition/fork/join 五个拓扑原语不在此列:它们是引擎保留的
// 关键字,由 flowx.NewRegistry 自动装入内核的唯一实现,业务方既不需要也
// 不能提供。这里只放有业务语义、可被替换或扩展的节点。
//
//	reg, err := flowx.NewRegistry(executor.Defaults()...)
//
// 扩展自定义节点时,在后面追加自己的 handler:
//
//	reg, err := flowx.NewRegistry(append(executor.Defaults(), myNode{})...)
func Defaults() []flowx.NodeHandler {
	return []flowx.NodeHandler{
		&userTask{},
	}
}
