package flowx

import "fmt"

// Registry 按节点类型保存 handler。
// 注册键取自 handler.Type(),不会出现"注册键和 handler 自称的类型不一致"。
// 构造后只读,可被多个 Run 并发使用。
type Registry struct {
	handlers map[NodeType]NodeHandler
}

// NewRegistry 构造注册表。五个原语节点(start/end/condition/fork/join)
// 由内核自动装入唯一实现,调用方只需提供业务节点 handler:
//
//	reg, err := flowx.NewRegistry(executor.Defaults()...)
//
// 业务 handler 不得:
//   - 为 nil;
//   - 占用保留的原语类型(那会静默篡改引擎的拓扑语义);
//   - 与另一个业务 handler 类型重复(避免两个实现悄悄互相覆盖)。
func NewRegistry(hs ...NodeHandler) (*Registry, error) {
	r := &Registry{handlers: make(map[NodeType]NodeHandler, len(hs)+len(reservedNodeTypes))}
	for _, h := range builtinHandlers() {
		r.handlers[h.Type()] = h
	}
	for _, h := range hs {
		if h == nil {
			return nil, fmt.Errorf("workflow: nil handler")
		}
		t := h.Type()
		if IsReservedNodeType(t) {
			return nil, fmt.Errorf("workflow: node type %q is reserved by the engine and cannot be overridden", t)
		}
		if _, dup := r.handlers[t]; dup {
			return nil, fmt.Errorf("workflow: duplicate handler for node type %q", t)
		}
		r.handlers[t] = h
	}
	return r, nil
}

func (r *Registry) Get(t NodeType) (NodeHandler, bool) {
	h, ok := r.handlers[t]
	return h, ok
}

// Has 供发布校验使用:图里每个节点的类型都必须有 handler。
func (r *Registry) Has(t NodeType) bool {
	_, ok := r.handlers[t]
	return ok
}
