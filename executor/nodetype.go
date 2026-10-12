package executor

import "github.com/plsenp/flowx"

// 业务节点类型(开放集合):内核不点名、不感知这些字符串,图里的节点类型
// 只是被透传给 Type() 与之相等的 handler。常量因此随各自的实现放在本包,
// 而不是 flowx 内核——内核只保留 start/end/condition/fork/join 五个原语。
//
// 自定义业务节点时,在自己的包里同样声明一个 flowx.NodeType 常量即可,
// 唯一的约束是不能与保留原语或已注册的业务类型重名(由 NewRegistry 拦截)。
const (
	NodeApproval flowx.NodeType = "approval" // 人工审批(会签/或签/票签),见 user_task.go
	NodeCC       flowx.NodeType = "cc"       // 抄送:handler 待实现
	NodeAuto     flowx.NodeType = "auto"     // 自动节点:handler 待实现
)
