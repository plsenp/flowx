package flowx

import "errors"

var (
	ErrTooManySteps     = errors.New("workflow: too many steps")
	ErrNoRoute          = errors.New("workflow: no edge matched")
	ErrTaskNotFound     = errors.New("workflow: task not found")
	ErrTaskNotPending   = errors.New("workflow: task not pending")
	ErrForbidden        = errors.New("workflow: forbidden")
	ErrStaleToken       = errors.New("workflow: stale token")
	ErrNotRunning       = errors.New("workflow: instance not running")
	ErrInvariant        = errors.New("workflow: invariant violated")
	ErrConflict         = errors.New("workflow: version conflict")
	ErrInstanceNotFound = errors.New("workflow: instance not found")
	ErrInvalidAction    = errors.New("workflow: invalid action")
	// ErrTransferTarget:转交目标不可用——为空、就是本人、或在本 token 上
	// 已经有未取消的待办(会出现同节点重复待办,或转给已投票的人)。
	ErrTransferTarget = errors.New("workflow: invalid transfer target")
	// ErrCountersignUnsupported:该节点/模式不支持加签——只有会签(all)策略允许。
	// ErrCountersignTarget:加签目标不合法——目标为空、是本人、在本 token 上已有未取消
	// 的待办;或该待办已经加签过(已有孩子)/本身是被加签出来的(嵌套)。首版一并拒绝。
	ErrCountersignUnsupported = errors.New("workflow: node does not support countersign")
	ErrCountersignTarget      = errors.New("workflow: invalid countersign target")
	// ErrResolverTimeout:审批人解析(外部组织架构查询)超过了强制时限。
	// 它和"解析失败"是两回事:超时说明外部系统慢或不可用,通常可以重试或降级;
	// 解析失败多半是配置写错了,重试没用。调用方用 errors.Is 区分。
	ErrResolverTimeout = errors.New("workflow: resolve approvers timed out")
)
