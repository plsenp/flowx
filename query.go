package flowx

import (
	"context"
	"time"
)

// ═══════════════════════════ 只读查询 ═══════════════════════════

// Query 是运行层的只读查询:给业务方展示「我的待办 / 我已办 / 我发起的 / 实例详情」。
//
// 与 Storage 的分工是刻意的,别把两者合并:
//   - Storage 只在持有实例行锁的事务内被引擎调用,参与状态推进,延迟敏感;
//   - Query 全部是事务外的读取,不改任何状态,也不被引擎调用,可以联表、分页。
//
// 实现放在 store 包(见 store.NewQueryRepo),与 Storage、DefinitionStore 一致。
//
// 返回的东西刻意只含 id 与引擎自己知道的字段(谁是发起人、哪个节点、哪条流程)。
// 审批人的姓名、所属部门、消息文案由调用方用自己的人员目录补齐——
// 引擎不认识 sys_user,也不该认识。
type Query interface {
	// PendingTasks 返回某人的待办,按创建时间倒序。
	//
	// 含"加签阻塞中"(TaskWaiting)的待办:门控未开、本人还不能操作,
	// 但必须可见,否则加签后这条待办会从双方视图里同时消失。
	PendingTasks(ctx context.Context, f TaskFilter) (TaskPage, error)

	// DoneTasks 返回某人已办,按办理时间倒序。
	//
	// 只含 TaskDone。TaskTransferred(已转交,活是别人办的)与
	// TaskCancelled(流程撤回或分支被否决后作废)都不算"我已办"。
	DoneTasks(ctx context.Context, f TaskFilter) (TaskPage, error)

	// Instances 返回实例列表。Starter 非空即"我发起的";
	// BizKey 非空即按业务单据反查流程。
	Instances(ctx context.Context, f InstanceFilter) (InstancePage, error)

	// Instance 返回实例详情:流程变量、全部任务、未消费 token 与历史。
	// 实例不存在时返回 ErrInstanceNotFound。
	//
	// 任务里含已取消与已转交的行,它们解释了"为什么这个人不再是审批人"。
	Instance(ctx context.Context, id string) (*InstanceDetail, error)
}

// DefaultPageSize 是 Limit <= 0 时使用的分页大小。
const DefaultPageSize = 20

// MaxPageSize 是单页上限。调用方传来的值在这里被夹住:
// 分页参数是外部输入,不夹住等于把"一次拉全表"的口子交给调用方。
const MaxPageSize = 100

// TaskFilter 是待办 / 已办列表的筛选条件。
type TaskFilter struct {
	// Assignee 必填:按处理人过滤。
	Assignee string
	// DefKey 可选:只看某个流程定义。
	DefKey string
	// Limit 分页大小,<= 0 时用 DefaultPageSize,超过 MaxPageSize 会被夹住。
	Limit int
	// Offset 偏移量,< 0 视作 0。
	Offset int
}

// InstanceFilter 是实例列表的筛选条件。四个字段都为空表示不加筛选。
type InstanceFilter struct {
	// Starter 非空 = 只看这个人发起的。
	Starter string
	// BizKey 非空 = 按业务单据反查(如请假单号)。
	BizKey string
	// DefKey 非空 = 只看某个流程定义。
	DefKey string
	// Status 非空 = 只看某个状态的实例。
	Status InstanceStatus

	Limit  int
	Offset int
}

// TaskItem 是"我的待办 / 我已办"里的一行。
//
// 所属实例的几个字段(DefKey / BizKey / Starter …)一并带出来:
// 列表页几乎总要显示"哪条流程、谁发起的",让调用方逐行回查实例是没必要的往返。
type TaskItem struct {
	TaskID       string
	InstanceID   string
	TokenID      string
	NodeID       string
	Status       TaskStatus
	Action       Action
	Comment      string
	ParentTaskID string // 加签任务树:指向被加签的那条待办,"" 表示顶层
	CreatedAt    time.Time
	UpdatedAt    time.Time

	DefKey         string
	DefVersion     int
	DefName        string
	BizKey         string
	Starter        string
	InstanceStatus InstanceStatus
}

// TaskPage 是待办 / 已办的分页结果。
type TaskPage struct {
	Items []TaskItem
	Total int
}

// InstanceBrief 是实例列表里的一行。
type InstanceBrief struct {
	ID         string
	DefKey     string
	DefVersion int
	DefName    string
	BizKey     string
	Starter    string
	Status     InstanceStatus
	CreatedAt  time.Time
	UpdatedAt  time.Time
	// FinishedAt 为 nil 表示还没结束。
	FinishedAt *time.Time
}

// InstancePage 是实例列表的分页结果。
type InstancePage struct {
	Items []InstanceBrief
	Total int
}

// InstanceDetail 是详情页需要的全部数据,一次取齐。
type InstanceDetail struct {
	InstanceBrief

	// Vars 是表单数据 + 流程变量。数字已规范化(整数 → int64,其余 → float64),
	// 与引擎内部口径一致,调用方不用自己处理 json.Number。
	Vars map[string]any

	// Tasks 是该实例的全部任务,按 seq 升序,含已取消与已转交。
	Tasks []InstanceTask
	// Tokens 是尚未消费的 token,即当前停留在哪些节点。
	Tokens []InstanceToken
	// History 是只追加的审计日志,按 seq 升序。
	History []HistoryEntry
}

// InstanceTask 是详情页里的任务行。
type InstanceTask struct {
	TaskID       string
	TokenID      string
	NodeID       string
	Assignee     string
	Status       TaskStatus
	Action       Action
	Comment      string
	ParentTaskID string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// InstanceToken 是实例当前停留的位置。
type InstanceToken struct {
	TokenID   string
	NodeID    string
	Status    TokenStatus
	Scope     string // 并行作用域,"" 为顶层
	CreatedAt time.Time
	UpdatedAt time.Time
}

// HistoryEntry 是审计日志的一行。
//
// 实例级事件(start / finish / withdraw)的 TokenID、NodeID 是空串,不是 NULL。
// 同一批 Flush 写入的行 CreatedAt 相同,先后顺序以 Seq 为准。
type HistoryEntry struct {
	Seq       int64
	TokenID   string
	NodeID    string
	Event     string
	Operator  string
	Comment   string
	CreatedAt time.Time
}
