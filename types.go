// Package workflow 是 OA 审批工作流引擎的内核。
//
// 分层:Engine(事务/锁/重试/落库) → Run(纯内存推进) → ExecContext → NodeHandler
package flowx

import (
	"context"
	"encoding/json"
	"time"
)

// ───────────────────────── 定义层(设计时,版本化、不可变) ─────────────────────────

type NodeType string

// 下面五个是引擎保留的原语节点(流程语言的关键字):只有拓扑语义,
// 由内核内置唯一 handler(见 builtin.go),业务方不能注册或替换。
// 校验器的拓扑检查和 BuildGraph 的 fork/join 配对都按它们 switch。
//
// approval / cc / auto 等业务节点类型是开放集合,内核不点名、不感知,
// 常量随各自 handler 定义在实现包(如 executor)里。
const (
	NodeStart NodeType = "start"
	NodeEnd   NodeType = "end"
	NodeCond  NodeType = "condition"
	NodeFork  NodeType = "fork"
	NodeJoin  NodeType = "join"
)

type Node struct {
	ID     string
	Type   NodeType
	Name   string
	Config json.RawMessage // 由各 handler 自己解析
}

type Edge struct {
	ID        string
	From, To  string
	Condition string // 空表示无条件
	IsDefault bool   // 条件分支的兜底边
	Priority  int
}

// Graph 在加载/发布时构建好所有索引,运行期只读。
type Graph struct {
	Key     string
	Name    string
	Version int
	StartID string
	Vars    []VarDef
	Nodes   map[string]*Node
	Out     map[string][]*Edge // 已按 Priority 排序
	In      map[string][]*Edge
	ForkOf  map[string]string // join 节点 ID -> 与之配对的 fork 节点 ID(发布校验时计算)
}

// ───────────────────────── 运行层状态 ─────────────────────────
type InstanceStatus string
type TokenStatus string
type TaskStatus string

const (
	// 流程实例运行中
	StatusRunning InstanceStatus = "running"
	// 实例审批通过
	StatusApproved InstanceStatus = "approved"
	// 实例审批拒绝
	StatusRejected InstanceStatus = "rejected"
	// 实例已被发起者撤回
	StatusWithdrawn InstanceStatus = "withdrawn"
)
const (
	TokActive   TokenStatus = "active"
	TokWaiting  TokenStatus = "waiting"
	TokConsumed TokenStatus = "consumed"
)
const (
	TaskPending     TaskStatus = "pending"
	TaskDone        TaskStatus = "done"
	TaskCancelled   TaskStatus = "cancelled"
	TaskTransferred TaskStatus = "transferred" // 已转交他人:原待办作废,同 token 下另起一条 pending
	TaskWaiting     TaskStatus = "waiting"     // 加签阻塞中:门控未开,还不能操作;计入 TaskStats.Pending
)

type Action string

const (
	ActionApprove Action = "approve"
	ActionReject  Action = "reject"
)

// Token 是流程的一个执行位置(游标)。
type Token struct {
	ID, InstanceID, NodeID string
	Status                 TokenStatus // active / waiting / consumed
	Scope                  string      // 并行作用域,"" 为顶层,每经过一个 fork 压入一段
}

// Task 是一条人工待办。TokenID 由引擎在应用 CreateTask 时填入。
type Task struct {
	ID, InstanceID, TokenID, NodeID string
	Assignee                        string
	Status                          TaskStatus // pending / done / cancelled / transferred / waiting
	Action                          Action
	Comment                         string
	ParentTaskID                    string // 加签任务树:指向被加签的那条待办;"" 表示顶层待办
}

// Snapshot 是 Store 从库里加载出的原始数据。
type Snapshot struct {
	ID, DefKey string
	DefVersion int
	Starter    string
	BizKey     string // 关联的业务单据号,创建后不变
	Status     InstanceStatus
	Vars       map[string]any
	Version    int64
	New        bool    // 新建实例:Flush 时 INSERT
	Tokens     []Token // 只含未消费的,按 seq 升序
	Tasks      []Task  // 该实例全部任务,按 seq 升序
}

// ───────────────────────── Handler 协议 ─────────────────────────

// Effect 是 handler 产出的纯数据,描述"要发生什么"。集合保持小而封闭。
type Effect interface{ effect() }

type CreateTask struct{ Task Task }        // InstanceID/TokenID/NodeID/Status 由引擎填
type CancelTasks struct{ ExceptID string } // 只作用于当前 token 的 pending 任务
type SetVars struct{ Vars map[string]any } // 合并进流程变量
type Emit struct {                         // 写 outbox,事务提交后异步投递
	Topic   string
	Payload any
}

func (CreateTask) effect()  {}
func (CancelTasks) effect() {}
func (SetVars) effect()     {}
func (Emit) effect()        {}

// Flow 描述 token 接下来怎么走。和 Effect 一样是封闭的小集合:
// handler 只能"声明意图",token 的移动、拆分、合并全部由引擎执行。
// 引擎只认识这个词汇表,不认识任何具体的节点类型。
type Flow interface{ flow() }

type Proceed struct{ Edge string }          // 沿一条出边前进;Edge 为空表示节点只有唯一出边
type Split struct{ Edges []string }         // 并行拆分:每条边一个子 token,共享新的作用域
type Wait struct{}                          // token 停在此节点,等待外部事件
type Merge struct{}                         // 汇聚:消费本节点同作用域内已到达的 token,合并为一个继续前进
type Finish struct{ Status InstanceStatus } // 结束整个实例并置为该状态, approve/reject/withdrawn

func (Proceed) flow() {}
func (Split) flow()   {}
func (Wait) flow()    {}
func (Merge) flow()   {}
func (Finish) flow()  {}

type Result struct {
	Flow    Flow // nil 等价于 Proceed{}
	Effects []Effect
}

type Event interface{ event() }

type TaskAction struct {
	TaskID   string
	Action   Action
	Operator string
	Comment  string
}

func (TaskAction) event() {}

// NodeHandler 是所有节点都必须实现的最小接口。
type NodeHandler interface {
	// Type 返回该 handler 负责的节点类型,Registry 据此注册。
	Type() NodeType
	// Handle 在 token 到达节点时调用。
	Enter(ctx context.Context, ec *ExecContext, n *Node) (Result, error)
}

// Resumable 是可选能力:节点可以被外部事件唤醒(如审批动作)。
// 引擎在需要时通过类型断言判断,不是所有节点都要实现。
// 调用前引擎已把对应 task 置为 done。
type Resumable interface {
	Resume(ctx context.Context, ec *ExecContext, n *Node, ev Event) (Result, error)
}

// ConfigValidator 是可选能力:发布校验时检查节点配置是否合法。
type ConfigValidator interface {
	Validate(config json.RawMessage) error
}

// CountersignPolicy 是可选能力:节点 handler 声明该节点是否允许对其待办加签。
//
// 注意:不存在"会签节点"。全仓只有一种业务审批节点 approval(实现为 executor.userTask),
// 会签只是它的一个 mode 策略(Mode=all)。所以"是否允许加签"由审批节点按自身 mode 上报:
// 仅会签(all)允许——加签人必须参与"全员同意",与 all 语义一致;或签/票签拒绝。
//
// 引擎刻意不感知具体节点类型、也不解析节点 config,所以这个判断只能由 handler 上报
// (与 Resumable / ConfigValidator 同一模式)。未实现该接口即视为不允许加签。
type CountersignPolicy interface {
	AllowCountersign(n *Node) bool
}

// ExecContext 是 handler 能拿到的全部东西:只读或确定性。
type ExecContext struct {
	Graph    *Graph
	View     ReadView
	Resolver ApproverResolver
	Eval     Evaluator // 纯计算,条件节点用
	Now      time.Time
	NewID    func() string
	TokenID  string // 当前 token,TaskStats 等按它统计
	Scope    string // 当前 token 的并行作用域,join 按它统计到达数
}

// ApproverResolver 是只读的外部依赖(组织架构查询)。
// 超时由 NewEngine 强制套上(见 Deps.ResolverTimeout),实现方不用自己管。
type ApproverResolver interface {
	Resolve(ctx context.Context, rule any, v ReadView) ([]string, error)
}

// Evaluator 求条件表达式,实现应带预编译缓存且并发安全。
type Evaluator interface {
	Bool(expr string, vars map[string]any) (bool, error)
}

// Deps 构造后不再修改;被多个 Run 共享,所以里面的东西必须只读或并发安全。
type Deps struct {
	Handlers *Registry
	Resolver ApproverResolver
	Eval     Evaluator
	NewID    func() string
	Clock    func() time.Time

	// ResolverTimeout 是审批人解析的强制超时,<= 0 时用 DefaultResolverTimeout。
	//
	// Resolver 是外部查询(组织架构 RPC),而它在事务内被调用:
	// 它慢下来会一直攥着实例行的行锁,把连接池拖垮。所以超时不能靠调用方自觉,
	// 由 NewEngine 强制套上(见 newResolverWithTimeout)。
	//
	// 实际生效的截止时间是 min(父 ctx 已有的 deadline, 这个值):
	// 上游给的期限更紧时以它为准,不会因为这里设得宽就把上游的限制放大。
	ResolverTimeout time.Duration
}

// DefaultResolverTimeout 是 ResolverTimeout 的默认值。
// 组织架构查询通常几十毫秒,留出一个数量级的余量。
const DefaultResolverTimeout = 2 * time.Second

// ───────────────────────── Run 内部变更日志 → ChangeSet ─────────────────────────

// 变更日志条目(Run.changes 里存这些)
type SaveToken struct{ Token Token } // 存副本,记录这一刻的状态
type SaveTask struct{ Task Task }
type SaveVars struct{ Vars map[string]any }
type AddHistory struct{ TokenID, NodeID, Event, Operator, Comment string }
type FinishInstance struct{ Status InstanceStatus }
type Outbox struct {
	ID      string // 来自注入的 NewID,消费方据此去重
	Topic   string
	Payload any
}

// ChangeSet 是折叠后的结果:状态型取最终值,追加型保序。Flush 只认它。
type ChangeSet struct {
	Now      time.Time
	Instance InstanceChange
	Tokens   []TokenChange
	Tasks    []TaskChange
	History  []AddHistory
	Outbox   []Outbox
}

type InstanceChange struct {
	ID, DefKey, Starter string
	// BizKey 只在新建时写入:它是"这条流程对应哪张业务单据"的绑定,
	// 创建后不允许改(Flush 的 UPDATE 分支不碰这一列)。
	BizKey              string
	Status              InstanceStatus
	DefVersion          int
	New                 bool
	ExpectVersion       int64
	Vars                map[string]any
	VarsDirty           bool
}

type TokenChange struct {
	Token Token
	New   bool
}

type TaskChange struct {
	Task Task
	New  bool
}
