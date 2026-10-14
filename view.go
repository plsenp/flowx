package flowx

import "reflect"

// ReadView 是给 handler 的只读接口。handler 在包外拿不到 *InstanceView,
// 也就改不了快照。
type ReadView interface {
	Vars() map[string]any
	Starter() string
	WaitingCount(nodeID, scope string) int // 本节点同作用域内已到达并等待的 token 数
	Tasks(tokenID string) []Task           // 返回副本
	TaskStats(tokenID string) TaskStat
}

type TaskStat struct {
	Pending  int
	Approved int
	Rejected int
	Total    int
}

type instMeta struct {
	defKey     string
	starter    string
	bizKey     string
	status     InstanceStatus
	defVersion int
	version    int64
	isNew      bool
}

type InstanceView struct {
	InstanceID string
	meta       instMeta
	vars       map[string]any
	varsDirty  bool

	// 用 slice 保存顺序,map 只做索引。不能遍历 map:
	// 顺序随机会破坏"同一快照 + 同一事件 => 同一份 Changes"。
	tokens   []*Token
	tasks    []*Task
	tokByID  map[string]*Token
	taskByID map[string]*Task

	persisted map[string]struct{} // 从库里加载来的 id,区分 INSERT / UPDATE
}

func newView(s *Snapshot) *InstanceView {
	v := &InstanceView{
		InstanceID: s.ID,
		meta: instMeta{
			defKey:     s.DefKey,
			starter:    s.Starter,
			bizKey:     s.BizKey,
			status:     s.Status,
			defVersion: s.DefVersion,
			version:    s.Version,
			isNew:      s.New,
		},
		vars:      s.Vars,
		tokByID:   map[string]*Token{},
		taskByID:  map[string]*Task{},
		persisted: map[string]struct{}{},
	}
	if v.vars == nil {
		v.vars = make(map[string]any)
	}
	for i := range s.Tokens {
		tok := s.Tokens[i]
		v.tokens = append(v.tokens, &tok)
		v.tokByID[tok.ID] = &tok
		v.persisted[tok.ID] = struct{}{}
	}
	for i := range s.Tasks {
		t := s.Tasks[i]
		v.tasks = append(v.tasks, &t)
		v.taskByID[t.ID] = &t
		v.persisted[t.ID] = struct{}{}
	}
	return v
}

func (v *InstanceView) Finished() bool         { return v.meta.status != StatusRunning }
func (v *InstanceView) Token(id string) *Token { return v.tokByID[id] }
func (v *InstanceView) Task(id string) *Task   { return v.taskByID[id] }

func (v *InstanceView) isPersisted(id string) bool {
	_, ok := v.persisted[id]
	return ok
}

func (v *InstanceView) TokensAt(nodeID, scope string, status TokenStatus) []*Token {
	var out []*Token
	for _, t := range v.tokens {
		if t.NodeID == nodeID && t.Scope == scope && t.Status == status {
			out = append(out, t)
		}
	}
	return out
}

func (v *InstanceView) AliveTokens() []*Token {
	var out []*Token
	for _, t := range v.tokens {
		if t.Status != TokConsumed {
			out = append(out, t)
		}
	}
	return out
}

func (v *InstanceView) PendingTasks() []*Task {
	return v.pendingWhere(func(*Task) bool { return true })
}

func (v *InstanceView) PendingTasksOf(tokenID string) []*Task {
	return v.pendingWhere(func(t *Task) bool { return t.TokenID == tokenID })
}

func (v *InstanceView) pendingWhere(f func(*Task) bool) []*Task {
	var out []*Task
	for _, t := range v.tasks {
		if t.Status == TaskPending && f(t) {
			out = append(out, t)
		}
	}
	return out
}

// OpenTasks 返回所有未完结的任务:pending + waiting(waiting 是加签阻塞中、之后仍会
// 重新变回 pending)。terminate / check 用它——否则实例结束时残留的 waiting 任务
// 会被漏取消,并触发"finished but open>0"的不变量错误。
func (v *InstanceView) OpenTasks() []*Task {
	return v.openWhere(func(*Task) bool { return true })
}

func (v *InstanceView) openWhere(f func(*Task) bool) []*Task {
	var out []*Task
	for _, t := range v.tasks {
		if (t.Status == TaskPending || t.Status == TaskWaiting) && f(t) {
			out = append(out, t)
		}
	}
	return out
}

// ChildrenOf 返回加签出来的孩子任务(parent_task_id == parentID)。parentID 为空时返回 nil,
// 否则会误把普通顶层待办(parent_task_id=="")当孩子。
func (v *InstanceView) ChildrenOf(parentID string) []*Task {
	if parentID == "" {
		return nil
	}
	var out []*Task
	for _, t := range v.tasks {
		if t.ParentTaskID == parentID {
			out = append(out, t)
		}
	}
	return out
}

// HasChildren 报告某条待办是否已经有加签出来的孩子任务。
func (v *InstanceView) HasChildren(parentID string) bool {
	if parentID == "" {
		return false
	}
	for _, t := range v.tasks {
		if t.ParentTaskID == parentID {
			return true
		}
	}
	return false
}

// ───── 引擎内部写方法(小写,只有引擎能调) ─────

func (v *InstanceView) putToken(t *Token) {
	if _, ok := v.tokByID[t.ID]; !ok {
		v.tokens = append(v.tokens, t)
	}
	v.tokByID[t.ID] = t
}

func (v *InstanceView) putTask(t *Task) {
	if _, ok := v.taskByID[t.ID]; !ok {
		v.tasks = append(v.tasks, t)
	}
	v.taskByID[t.ID] = t
}

// 写时复制:整棵变量树都是新建的——之前通过 Vars() 交出去的 map,
// 以及调用方 SetVars 后仍持有的入参,都不会与快照共享嵌套引用。
func (v *InstanceView) mergeVars(m map[string]any) {
	nv := cloneVars(v.vars)
	for k, val := range m {
		nv[k] = cloneVarValue(val)
	}
	v.vars, v.varsDirty = nv, true
}

func (v *InstanceView) initInstance(starter string, vars map[string]any) {
	v.meta.starter = starter
	v.vars = cloneVars(vars)
	if v.vars == nil {
		v.vars = map[string]any{}
	}
	v.varsDirty = true
}

func (v *InstanceView) finish(status InstanceStatus) { v.meta.status = status }

// ───── ReadView 实现 ─────

func (v *InstanceView) Vars() map[string]any { return cloneVars(v.vars) }
func (v *InstanceView) Starter() string      { return v.meta.starter }

func (v *InstanceView) Tasks(tokenID string) []Task {
	var out []Task
	for _, t := range v.tasks {
		if t.TokenID == tokenID {
			out = append(out, *t)
		}
	}
	return out
}

// cancelled / transferred 不计入统计:被取消、已转交的任务不应影响会签与票签比例。
//
// waiting(加签阻塞中)必须计入 Pending:它是"还没投票的必需签",只是暂时不可操作。
// 若不计入,会签(all)会在"加签人尚未投票、原审批人暂时阻塞"时看到 Pending==0 而提前通过。
func (v *InstanceView) TaskStats(tokenID string) TaskStat {
	var s TaskStat
	for _, t := range v.tasks {
		if t.TokenID != tokenID || t.Status == TaskCancelled || t.Status == TaskTransferred {
			continue
		}
		s.Total++
		switch {
		case t.Status == TaskPending || t.Status == TaskWaiting:
			s.Pending++
		case t.Action == ActionApprove:
			s.Approved++
		case t.Action == ActionReject:
			s.Rejected++
		}
	}
	return s
}

func (v *InstanceView) WaitingCount(nodeID, scope string) int {
	return len(v.TokensAt(nodeID, scope, TokWaiting))
}

// ───── 变量深拷贝 ─────

// cloneVars 递归拷贝流程变量。JSON 原生类型(map[string]any、[]any、标量)
// 走类型分支快速克隆,其余具名复合类型由 deepCopyAny 用反射兜底,
// 保证流程变量与调用方、与 handler 之间不共享任何嵌套引用。
func cloneVars(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneVarValue(v)
	}
	return out
}

func cloneVarValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneVars(x)
	case []any:
		cp := make([]any, len(x))
		for i, e := range x {
			cp[i] = cloneVarValue(e)
		}
		return cp
	default:
		return deepCopyAny(v)
	}
}

// deepCopyAny 兜底拷贝具名复合类型(map[string]string、[]int 等)。
//
// JSON 编解码只会产生 map[string]any / []any 和标量,上面两个分支就够用了;
// 但调用方可以直接把具名类型传进 Start 或 SetVars。不拷贝就会和调用方共享引用,
// 之后调用方一改,流程变量跟着变——而流程变量是要落库的,必须和外界彻底隔离。
//
// 只有非常规类型才走到这里,常规路径没有反射开销。
func deepCopyAny(v any) any {
	if v == nil {
		return nil
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Map:
		cp := reflect.MakeMapWithSize(rv.Type(), rv.Len())
		for _, k := range rv.MapKeys() {
			cp.SetMapIndex(k, copyValue(rv.MapIndex(k)))
		}
		return cp.Interface()
	case reflect.Slice:
		cp := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		for i := 0; i < rv.Len(); i++ {
			cp.Index(i).Set(copyValue(rv.Index(i)))
		}
		return cp.Interface()
	case reflect.Pointer:
		if rv.IsNil() {
			return v
		}
		cp := reflect.New(rv.Type().Elem())
		cp.Elem().Set(copyValue(rv.Elem()))
		return cp.Interface()
	default:
		// 标量、json.Number、以及按值传递已是副本的结构体。
		// 结构体内部若含 map/slice 字段仍会共享,但流程变量只允许 JSON 原生类型,
		// 这里不为它付出复杂度。
		return v
	}
}

// copyValue 递归拷贝 reflect.Value 并保持类型不变,便于 SetMapIndex / Set 赋值。
func copyValue(rv reflect.Value) reflect.Value {
	if !rv.IsValid() {
		return rv
	}
	if cp := deepCopyAny(rv.Interface()); cp != nil {
		return reflect.ValueOf(cp)
	}
	return reflect.Zero(rv.Type())
}
