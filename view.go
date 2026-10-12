package flowx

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

// cancelled 不计入统计:转交/或签/提前通过而取消的任务不应影响会签与票签比例
func (v *InstanceView) TaskStats(tokenID string) TaskStat {
	var s TaskStat
	for _, t := range v.tasks {
		if t.TokenID != tokenID || t.Status == TaskCancelled {
			continue
		}
		s.Total++
		switch {
		case t.Status == TaskPending:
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

// cloneVars 递归拷贝流程变量。vars 只允许 JSON 原生类型(来自 decodeVars
// 或 handler 的 SetVars,且最终要 Marshal 进 JSONB):map[string]any、[]any
// 和不可变标量。标量原样返回,只需重建 map/slice,无需反射。
// 若未来允许 handler 写入 map[string]string 等具名复合类型,需要在这里补分支,
// 否则该值仍会共享引用。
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
	default: // string / bool / int64 / float64 / json.Number / nil 等不可变值
		return v
	}
}
