package flowx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrTemplateExists   = errors.New("workflow: template already exists")
	ErrTemplateNotFound = errors.New("workflow: template not found")
	ErrVersionNotFound  = errors.New("workflow: definition version not found")
	ErrDraftConflict    = errors.New("workflow: draft was modified by someone else")
	ErrInvalidTemplate  = errors.New("workflow: invalid template key or name")
	ErrInvalidGraphJSON = errors.New("workflow: invalid graph json")
)

// ═══════════════════════════ 模型 ═══════════════════════════

// Draft 是设计器里的工作副本。每个模板恰好一份,可随意修改,不参与运行。
// 模板的"注册表"就是草稿表:创建模板 = 创建草稿,草稿永不删除。
type Draft struct {
	Key       string
	Name      string
	Graph     json.RawMessage
	Revision  int // 乐观锁:保存时必须带上读取时的 revision
	UpdatedBy string
	UpdatedAt time.Time
}

// Definition 是已发布的版本:不可变,在途实例按版本号绑定它。
type Definition struct {
	Key       string
	Version   int
	Name      string
	Graph     json.RawMessage
	CreatedBy string
	CreatedAt time.Time
}

type TemplateSummary struct {
	Key           string
	Name          string
	LatestVersion int // 0 表示从未发布
	UpdatedBy     string
	UpdatedAt     time.Time
}

type VersionSummary struct {
	Version   int
	Name      string
	CreatedBy string
	CreatedAt time.Time
}

// DefinitionStore 是模板服务依赖的存储接口(实现放在 store 包里)。
type DefinitionStore interface {
	// CreateDraft:key 已存在返回 ErrTemplateExists。
	CreateDraft(ctx context.Context, d Draft) error
	// GetDraft:不存在返回 ErrTemplateNotFound。
	GetDraft(ctx context.Context, key string) (*Draft, error)
	// UpdateDraft 是乐观锁更新:仅当库里的 revision 等于 d.Revision 时才写入,
	// 成功后返回新的 revision。key 不存在返回 ErrTemplateNotFound,
	// revision 对不上返回 ErrDraftConflict。
	UpdateDraft(ctx context.Context, d Draft) (newRevision int, err error)
	ListTemplates(ctx context.Context) ([]TemplateSummary, error)

	// PublishVersion 取下一个版本号并插入(忽略 def.Version),返回新版本号。
	// 并发发布时实现要处理唯一约束冲突并重试,保证版本号连续且不重复。
	PublishVersion(ctx context.Context, def Definition) (version int, err error)
	// GetVersion / GetLatest:不存在返回 ErrVersionNotFound。
	GetVersion(ctx context.Context, key string, version int) (*Definition, error)
	GetLatest(ctx context.Context, key string) (*Definition, error)
	ListVersions(ctx context.Context, key string) ([]VersionSummary, error)
}

// ═══════════════════════════ 服务 ═══════════════════════════

const maxGraphBytes = 1 << 20 // 草稿大小上限,防止异常请求把大 JSON 塞进库里

var keyRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// TemplateService 管理流程模板的生命周期:
//
//	Create → SaveDraft(反复) → ValidateDraft → Publish → (新版本) → ...
//	RestoreDraft:把某个旧版本复制回草稿,再发布就是"回滚"
//
// 已发布的版本永远不会被修改。回滚不是改动旧版本,而是发布一个内容和旧版本相同的新版本,
// 这样版本号单调递增,历史清晰,在途实例绑定的版本也不会受任何影响。
type TemplateService struct {
	store     DefinitionStore
	val       *Validator
	now       func() time.Time
	onPublish func(key string)
}

type TemplateOption func(*TemplateService)

// WithClock 注入时间,便于测试。
func WithClock(now func() time.Time) TemplateOption {
	return func(s *TemplateService) { s.now = now }
}

// WithPublishHook 注册发布成功后的回调,典型用法是让 GraphRepo 的 Latest 缓存立即失效:
//
//	WithPublishHook(repo.Invalidate)
func WithPublishHook(f func(key string)) TemplateOption {
	return func(s *TemplateService) { s.onPublish = f }
}

func NewTemplateService(store DefinitionStore, val *Validator, opts ...TemplateOption) *TemplateService {
	s := &TemplateService{
		store: store, val: val,
		now: func() time.Time { return time.Now().UTC() },
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

func checkName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" || utf8.RuneCountInString(name) > 128 {
		return "", fmt.Errorf("%w: name must be 1-128 characters", ErrInvalidTemplate)
	}
	return name, nil
}

// Create 创建模板,初始草稿是"开始 → 结束"的最小可发布骨架。
func (s *TemplateService) Create(ctx context.Context, key, name, by string) (*Draft, error) {
	if !keyRe.MatchString(key) {
		return nil, fmt.Errorf("%w: key must match %s", ErrInvalidTemplate, keyRe)
	}
	name, err := checkName(name)
	if err != nil {
		return nil, err
	}
	graph, err := skeletonGraph()
	if err != nil {
		return nil, err
	}
	d := Draft{Key: key, Name: name, Graph: graph, Revision: 1, UpdatedBy: by, UpdatedAt: s.now()}
	if err := s.store.CreateDraft(ctx, d); err != nil {
		return nil, err
	}
	return &d, nil
}

func skeletonGraph() ([]byte, error) {
	return json.Marshal(&GraphDoc{
		Nodes: []NodeDoc{
			{ID: "start", Type: NodeStart, Name: "发起"},
			{ID: "end", Type: NodeEnd, Name: "结束"},
		},
		Edges: []EdgeDoc{{ID: "e1", From: "start", To: "end"}},
	})
}

func (s *TemplateService) GetDraft(ctx context.Context, key string) (*Draft, error) {
	return s.store.GetDraft(ctx, key)
}

// SaveDraft 保存草稿。草稿允许是半成品,所以只做语法级检查(JSON 合法、无未知字段),
// 完整性在 ValidateDraft / Publish 时检查。
//
// expectRevision 是调用方读取草稿时看到的 revision。别人在此期间保存过,
// 就返回 ErrDraftConflict,而不是悄悄覆盖对方的修改。
func (s *TemplateService) SaveDraft(ctx context.Context, key, name string, graph []byte, expectRevision int, by string) (*Draft, error) {
	name, err := checkName(name)
	if err != nil {
		return nil, err
	}
	if len(graph) > maxGraphBytes {
		return nil, fmt.Errorf("%w: graph exceeds %d bytes", ErrInvalidGraphJSON, maxGraphBytes)
	}
	doc, err := ParseGraphDoc(graph)
	if err != nil {
		return nil, err
	}
	if doc.Nodes == nil {
		doc.Nodes = []NodeDoc{}
	}
	if doc.Edges == nil {
		doc.Edges = []EdgeDoc{}
	}
	norm, err := json.Marshal(doc) // 以规范化后的形式落库
	if err != nil {
		return nil, err
	}

	d := Draft{Key: key, Name: name, Graph: norm, Revision: expectRevision, UpdatedBy: by, UpdatedAt: s.now()}
	rev, err := s.store.UpdateDraft(ctx, d)
	if err != nil {
		return nil, err
	}
	d.Revision = rev
	return &d, nil
}

// ValidateDraft 校验草稿并返回全部问题;空切片表示可以发布。
// 返回的 error 只表示"无法完成校验"(草稿不存在、JSON 损坏),不表示"校验未通过"。
func (s *TemplateService) ValidateDraft(ctx context.Context, key string) ([]Issue, error) {
	d, err := s.store.GetDraft(ctx, key)
	if err != nil {
		return nil, err
	}
	doc, err := ParseGraphDoc(d.Graph)
	if err != nil {
		return nil, err
	}
	return s.val.Validate(doc), nil
}

// Publish 校验草稿,通过后发布为新版本并返回版本号。未通过时返回 *ValidationError。
// 发布的是读取那一刻的草稿内容;发布后草稿保留,可以继续编辑。
func (s *TemplateService) Publish(ctx context.Context, key, by string) (int, error) {
	d, err := s.store.GetDraft(ctx, key)
	if err != nil {
		return 0, err
	}
	doc, err := ParseGraphDoc(d.Graph)
	if err != nil {
		return 0, err
	}
	if issues := s.val.Validate(doc); len(issues) > 0 {
		return 0, &ValidationError{Issues: issues}
	}
	ver, err := s.store.PublishVersion(ctx, Definition{
		Key: key, Name: d.Name, Graph: d.Graph, CreatedBy: by, CreatedAt: s.now(),
	})
	if err != nil {
		return 0, err
	}
	if s.onPublish != nil {
		s.onPublish(key)
	}
	return ver, nil
}

// RestoreDraft 把某个已发布版本的内容复制回草稿(覆盖当前草稿)。
// 随后再 Publish,就得到一个内容与旧版本相同的新版本。
func (s *TemplateService) RestoreDraft(ctx context.Context, key string, version int, by string) (*Draft, error) {
	def, err := s.store.GetVersion(ctx, key, version)
	if err != nil {
		return nil, err
	}
	cur, err := s.store.GetDraft(ctx, key)
	if err != nil {
		return nil, err
	}
	d := Draft{Key: key, Name: def.Name, Graph: def.Graph, Revision: cur.Revision, UpdatedBy: by, UpdatedAt: s.now()}
	rev, err := s.store.UpdateDraft(ctx, d)
	if err != nil {
		return nil, err
	}
	d.Revision = rev
	return &d, nil
}

func (s *TemplateService) List(ctx context.Context) ([]TemplateSummary, error) {
	return s.store.ListTemplates(ctx)
}

func (s *TemplateService) ListVersions(ctx context.Context, key string) ([]VersionSummary, error) {
	return s.store.ListVersions(ctx, key)
}

func (s *TemplateService) GetVersion(ctx context.Context, key string, version int) (*Definition, error) {
	return s.store.GetVersion(ctx, key, version)
}
