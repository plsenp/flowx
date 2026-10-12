// 外部测试包:它同时依赖 flowx(接口)和 executor(实现),
// 依赖方向 flowx_test → executor → flowx 是无环的。
// 若写成白盒包 package flowx,测试本身属于 flowx,再 import executor 就会形成
// flowx(测试) → executor → flowx 的循环依赖,Go 不允许。
package flowx_test

import (
	"context"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/plsenp/flowx"
	"github.com/plsenp/flowx/executor"
)

// memStore 是 flowx.DefinitionStore 的内存实现,语义与 pg 实现保持一致:
// 乐观锁、版本号单调递增、错误值相同。
type memStore struct {
	drafts map[string]*flowx.Draft
	defs   map[string][]flowx.Definition // 下标 i 对应版本 i+1
}

func newMemStore() *memStore {
	return &memStore{drafts: map[string]*flowx.Draft{}, defs: map[string][]flowx.Definition{}}
}

func (m *memStore) CreateDraft(_ context.Context, d flowx.Draft) error {
	if _, ok := m.drafts[d.Key]; ok {
		return flowx.ErrTemplateExists
	}
	c := d
	m.drafts[d.Key] = &c
	return nil
}

func (m *memStore) GetDraft(_ context.Context, key string) (*flowx.Draft, error) {
	d, ok := m.drafts[key]
	if !ok {
		return nil, flowx.ErrTemplateNotFound
	}
	c := *d
	return &c, nil
}

func (m *memStore) UpdateDraft(_ context.Context, d flowx.Draft) (int, error) {
	cur, ok := m.drafts[d.Key]
	if !ok {
		return 0, flowx.ErrTemplateNotFound
	}
	if cur.Revision != d.Revision {
		return 0, flowx.ErrDraftConflict
	}
	cur.Name, cur.Graph, cur.UpdatedBy, cur.UpdatedAt = d.Name, d.Graph, d.UpdatedBy, d.UpdatedAt
	cur.Revision++
	return cur.Revision, nil
}

func (m *memStore) ListTemplates(context.Context) ([]flowx.TemplateSummary, error) {
	var out []flowx.TemplateSummary
	for k, d := range m.drafts {
		out = append(out, flowx.TemplateSummary{Key: k, Name: d.Name, LatestVersion: len(m.defs[k]), UpdatedBy: d.UpdatedBy, UpdatedAt: d.UpdatedAt})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (m *memStore) PublishVersion(_ context.Context, def flowx.Definition) (int, error) {
	def.Version = len(m.defs[def.Key]) + 1
	m.defs[def.Key] = append(m.defs[def.Key], def)
	return def.Version, nil
}

func (m *memStore) GetVersion(_ context.Context, key string, version int) (*flowx.Definition, error) {
	vs := m.defs[key]
	if version < 1 || version > len(vs) {
		return nil, flowx.ErrVersionNotFound
	}
	d := vs[version-1]
	return &d, nil
}

func (m *memStore) GetLatest(ctx context.Context, key string) (*flowx.Definition, error) {
	return m.GetVersion(ctx, key, len(m.defs[key]))
}

func (m *memStore) ListVersions(_ context.Context, key string) ([]flowx.VersionSummary, error) {
	var out []flowx.VersionSummary
	for i := len(m.defs[key]) - 1; i >= 0; i-- {
		d := m.defs[key][i]
		out = append(out, flowx.VersionSummary{Version: d.Version, Name: d.Name, CreatedBy: d.CreatedBy, CreatedAt: d.CreatedAt})
	}
	return out, nil
}

// ───────── 测试 ─────────

const approvalGraphJSON = `{
  "nodes": [
    {"id":"start","type":"start"},
    {"id":"a","type":"approval","config":{"mode":"all","assignee":{"type":"user","ids":["u1"]}}},
    {"id":"end","type":"end"}
  ],
  "edges": [{"id":"e1","from":"start","to":"a"},{"id":"e2","from":"a","to":"end"}]
}`

func newTestService(t *testing.T, opts ...flowx.TemplateOption) (*flowx.TemplateService, *memStore) {
	t.Helper()
	reg, err := flowx.NewRegistry(executor.Defaults()...)
	if err != nil {
		t.Fatal(err)
	}
	st := newMemStore()
	fixed := time.Date(2026, 10, 14, 9, 0, 0, 0, time.UTC)
	opts = append([]flowx.TemplateOption{flowx.WithClock(func() time.Time { return fixed })}, opts...)
	return flowx.NewTemplateService(st, flowx.NewValidator(reg, nil), opts...), st
}

func TestCreateTemplate(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)

	d, err := svc.Create(ctx, "leave", "请假", "u1")
	if err != nil {
		t.Fatal(err)
	}
	if d.Revision != 1 || d.Key != "leave" {
		t.Errorf("unexpected draft: %+v", d)
	}
	// 初始骨架必须本身就是合法的:新建后立即能发布
	if is, err := svc.ValidateDraft(ctx, "leave"); err != nil || len(is) != 0 {
		t.Fatalf("skeleton should validate, err=%v issues=%v", err, is)
	}

	if _, err := svc.Create(ctx, "leave", "请假", "u1"); !errors.Is(err, flowx.ErrTemplateExists) {
		t.Errorf("duplicate key: want ErrTemplateExists, got %v", err)
	}
	for _, bad := range []string{"", "Leave", "1leave", "leave-1", "has space"} {
		if _, err := svc.Create(ctx, bad, "x", "u1"); !errors.Is(err, flowx.ErrInvalidTemplate) {
			t.Errorf("key %q: want ErrInvalidTemplate, got %v", bad, err)
		}
	}
	if _, err := svc.Create(ctx, "ok_key", "   ", "u1"); !errors.Is(err, flowx.ErrInvalidTemplate) {
		t.Errorf("blank name: want ErrInvalidTemplate, got %v", err)
	}
}

func TestSaveDraftOptimisticLock(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	d, _ := svc.Create(ctx, "leave", "请假", "u1")

	saved, err := svc.SaveDraft(ctx, "leave", "请假", []byte(approvalGraphJSON), d.Revision, "u1")
	if err != nil {
		t.Fatal(err)
	}
	if saved.Revision != d.Revision+1 {
		t.Errorf("revision = %d, want %d", saved.Revision, d.Revision+1)
	}

	// 第二个设计师仍拿着旧的 revision 保存:必须被拒绝,而不是悄悄覆盖
	_, err = svc.SaveDraft(ctx, "leave", "请假", []byte(approvalGraphJSON), d.Revision, "u2")
	if !errors.Is(err, flowx.ErrDraftConflict) {
		t.Fatalf("stale revision: want ErrDraftConflict, got %v", err)
	}
	if _, err := svc.SaveDraft(ctx, "nope", "x", []byte(approvalGraphJSON), 1, "u1"); !errors.Is(err, flowx.ErrTemplateNotFound) {
		t.Errorf("unknown key: want ErrTemplateNotFound, got %v", err)
	}
}

func TestSaveDraftRejectsBadJSONButAcceptsIncompleteGraph(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	d, _ := svc.Create(ctx, "leave", "请假", "u1")

	if _, err := svc.SaveDraft(ctx, "leave", "请假", []byte(`{"nodes":[],"edges":[],"bogus":1}`), d.Revision, "u1"); !errors.Is(err, flowx.ErrInvalidGraphJSON) {
		t.Errorf("unknown field: want ErrInvalidGraphJSON, got %v", err)
	}
	// 草稿允许是半成品:只有一个 start 节点,保存应当成功
	half := `{"nodes":[{"id":"start","type":"start"}],"edges":[]}`
	if _, err := svc.SaveDraft(ctx, "leave", "请假", []byte(half), d.Revision, "u1"); err != nil {
		t.Errorf("incomplete draft should be saveable: %v", err)
	}
}

func TestPublishVersionsAreMonotonic(t *testing.T) {
	ctx := context.Background()
	var hooked []string
	svc, _ := newTestService(t, flowx.WithPublishHook(func(k string) { hooked = append(hooked, k) }))
	if _, err := svc.Create(ctx, "leave", "请假", "u1"); err != nil {
		t.Fatal(err)
	}

	v1, err := svc.Publish(ctx, "leave", "u1")
	if err != nil || v1 != 1 {
		t.Fatalf("first publish = %d, %v", v1, err)
	}
	v2, err := svc.Publish(ctx, "leave", "u1")
	if err != nil || v2 != 2 {
		t.Fatalf("second publish = %d, %v", v2, err)
	}
	if len(hooked) != 2 || hooked[0] != "leave" {
		t.Errorf("publish hook calls = %v", hooked)
	}

	vs, _ := svc.ListVersions(ctx, "leave")
	if len(vs) != 2 || vs[0].Version != 2 {
		t.Errorf("versions should be listed newest first: %+v", vs)
	}
	list, _ := svc.List(ctx)
	if len(list) != 1 || list[0].LatestVersion != 2 {
		t.Errorf("template list: %+v", list)
	}
}

func TestPublishRejectsInvalidDraft(t *testing.T) {
	ctx := context.Background()
	called := false
	svc, st := newTestService(t, flowx.WithPublishHook(func(string) { called = true }))
	d, _ := svc.Create(ctx, "leave", "请假", "u1")
	// 只有 start,没有 end:语法合法所以能存为草稿,但不能发布
	if _, err := svc.SaveDraft(ctx, "leave", "请假", []byte(`{"nodes":[{"id":"start","type":"start"}],"edges":[]}`), d.Revision, "u1"); err != nil {
		t.Fatal(err)
	}

	_, err := svc.Publish(ctx, "leave", "u1")
	var ve *flowx.ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("want *ValidationError, got %v", err)
	}
	if !hasCode(ve.Issues, flowx.CodeNoEnd) {
		t.Errorf("expected no_end among: [%s]", codesOf(ve.Issues))
	}
	if len(st.defs["leave"]) != 0 {
		t.Errorf("invalid draft must not produce a version")
	}
	if called {
		t.Errorf("publish hook must not run when publishing fails")
	}
}

func TestRestoreDraftThenPublishIsARollback(t *testing.T) {
	ctx := context.Background()
	svc, st := newTestService(t)
	d, _ := svc.Create(ctx, "leave", "请假", "u1")

	v1, err := svc.Publish(ctx, "leave", "u1") // v1:最小骨架
	if err != nil {
		t.Fatal(err)
	}
	// 修改草稿并发布 v2
	if _, err := svc.SaveDraft(ctx, "leave", "请假流程", []byte(approvalGraphJSON), d.Revision, "u1"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Publish(ctx, "leave", "u1"); err != nil {
		t.Fatal(err)
	}

	// 回滚到 v1:先复制回草稿,再发布成 v3
	restored, err := svc.RestoreDraft(ctx, "leave", v1, "u1")
	if err != nil {
		t.Fatal(err)
	}
	old, _ := svc.GetVersion(ctx, "leave", v1)
	if string(restored.Graph) != string(old.Graph) || restored.Name != old.Name {
		t.Errorf("restored draft should equal version %d", v1)
	}
	v3, err := svc.Publish(ctx, "leave", "u1")
	if err != nil || v3 != 3 {
		t.Fatalf("rollback publish = %d, %v", v3, err)
	}
	// 旧版本纹丝不动:回滚是发布新版本,不是改写历史
	if got := string(st.defs["leave"][0].Graph); got != string(old.Graph) {
		t.Errorf("version 1 was modified")
	}
	if _, err := svc.RestoreDraft(ctx, "leave", 99, "u1"); !errors.Is(err, flowx.ErrVersionNotFound) {
		t.Errorf("unknown version: want ErrVersionNotFound, got %v", err)
	}
}

func TestCachedGraphRepo(t *testing.T) {
	ctx := context.Background()
	svc, st := newTestService(t)
	if _, err := svc.Create(ctx, "leave", "请假", "u1"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Publish(ctx, "leave", "u1"); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 10, 14, 9, 0, 0, 0, time.UTC)
	repo := flowx.NewCachedGraphRepo(st, 5*time.Second, flowx.WithRepoClock(func() time.Time { return now }))

	g1, err := repo.Latest(ctx, "leave")
	if err != nil || g1.Version != 1 || g1.StartID != "start" {
		t.Fatalf("Latest = %+v, %v", g1, err)
	}
	// 已发布版本不可变:Get 命中缓存,返回同一个对象
	if g, _ := repo.Get(ctx, "leave", 1); g != g1 {
		t.Errorf("Get should return the cached graph")
	}

	// 发布 v2;TTL 内 Latest 仍是 v1,Invalidate 之后立即看到 v2
	d, _ := svc.GetDraft(ctx, "leave")
	if _, err := svc.SaveDraft(ctx, "leave", "请假", []byte(approvalGraphJSON), d.Revision, "u1"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Publish(ctx, "leave", "u1"); err != nil {
		t.Fatal(err)
	}
	if g, _ := repo.Latest(ctx, "leave"); g.Version != 1 {
		t.Errorf("within TTL Latest should still be v1, got v%d", g.Version)
	}
	repo.Invalidate("leave")
	if g, _ := repo.Latest(ctx, "leave"); g.Version != 2 {
		t.Errorf("after Invalidate Latest should be v2, got v%d", g.Version)
	}

	// 再发布 v3:TTL 内 Latest 仍是 v2;TTL 过期后无需 Invalidate 也会刷新
	// (多实例部署时,别的进程就是靠 TTL 看到新版本的)
	d, _ = svc.GetDraft(ctx, "leave")
	if _, err := svc.SaveDraft(ctx, "leave", "请假", []byte(approvalGraphJSON), d.Revision, "u1"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Publish(ctx, "leave", "u1"); err != nil {
		t.Fatal(err)
	}
	if g, _ := repo.Latest(ctx, "leave"); g.Version != 2 {
		t.Errorf("within TTL Latest should still be v2, got v%d", g.Version)
	}
	now = now.Add(time.Minute)
	if g, _ := repo.Latest(ctx, "leave"); g.Version != 3 {
		t.Errorf("after TTL Latest should be v3, got v%d", g.Version)
	}
	if _, err := repo.Latest(ctx, "nope"); !errors.Is(err, flowx.ErrVersionNotFound) {
		t.Errorf("unknown key: want ErrVersionNotFound, got %v", err)
	}
}
