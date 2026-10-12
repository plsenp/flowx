package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	// import 路径按你的 go.mod 的 module 名,以及拆分后的目录结构调整。
	"github.com/plsenp/flowx"
	"github.com/plsenp/flowx/store/internal/dbgen"
)

// DefinitionStore 实现 flowx.DefinitionStore。SQL 来自 db/query/definition.sql。
type DefinitionStore struct {
	q *dbgen.Queries
}

var _ flowx.DefinitionStore = (*DefinitionStore)(nil)

func NewDefinitionStore(pool *pgxpool.Pool) *DefinitionStore {
	return &DefinitionStore{q: dbgen.New(pool)}
}

// ═══════════════════════════ 草稿 ═══════════════════════════

func (s *DefinitionStore) CreateDraft(ctx context.Context, d flowx.Draft) error {
	n, err := s.q.InsertDraft(ctx, dbgen.InsertDraftParams{
		DefKey: d.Key, Name: d.Name, Graph: d.Graph, UpdatedBy: d.UpdatedBy, Now: d.UpdatedAt,
	})
	if err != nil {
		return err
	}
	if n == 0 { // ON CONFLICT DO NOTHING:key 已存在
		return flowx.ErrTemplateExists
	}
	return nil
}

func (s *DefinitionStore) GetDraft(ctx context.Context, key string) (*flowx.Draft, error) {
	row, err := s.q.GetDraft(ctx, key)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, flowx.ErrTemplateNotFound
	}
	if err != nil {
		return nil, err
	}
	return &flowx.Draft{
		Key: row.DefKey, Name: row.Name, Graph: row.Graph,
		Revision: row.Revision, UpdatedBy: row.UpdatedBy, UpdatedAt: row.UpdatedAt,
	}, nil
}

func (s *DefinitionStore) UpdateDraft(ctx context.Context, d flowx.Draft) (int, error) {
	rev, err := s.q.UpdateDraft(ctx, dbgen.UpdateDraftParams{
		DefKey: d.Key, Name: d.Name, Graph: d.Graph, UpdatedBy: d.UpdatedBy,
		Now: d.UpdatedAt, ExpectRevision: d.Revision,
	})
	if err == nil {
		return rev, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, err
	}
	// 没有更新到行:区分"模板不存在"和"revision 对不上(被别人改过)"
	if _, gerr := s.q.GetDraft(ctx, d.Key); gerr != nil {
		if errors.Is(gerr, pgx.ErrNoRows) {
			return 0, flowx.ErrTemplateNotFound
		}
		return 0, gerr
	}
	return 0, flowx.ErrDraftConflict
}

func (s *DefinitionStore) ListTemplates(ctx context.Context) ([]flowx.TemplateSummary, error) {
	rows, err := s.q.ListTemplates(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]flowx.TemplateSummary, 0, len(rows))
	for _, r := range rows {
		out = append(out, flowx.TemplateSummary{
			Key: r.DefKey, Name: r.Name, LatestVersion: r.LatestVersion,
			UpdatedBy: r.UpdatedBy, UpdatedAt: r.UpdatedAt,
		})
	}
	return out, nil
}

// ═══════════════════════════ 已发布版本 ═══════════════════════════

// maxPublishAttempts:并发发布同一个模板时,后到的会因唯一约束冲突失败,重新取号重试。
const maxPublishAttempts = 3

func (s *DefinitionStore) PublishVersion(ctx context.Context, def flowx.Definition) (int, error) {
	for attempt := 0; attempt < maxPublishAttempts; attempt++ {
		ver, err := s.q.NextDefinitionVersion(ctx, def.Key)
		if err != nil {
			return 0, err
		}
		err = s.q.InsertDefinition(ctx, dbgen.InsertDefinitionParams{
			DefKey: def.Key, Version: ver, Name: def.Name, Graph: def.Graph,
			CreatedBy: def.CreatedBy, Now: def.CreatedAt,
		})
		if err == nil {
			return ver, nil
		}
		if !isUniqueViolation(err) {
			return 0, err
		}
		// 别的发布抢先用了这个版本号,重新取号
	}
	return 0, errors.New("publish definition: too many concurrent publishes, try again")
}

func (s *DefinitionStore) GetVersion(ctx context.Context, key string, version int) (*flowx.Definition, error) {
	row, err := s.q.GetDefinition(ctx, dbgen.GetDefinitionParams{DefKey: key, Version: version})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, flowx.ErrVersionNotFound
	}
	if err != nil {
		return nil, err
	}
	return &flowx.Definition{
		Key: row.DefKey, Version: row.Version, Name: row.Name, Graph: row.Graph,
		CreatedBy: row.CreatedBy, CreatedAt: row.CreatedAt,
	}, nil
}

func (s *DefinitionStore) GetLatest(ctx context.Context, key string) (*flowx.Definition, error) {
	row, err := s.q.GetLatestDefinition(ctx, key)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, flowx.ErrVersionNotFound
	}
	if err != nil {
		return nil, err
	}
	return &flowx.Definition{
		Key: row.DefKey, Version: row.Version, Name: row.Name, Graph: row.Graph,
		CreatedBy: row.CreatedBy, CreatedAt: row.CreatedAt,
	}, nil
}

func (s *DefinitionStore) ListVersions(ctx context.Context, key string) ([]flowx.VersionSummary, error) {
	rows, err := s.q.ListDefinitionVersions(ctx, key)
	if err != nil {
		return nil, err
	}
	out := make([]flowx.VersionSummary, 0, len(rows))
	for _, r := range rows {
		out = append(out, flowx.VersionSummary{
			Version: r.Version, Name: r.Name, CreatedBy: r.CreatedBy, CreatedAt: r.CreatedAt,
		})
	}
	return out, nil
}

func isUniqueViolation(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "23505"
}