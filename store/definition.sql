-- 定义层查询,供 TemplateService / GraphRepo 使用。
--
-- 模板的注册表就是草稿表:创建模板 = 插入草稿行,草稿行永不删除。
-- 已发布版本在 wf_definition,不可变,只 INSERT。

-- ═════════════════════════ 草稿 ═════════════════════════

-- name: InsertDraft :execrows
-- key 已存在时什么都不做并返回 0 行,由调用方转成 ErrTemplateExists。
INSERT INTO wf_definition_draft (def_key, name, graph, updated_by, updated_at, revision)
VALUES (sqlc.arg(def_key), sqlc.arg(name), sqlc.arg(graph), sqlc.arg(updated_by), sqlc.arg(now), 1)
ON CONFLICT (def_key) DO NOTHING;

-- name: GetDraft :one
SELECT * FROM wf_definition_draft
 WHERE def_key = sqlc.arg(def_key);

-- name: UpdateDraft :one
-- 乐观锁:只有库里的 revision 等于调用方看到的 revision 才更新。
-- 没有返回行(ErrNoRows)表示 key 不存在或已被别人改过,由调用方再查一次区分。
UPDATE wf_definition_draft
   SET name       = sqlc.arg(name),
       graph      = sqlc.arg(graph),
       updated_by = sqlc.arg(updated_by),
       updated_at = sqlc.arg(now),
       revision   = revision + 1
 WHERE def_key = sqlc.arg(def_key)
   AND revision = sqlc.arg(expect_revision)
RETURNING revision;

-- name: ListTemplates :many
-- latest_version 为 0 表示从未发布。
SELECT d.def_key, d.name, d.updated_by, d.updated_at,
       COALESCE(v.latest_version, 0)::int AS latest_version
  FROM wf_definition_draft d
  LEFT JOIN (SELECT def_key, MAX(version) AS latest_version
               FROM wf_definition
              GROUP BY def_key) v ON v.def_key = d.def_key
 ORDER BY d.updated_at DESC;

-- ═════════════════════════ 已发布版本 ═════════════════════════

-- name: GetDefinition :one
-- 已发布版本不可变,调用方应永久缓存结果。
SELECT * FROM wf_definition
 WHERE def_key = sqlc.arg(def_key) AND version = sqlc.arg(version);

-- name: GetLatestDefinition :one
SELECT * FROM wf_definition
 WHERE def_key = sqlc.arg(def_key)
 ORDER BY version DESC
 LIMIT 1;

-- name: NextDefinitionVersion :one
-- 并发发布由 UNIQUE (def_key, version) 兜底,后到的会报唯一约束冲突,调用方重试。
SELECT (COALESCE(MAX(version), 0) + 1)::int AS next_version
  FROM wf_definition
 WHERE def_key = sqlc.arg(def_key);

-- name: InsertDefinition :exec
-- 只 INSERT,绝不 UPDATE graph:已发布版本不可变。
INSERT INTO wf_definition (def_key, version, name, graph, created_by, created_at)
VALUES (sqlc.arg(def_key), sqlc.arg(version), sqlc.arg(name), sqlc.arg(graph),
        sqlc.arg(created_by), sqlc.arg(now));

-- name: ListDefinitionVersions :many
-- 不取 graph:列表页不需要,而且它可能很大。
SELECT version, name, created_by, created_at
  FROM wf_definition
 WHERE def_key = sqlc.arg(def_key)
 ORDER BY version DESC;