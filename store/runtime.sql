-- 运行层查询:instance / token / task / history / outbox 的写入。
--
-- 约定:
--   * 参数一律用 sqlc.arg(name) / sqlc.narg(name),生成的字段名只取决于这里写的名字,
--     不依赖位置;narg 表示可空。
--   * :batchexec / :batchone 是 pgx 专用的批量模式:一次网络往返发完整批语句。
--     INSERT 用 :batchexec;按主键 UPDATE 用 :batchone + RETURNING id,
--     零行匹配时 pgx 返回 ErrNoRows,store.go 把它转成 ErrInvariant。

-- ═════════════════════════ instance ═════════════════════════

-- name: LockInstanceForUpdate :one
-- 加行锁并读取实例。事务内必须先调用它,再读 token / task:
-- 同一实例的操作在这里排队,锁释放后读到的一定是前一个事务提交的结果。
SELECT def_key, def_version, starter, status, vars, version
  FROM wf_instance
 WHERE id = sqlc.arg(id)
   FOR UPDATE;

-- name: GetInstanceDef :one
-- def_key / def_version 创建后永不改变,可以在事务外读取。
SELECT def_key, def_version
  FROM wf_instance
 WHERE id = sqlc.arg(id);

-- name: InsertInstance :exec
INSERT INTO wf_instance (id, def_key, def_version, biz_key, starter, status, vars, version, created_at, updated_at, finished_at)
VALUES (sqlc.arg(id), sqlc.arg(def_key), sqlc.arg(def_version), sqlc.arg(biz_key), sqlc.arg(starter), sqlc.arg(status),
        sqlc.arg(vars), 1, sqlc.arg(now), sqlc.arg(now), sqlc.narg(finished_at));

-- name: UpdateInstance :execrows
-- 乐观锁:WHERE version = expect_version,返回 0 行表示别的事务已经改过。
-- vars / finished_at 传 NULL 时 COALESCE 保留原值,不重写可能较大的 JSONB 列。
UPDATE wf_instance
   SET status      = sqlc.arg(status),
       version     = version + 1,
       updated_at  = sqlc.arg(now),
       finished_at = COALESCE(sqlc.narg(finished_at), finished_at),
       vars        = COALESCE(sqlc.narg(vars), vars)
 WHERE id = sqlc.arg(id)
   AND version = sqlc.arg(expect_version);

-- ═════════════════════════ token ═════════════════════════

-- name: LoadAliveTokens :many
-- 只加载未消费的 token,快照不会随流程变长而膨胀。
SELECT id, node_id, status, scope
  FROM wf_token
 WHERE instance_id = sqlc.arg(instance_id)
   AND status <> 'consumed'
 ORDER BY seq;

-- name: InsertToken :batchexec
INSERT INTO wf_token (id, instance_id, node_id, status, scope, created_at, updated_at)
VALUES (sqlc.arg(id), sqlc.arg(instance_id), sqlc.arg(node_id), sqlc.arg(status), sqlc.arg(scope),
        sqlc.arg(now), sqlc.arg(now));

-- name: UpdateToken :batchone
UPDATE wf_token
   SET node_id = sqlc.arg(node_id), status = sqlc.arg(status), scope = sqlc.arg(scope),
       updated_at = sqlc.arg(now)
 WHERE id = sqlc.arg(id)
RETURNING id;

-- ═════════════════════════ task ═════════════════════════

-- name: LoadTasks :many
-- 加载该实例的全部任务(含已完成、已取消),
-- 这样重复点击已完成的任务时能查到它,而不是误报"任务不存在"。
SELECT id, token_id, node_id, assignee, status, action, comment, parent_task_id
  FROM wf_task
 WHERE instance_id = sqlc.arg(instance_id)
 ORDER BY seq;

-- name: GetInstanceIDOfTask :one
-- 事务外按 task id 定位实例,只用于决定该锁哪个实例。
SELECT instance_id
  FROM wf_task
 WHERE id = sqlc.arg(id);

-- name: InsertTask :batchexec
INSERT INTO wf_task (id, instance_id, token_id, node_id, parent_task_id, assignee, status, action, comment, created_at, updated_at)
VALUES (sqlc.arg(id), sqlc.arg(instance_id), sqlc.arg(token_id), sqlc.arg(node_id), sqlc.arg(parent_task_id), sqlc.arg(assignee),
        sqlc.arg(status), sqlc.arg(action), sqlc.arg(comment), sqlc.arg(now), sqlc.arg(now));

-- name: UpdateTask :batchone
UPDATE wf_task
   SET status = sqlc.arg(status), action = sqlc.arg(action), comment = sqlc.arg(comment),
       assignee = sqlc.arg(assignee), updated_at = sqlc.arg(now)
 WHERE id = sqlc.arg(id)
RETURNING id;

-- ═════════════════════════ history / outbox(只追加) ═════════════════════════

-- name: InsertHistory :batchexec
-- 实例级事件(start / finish / withdraw)的 token_id、node_id 是空串,不是 NULL。
INSERT INTO wf_history (instance_id, token_id, node_id, event, operator, comment, created_at)
VALUES (sqlc.arg(instance_id), sqlc.arg(token_id), sqlc.arg(node_id), sqlc.arg(event),
        sqlc.arg(operator), sqlc.arg(comment), sqlc.arg(now));

-- name: InsertOutbox :batchexec
INSERT INTO wf_outbox (id, instance_id, topic, payload, status, next_retry_at, created_at)
VALUES (sqlc.arg(id), sqlc.arg(instance_id), sqlc.arg(topic), sqlc.arg(payload), 'pending',
        sqlc.arg(now), sqlc.arg(now));