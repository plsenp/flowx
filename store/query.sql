-- 读侧查询:面向"我的待办/已办、我发起的、实例详情"的展示型读取。
--
-- 与 runtime.sql 的分工:runtime.sql 只在持有实例行锁的事务里由引擎调用,
-- 参与状态推进;这里的查询全部是事务外的只读,只给业务方(OA)展示用,
-- 不改任何状态,也不被引擎调用。
--
-- 约定与 runtime.sql 一致:参数一律用 sqlc.arg(name),生成的字段名只取决于
-- 这里写的名字,不依赖位置。
--
-- 可选条件写成 (sqlc.arg(x)::text = '' OR col = sqlc.arg(x)::text):
-- 空串表示"该条件不过滤"。这里必须显式 ::text——sqlc 看到参数与 '' 比较
-- 会把它推成 interface{},调用方就能塞进任意类型,把类型检查丢掉。
--
-- 这些查询刻意只回 id 与引擎自己知道的字段。审批人的姓名、所属部门、
-- 消息文案一律由调用方补齐:引擎不认识 sys_user,也不该认识。

-- ═════════════════════════ 待办 / 已办 ═════════════════════════

-- name: ListPendingTasks :many
-- 某人的待办。
--
-- status 含 waiting:它是"加签阻塞中"的待办——门控未开,本人还不能操作,
-- 但必须出现在列表里,否则加签后这条待办会从双方视图里同时消失。
SELECT t.id, t.instance_id, t.token_id, t.node_id, t.status, t.action, t.comment,
       t.parent_task_id, t.created_at, t.updated_at,
       i.def_key, i.def_version, i.biz_key, i.starter, i.status AS instance_status,
       d.name AS def_name
  FROM wf_task t
  JOIN wf_instance i ON i.id = t.instance_id
  JOIN wf_definition d ON d.def_key = i.def_key AND d.version = i.def_version
 WHERE t.assignee = sqlc.arg(assignee)
   AND t.status IN ('pending', 'waiting')
   AND (sqlc.arg(def_key)::text = '' OR i.def_key = sqlc.arg(def_key)::text)
 ORDER BY t.created_at DESC, t.seq DESC
 LIMIT sqlc.arg(limit_rows) OFFSET sqlc.arg(offset_rows);

-- name: CountPendingTasks :one
SELECT count(*)
  FROM wf_task t
  JOIN wf_instance i ON i.id = t.instance_id
 WHERE t.assignee = sqlc.arg(assignee)
   AND t.status IN ('pending', 'waiting')
   AND (sqlc.arg(def_key)::text = '' OR i.def_key = sqlc.arg(def_key)::text);

-- name: ListDoneTasks :many
-- 某人已办。
--
-- 只取 status='done'(approve 与 reject 都算已办):
--   transferred 是"已转交他人"的审计痕迹,活是别人办的;
--   cancelled   是流程撤回或某个分支被否决后作废的待办,本人从未处理。
-- 两者都不该出现在"我已办"里。
SELECT t.id, t.instance_id, t.token_id, t.node_id, t.status, t.action, t.comment,
       t.parent_task_id, t.created_at, t.updated_at,
       i.def_key, i.def_version, i.biz_key, i.starter, i.status AS instance_status,
       d.name AS def_name
  FROM wf_task t
  JOIN wf_instance i ON i.id = t.instance_id
  JOIN wf_definition d ON d.def_key = i.def_key AND d.version = i.def_version
 WHERE t.assignee = sqlc.arg(assignee)
   AND t.status = 'done'
   AND (sqlc.arg(def_key)::text = '' OR i.def_key = sqlc.arg(def_key)::text)
 ORDER BY t.updated_at DESC, t.seq DESC
 LIMIT sqlc.arg(limit_rows) OFFSET sqlc.arg(offset_rows);

-- name: CountDoneTasks :one
SELECT count(*)
  FROM wf_task t
  JOIN wf_instance i ON i.id = t.instance_id
 WHERE t.assignee = sqlc.arg(assignee)
   AND t.status = 'done'
   AND (sqlc.arg(def_key)::text = '' OR i.def_key = sqlc.arg(def_key)::text);

-- ═════════════════════════ 实例列表 ═════════════════════════

-- name: ListInstances :many
-- 实例列表。starter 非空 = "我发起的";biz_key 非空 = 按业务单据反查流程。
-- status / def_key 用于按状态或按流程筛选。
SELECT i.id, i.def_key, i.def_version, i.biz_key, i.starter, i.status,
       i.created_at, i.updated_at, i.finished_at, d.name AS def_name
  FROM wf_instance i
  JOIN wf_definition d ON d.def_key = i.def_key AND d.version = i.def_version
 WHERE (sqlc.arg(starter)::text = '' OR i.starter = sqlc.arg(starter)::text)
   AND (sqlc.arg(biz_key)::text = '' OR i.biz_key = sqlc.arg(biz_key)::text)
   AND (sqlc.arg(def_key)::text = '' OR i.def_key = sqlc.arg(def_key)::text)
   AND (sqlc.arg(status)::text = '' OR i.status = sqlc.arg(status)::text)
 ORDER BY i.updated_at DESC
 LIMIT sqlc.arg(limit_rows) OFFSET sqlc.arg(offset_rows);

-- name: CountInstances :one
SELECT count(*)
  FROM wf_instance i
 WHERE (sqlc.arg(starter)::text = '' OR i.starter = sqlc.arg(starter)::text)
   AND (sqlc.arg(biz_key)::text = '' OR i.biz_key = sqlc.arg(biz_key)::text)
   AND (sqlc.arg(def_key)::text = '' OR i.def_key = sqlc.arg(def_key)::text)
   AND (sqlc.arg(status)::text = '' OR i.status = sqlc.arg(status)::text);

-- ═════════════════════════ 实例详情 ═════════════════════════

-- name: GetInstance :one
-- vars 是表单数据 + 流程变量,由调用方自行解释。
SELECT i.id, i.def_key, i.def_version, i.biz_key, i.starter, i.status, i.vars,
       i.created_at, i.updated_at, i.finished_at, d.name AS def_name
  FROM wf_instance i
  JOIN wf_definition d ON d.def_key = i.def_key AND d.version = i.def_version
 WHERE i.id = sqlc.arg(id);

-- name: ListInstanceTasks :many
-- 详情页要看到该实例的全部任务:含已取消与已转交,
-- 它们解释了"为什么这个人不再是审批人"。
SELECT id, token_id, node_id, assignee, status, action, comment, parent_task_id,
       created_at, updated_at
  FROM wf_task
 WHERE instance_id = sqlc.arg(instance_id)
 ORDER BY seq;

-- name: ListAliveTokens :many
-- 该实例尚未消费的 token,即当前停留在哪些节点。
SELECT id, node_id, status, scope, created_at, updated_at
  FROM wf_token
 WHERE instance_id = sqlc.arg(instance_id)
   AND status <> 'consumed'
 ORDER BY seq;

-- name: ListInstanceHistory :many
-- 只追加的审计日志。同一批 Flush 写入的行 created_at 相同,
-- 先后顺序以 seq 为准。
SELECT seq, token_id, node_id, event, operator, comment, created_at
  FROM wf_history
 WHERE instance_id = sqlc.arg(instance_id)
 ORDER BY seq;
