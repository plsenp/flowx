-- 工作流引擎表结构 (PostgreSQL 14+)
--
-- 和 MySQL 版(schema.sql)的主要差异:
--   1. PG 是堆表,没有 InnoDB 聚簇主键的页分裂问题,所以直接用 id 做主键;
--      只在需要"稳定加载顺序"的表上额外加 seq 自增列。
--   2. 大量使用部分索引:token 只索引未消费的,task 的超时扫描只索引 pending 的,
--      outbox 只索引待投递的。已完成的历史数据不会拖大索引。
--   3. UPDATE 的 RowsAffected 是"匹配行数",没有 MySQL 的 clientFoundRows 问题。
--   4. 引擎事务使用 READ COMMITTED(由 Store.Tx 设置,不依赖库的默认值)。
--
-- 约定(与 MySQL 版一致):
--   - 引擎代码用 string 扫描的列一律 NOT NULL DEFAULT '',避免 Scan 遇到 NULL 报错
--   - 不建外键:所有写入都在持有实例行锁的事务里由引擎完成
--   - 状态用 VARCHAR 而不是枚举类型:加状态值不需要 ALTER TYPE
--   - 时间统一 TIMESTAMPTZ

-- ═════════════════════════ 定义层 ═════════════════════════

-- 设计器里的工作副本,每个流程一行,可随意覆盖
CREATE TABLE wf_definition_draft (
  def_key    VARCHAR(64)  PRIMARY KEY,
  name       VARCHAR(128) NOT NULL,
  graph      JSONB        NOT NULL,
  revision  INT          NOT NULL,
  updated_by VARCHAR(64)  NOT NULL DEFAULT '',
  updated_at TIMESTAMPTZ  NOT NULL
);

-- 已发布版本:不可变,只 INSERT,绝不 UPDATE graph。
-- 发布 = 校验通过后,在事务内取 MAX(version)+1 插入一行。
-- 注意:JSONB 不保留对象键顺序和重复键,数组顺序会保留,对图定义没有影响。
CREATE TABLE wf_definition (
  id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  def_key    VARCHAR(64)  NOT NULL,
  version    INT          NOT NULL,
  name       VARCHAR(128) NOT NULL,
  graph      JSONB        NOT NULL,
  created_by VARCHAR(64)  NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ  NOT NULL,
  UNIQUE (def_key, version)
);

-- ═════════════════════════ 运行层 ═════════════════════════

CREATE TABLE wf_instance (
  id          TEXT         PRIMARY KEY,
  def_key     VARCHAR(64)  NOT NULL,
  def_version INT          NOT NULL,             -- 实例绑定启动时的版本,创建后永不改变
  biz_key     VARCHAR(64)  NOT NULL DEFAULT '',  -- 关联 OA 业务单据,如请假单号
  starter     VARCHAR(64)  NOT NULL,
  status      VARCHAR(16)  NOT NULL,             -- running / approved / rejected / withdrawn
  vars        JSONB        NOT NULL,             -- 表单数据 + 流程变量
  version     BIGINT       NOT NULL DEFAULT 1,   -- 乐观锁,Flush 时 WHERE version=$n
  created_at  TIMESTAMPTZ  NOT NULL,
  updated_at  TIMESTAMPTZ  NOT NULL,
  finished_at TIMESTAMPTZ
);
CREATE INDEX idx_instance_starter ON wf_instance (starter, created_at);          -- "我发起的"
CREATE INDEX idx_instance_biz     ON wf_instance (biz_key) WHERE biz_key <> '';  -- 业务单据反查流程
CREATE INDEX idx_instance_def     ON wf_instance (def_key, status);              -- 某流程有多少在途
CREATE INDEX idx_instance_running ON wf_instance (updated_at) WHERE status = 'running';  -- 找长时间无进展的实例

CREATE TABLE wf_token (
  id          TEXT         PRIMARY KEY,
  seq         BIGINT       GENERATED ALWAYS AS IDENTITY,   -- 保证加载顺序稳定
  instance_id TEXT         NOT NULL,
  node_id     VARCHAR(64)  NOT NULL,
  status      VARCHAR(16)  NOT NULL,                       -- active / waiting / consumed
  scope       VARCHAR(255) NOT NULL DEFAULT '',            -- "f1/f2",顶层为空串;嵌套深度需在发布校验里限制
  created_at  TIMESTAMPTZ  NOT NULL,
  updated_at  TIMESTAMPTZ  NOT NULL
);
-- 加载只取未消费的 token,部分索引不会随流程变长而膨胀
CREATE INDEX idx_token_alive ON wf_token (instance_id, seq) WHERE status <> 'consumed';

CREATE TABLE wf_task (
  id             TEXT          PRIMARY KEY,
  seq            BIGINT        GENERATED ALWAYS AS IDENTITY,
  instance_id    TEXT          NOT NULL,
  token_id       TEXT          NOT NULL,
  node_id        VARCHAR(64)   NOT NULL,
  parent_task_id TEXT          NOT NULL DEFAULT '',   -- 预留给加签(任务树),目前未使用
  assignee       VARCHAR(64)   NOT NULL,              -- 进入节点时解析并固化,组织架构变动不影响
  status         VARCHAR(16)   NOT NULL,              -- pending / done / cancelled(后续:waiting / transferred)
  action         VARCHAR(16)   NOT NULL DEFAULT '',
  comment        VARCHAR(1000) NOT NULL DEFAULT '',
  due_at         TIMESTAMPTZ,                         -- 超时时间,NULL 表示不超时,目前未写入
  created_at     TIMESTAMPTZ   NOT NULL,
  updated_at     TIMESTAMPTZ   NOT NULL
);
CREATE INDEX idx_task_inst     ON wf_task (instance_id, seq);                -- 加载:全部任务
CREATE INDEX idx_task_assignee ON wf_task (assignee, status, created_at);    -- "我的待办" / "我已办"
CREATE INDEX idx_task_due      ON wf_task (due_at)
  WHERE status = 'pending' AND due_at IS NOT NULL;                           -- 超时扫描

-- 只追加,从不 UPDATE。既是审计日志,也是退回时"已走过哪些节点"的数据来源。
-- 实例级事件(start/finish/withdraw)没有 token 和 node,Flush 写入的是空串,不是 NULL。
CREATE TABLE wf_history (
  seq         BIGINT        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  instance_id TEXT          NOT NULL,
  token_id    TEXT          NOT NULL DEFAULT '',
  node_id     VARCHAR(64)   NOT NULL DEFAULT '',
  event       VARCHAR(32)   NOT NULL,              -- start/enter/approve/reject/join/withdraw/finish...
  operator    VARCHAR(64)   NOT NULL DEFAULT '',
  comment     VARCHAR(1000) NOT NULL DEFAULT '',
  created_at  TIMESTAMPTZ   NOT NULL               -- 同一次 Flush 的 created_at 相同,顺序以 seq 为准
);
CREATE INDEX idx_history_inst ON wf_history (instance_id, seq);

-- 事务内写入,事务提交后由后台 worker 异步投递
CREATE TABLE wf_outbox (
  id            TEXT         PRIMARY KEY,           -- 来自 NewID,消费方据此去重
  instance_id   TEXT         NOT NULL,
  topic         VARCHAR(64)  NOT NULL,
  payload       JSONB        NOT NULL,
  status        VARCHAR(16)  NOT NULL DEFAULT 'pending',   -- pending / sent / dead
  attempts      INT          NOT NULL DEFAULT 0,
  next_retry_at TIMESTAMPTZ  NOT NULL,
  last_error    VARCHAR(500) NOT NULL DEFAULT '',
  created_at    TIMESTAMPTZ  NOT NULL,
  sent_at       TIMESTAMPTZ
);
CREATE INDEX idx_outbox_poll ON wf_outbox (next_retry_at) WHERE status = 'pending';

-- ═════════════════════════ 常用查询(参考) ═════════════════════════

-- 引擎加载(同一事务内,必须先锁实例行再读其他表):
--   SELECT ... FROM wf_instance WHERE id = $1 FOR UPDATE;
--   SELECT ... FROM wf_token    WHERE instance_id = $1 AND status <> 'consumed' ORDER BY seq;
--   SELECT ... FROM wf_task     WHERE instance_id = $1 ORDER BY seq;

-- 我的待办:
--   SELECT t.id, t.instance_id, t.node_id, t.created_at, i.biz_key, i.starter
--     FROM wf_task t JOIN wf_instance i ON i.id = t.instance_id
--    WHERE t.assignee = $1 AND t.status = 'pending'
--    ORDER BY t.created_at DESC LIMIT 20;

-- outbox worker 取任务(多 worker 并行不重复抢):
--   SELECT id, topic, payload FROM wf_outbox
--    WHERE status = 'pending' AND next_retry_at <= now()
--    ORDER BY next_retry_at LIMIT 50
--    FOR UPDATE SKIP LOCKED;

-- 超时扫描:
--   SELECT id, instance_id FROM wf_task
--    WHERE status = 'pending' AND due_at <= now()
--    ORDER BY due_at LIMIT 100;

-- 退回时查"已走过的节点":
--   SELECT node_id, token_id FROM wf_history
--    WHERE instance_id = $1 AND event = 'enter' ORDER BY seq;