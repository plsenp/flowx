package store

//go:generate sqlc generate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	// sqlc 生成的包。import 路径按你的 go.mod 的 module 名调整。
	"github.com/plsenp/flowx"
	"github.com/plsenp/flowx/store/internal/dbgen"
)

var _ flowx.Storage = (*Store)(nil)

// Store 的 SQL 全部来自 db/query/*.sql,由 sqlc 生成到 internal/dbgen。
// 这里只手写 sqlc 生成不了的部分:事务与隔离级别、错误映射、
// 变更集到 sqlc 参数的转换,以及不变量检查。
type Store struct {
	pool *pgxpool.Pool
	q    *dbgen.Queries
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, q: dbgen.New(pool)}
}

// Tx 在一个 READ COMMITTED 事务里执行 fn。
//
// 隔离级别显式设置,不依赖库的默认值。事务内必须"先锁实例行,再读其他表":
// READ COMMITTED 下每条语句看到的都是语句开始时已提交的数据,
// 所以锁释放后读到的一定是前一个事务提交的结果。
//
// 死锁(40P01)和序列化失败(40001)映射成 ErrConflict,Engine.do 会整体重试。
func (s *Store) Tx(ctx context.Context, fn func(flowx.Tx) error) (err error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return mapPgErr(err)
	}
	defer func() {
		if err != nil {
			// ctx 可能已取消,回滚要用不会被取消的 ctx,否则连接会被丢弃
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	if err = fn(&pgTx{q: s.q.WithTx(tx)}); err != nil {
		return mapPgErr(err)
	}
	return mapPgErr(tx.Commit(ctx))
}

func (s *Store) InstanceOfTask(ctx context.Context, taskID string) (string, error) {
	id, err := s.q.GetInstanceIDOfTask(ctx, taskID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", flowx.ErrTaskNotFound
	}
	return id, err
}

func (s *Store) InstanceDef(ctx context.Context, instID string) (string, int, error) {
	row, err := s.q.GetInstanceDef(ctx, instID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", 0, flowx.ErrInstanceNotFound
	}
	return row.DefKey, row.DefVersion, err
}

func mapPgErr(err error) error {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		switch pe.Code {
		case "40001", "40P01": // serialization_failure, deadlock_detected
			return fmt.Errorf("%w: %w", flowx.ErrConflict, err)
		}
	}
	return err
}

// ═══════════════════════════ 加载 ═══════════════════════════

type pgTx struct{ q *dbgen.Queries }

func (t *pgTx) LoadForUpdate(ctx context.Context, id string) (*flowx.Snapshot, error) {
	row, err := t.q.LockInstanceForUpdate(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, flowx.ErrInstanceNotFound
	}
	if err != nil {
		return nil, err
	}
	s := &flowx.Snapshot{
		ID: id, DefKey: row.DefKey, DefVersion: row.DefVersion,
		Starter: row.Starter, Status: flowx.InstanceStatus(row.Status), Version: row.Version,
	}
	if s.Vars, err = decodeVars(row.Vars); err != nil {
		return nil, fmt.Errorf("decode vars of %s: %w", id, err)
	}

	toks, err := t.q.LoadAliveTokens(ctx, id)
	if err != nil {
		return nil, err
	}
	for _, r := range toks {
		s.Tokens = append(s.Tokens, flowx.Token{
			ID: r.ID, InstanceID: id, NodeID: r.NodeID, Status: flowx.TokenStatus(r.Status), Scope: r.Scope,
		})
	}

	tasks, err := t.q.LoadTasks(ctx, id)
	if err != nil {
		return nil, err
	}
	for _, r := range tasks {
		s.Tasks = append(s.Tasks, flowx.Task{
			ID: r.ID, InstanceID: id, TokenID: r.TokenID, NodeID: r.NodeID,
			Assignee: r.Assignee, Status: flowx.TaskStatus(r.Status), Action: flowx.Action(r.Action), Comment: r.Comment,
			ParentTaskID: r.ParentTaskID,
		})
	}
	return s, nil
}

// decodeVars 解码流程变量。数字规范化:整数 → int64,其余 → float64。
// 直接用 json.Unmarshal 会把所有数字变成 float64,金额 100 变成 100.0,
// 在整数取模、写回外部系统时会出问题。
func decodeVars(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if m == nil {
		return map[string]any{}, nil
	}
	for k, v := range m {
		m[k] = normalizeNumbers(v)
	}
	return m, nil
}

func normalizeNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x
	case map[string]any:
		for k, e := range x {
			x[k] = normalizeNumbers(e)
		}
		return x
	case []any:
		for i, e := range x {
			x[i] = normalizeNumbers(e)
		}
		return x
	}
	return v
}

// ═══════════════════════════ 落库 ═══════════════════════════

// Flush 把折叠后的变更集写入数据库。
//
// 顺序:实例行最先写(版本冲突时尽早失败,不浪费后面的写入);
// token 先于 task(task 引用 token);history、outbox 是追加型,最后写。
// 每一类语句是一个 pgx Batch,一次网络往返发完这一类的所有行。
func (t *pgTx) Flush(ctx context.Context, cs flowx.ChangeSet) error {
	if err := t.flushInstance(ctx, cs); err != nil {
		return err
	}
	if err := t.flushTokens(ctx, cs); err != nil {
		return err
	}
	if err := t.flushTasks(ctx, cs); err != nil {
		return err
	}
	if err := t.flushHistory(ctx, cs); err != nil {
		return err
	}
	return t.flushOutbox(ctx, cs)
}

func (t *pgTx) flushInstance(ctx context.Context, cs flowx.ChangeSet) error {
	in := cs.Instance
	vars, err := json.Marshal(in.Vars)
	if err != nil {
		return err
	}

	var finishedAt *time.Time
	if in.Status != flowx.StatusRunning {
		finishedAt = &cs.Now
	}

	if in.New {
		// 新建即结束(比如 start → end 直通)时,finished_at 也要在 INSERT 时写入
		return t.q.InsertInstance(ctx, dbgen.InsertInstanceParams{
			ID: in.ID, DefKey: in.DefKey, DefVersion: in.DefVersion, Starter: in.Starter,
			BizKey: in.BizKey,
			Status: string(in.Status), Vars: vars, Now: cs.Now, FinishedAt: finishedAt,
		})
	}

	var varsArg []byte // nil 编码为 SQL NULL,由 COALESCE 保留原值
	if in.VarsDirty {
		varsArg = vars
	}
	n, err := t.q.UpdateInstance(ctx, dbgen.UpdateInstanceParams{
		Status: string(in.Status), Now: cs.Now, FinishedAt: finishedAt, Vars: varsArg,
		ID: in.ID, ExpectVersion: in.ExpectVersion,
	})
	if err != nil {
		return err
	}
	if n != 1 {
		return flowx.ErrConflict // 版本号对不上:别的事务已经改过这个实例
	}
	return nil
}

func (t *pgTx) flushTokens(ctx context.Context, cs flowx.ChangeSet) error {
	var ins []dbgen.InsertTokenParams
	var upd []dbgen.UpdateTokenParams
	for _, c := range cs.Tokens {
		tk := c.Token
		if c.New {
			ins = append(ins, dbgen.InsertTokenParams{
				ID: tk.ID, InstanceID: tk.InstanceID, NodeID: tk.NodeID,
				Status: string(tk.Status), Scope: tk.Scope, Now: cs.Now,
			})
		} else {
			upd = append(upd, dbgen.UpdateTokenParams{
				ID: tk.ID, NodeID: tk.NodeID, Status: string(tk.Status), Scope: tk.Scope, Now: cs.Now,
			})
		}
	}

	if len(ins) > 0 {
		var ec errCollector
		br := t.q.InsertToken(ctx, ins)
		br.Exec(func(_ int, err error) { ec.set(err) })
		ec.set(br.Close())
		if ec.err != nil {
			return fmt.Errorf("insert tokens: %w", ec.err)
		}
	}
	if len(upd) > 0 {
		var ec errCollector
		br := t.q.UpdateToken(ctx, upd)
		br.QueryRow(func(i int, _ string, err error) {
			ec.set(noRowsAsInvariant(err, "token", upd[i].ID))
		})
		ec.set(br.Close())
		if ec.err != nil {
			return fmt.Errorf("update tokens: %w", ec.err)
		}
	}
	return nil
}

func (t *pgTx) flushTasks(ctx context.Context, cs flowx.ChangeSet) error {
	var ins []dbgen.InsertTaskParams
	var upd []dbgen.UpdateTaskParams
	for _, c := range cs.Tasks {
		tk := c.Task
		if c.New {
			ins = append(ins, dbgen.InsertTaskParams{
				ID: tk.ID, InstanceID: tk.InstanceID, TokenID: tk.TokenID, NodeID: tk.NodeID,
				ParentTaskID: tk.ParentTaskID,
				Assignee:     tk.Assignee, Status: string(tk.Status), Action: string(tk.Action), Comment: tk.Comment,
				Now: cs.Now,
			})
		} else {
			upd = append(upd, dbgen.UpdateTaskParams{
				ID: tk.ID, Status: string(tk.Status), Action: string(tk.Action), Comment: tk.Comment,
				Assignee: tk.Assignee, Now: cs.Now,
			})
		}
	}

	if len(ins) > 0 {
		var ec errCollector
		br := t.q.InsertTask(ctx, ins)
		br.Exec(func(_ int, err error) { ec.set(err) })
		ec.set(br.Close())
		if ec.err != nil {
			return fmt.Errorf("insert tasks: %w", ec.err)
		}
	}
	if len(upd) > 0 {
		var ec errCollector
		br := t.q.UpdateTask(ctx, upd)
		br.QueryRow(func(i int, _ string, err error) {
			ec.set(noRowsAsInvariant(err, "task", upd[i].ID))
		})
		ec.set(br.Close())
		if ec.err != nil {
			return fmt.Errorf("update tasks: %w", ec.err)
		}
	}
	return nil
}

func (t *pgTx) flushHistory(ctx context.Context, cs flowx.ChangeSet) error {
	if len(cs.History) == 0 {
		return nil
	}
	rows := make([]dbgen.InsertHistoryParams, 0, len(cs.History))
	for _, h := range cs.History {
		rows = append(rows, dbgen.InsertHistoryParams{
			InstanceID: cs.Instance.ID, TokenID: h.TokenID, NodeID: h.NodeID,
			Event: h.Event, Operator: h.Operator, Comment: h.Comment, Now: cs.Now,
		})
	}
	var ec errCollector
	br := t.q.InsertHistory(ctx, rows) // 按顺序入队,seq 自增保证落库顺序
	br.Exec(func(_ int, err error) { ec.set(err) })
	ec.set(br.Close())
	if ec.err != nil {
		return fmt.Errorf("insert history: %w", ec.err)
	}
	return nil
}

func (t *pgTx) flushOutbox(ctx context.Context, cs flowx.ChangeSet) error {
	if len(cs.Outbox) == 0 {
		return nil
	}
	rows := make([]dbgen.InsertOutboxParams, 0, len(cs.Outbox))
	for _, o := range cs.Outbox {
		payload, err := json.Marshal(o.Payload)
		if err != nil {
			return fmt.Errorf("marshal outbox %s: %w", o.ID, err)
		}
		rows = append(rows, dbgen.InsertOutboxParams{
			ID: o.ID, InstanceID: cs.Instance.ID, Topic: o.Topic, Payload: payload, Now: cs.Now,
		})
	}
	var ec errCollector
	br := t.q.InsertOutbox(ctx, rows)
	br.Exec(func(_ int, err error) { ec.set(err) })
	ec.set(br.Close())
	if ec.err != nil {
		return fmt.Errorf("insert outbox: %w", ec.err)
	}
	return nil
}

// errCollector 记录批量结果里的第一个错误。
// 批量语句一旦出错,同一事务里后面的语句也会跟着报错,只有第一个才是根因。
type errCollector struct{ err error }

func (c *errCollector) set(err error) {
	if err != nil && c.err == nil {
		c.err = err
	}
}

// 已持久化的行必须恰好更新 1 行,否则说明快照与库不一致(引擎 bug)。
func noRowsAsInvariant(err error, kind, id string) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s %s not found for update", flowx.ErrInvariant, kind, id)
	}
	return err
}
