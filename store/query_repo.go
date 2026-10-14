package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/plsenp/flowx"
	"github.com/plsenp/flowx/store/internal/dbgen"
)

var _ flowx.Query = (*QueryRepo)(nil)

// QueryRepo 实现 [flowx.Query]:事务外的只读查询,给业务方做列表与详情页。
//
// 与 Store 分开是有意的:
//   - Store 是引擎的 Storage,只在持有实例行锁的事务内被调用,写多读少、延迟敏感;
//   - QueryRepo 是展示型读取,联表、分页、不限事务。两者混在一起会让
//     "引擎能干什么"变得看不出来。
//
// SQL 同样来自 query.sql,由 sqlc 生成到 internal/dbgen。
// 它自身无状态,可被多个 goroutine 共用。
type QueryRepo struct {
	q *dbgen.Queries
}

// NewQueryRepo 构造只读查询仓库。
func NewQueryRepo(pool *pgxpool.Pool) *QueryRepo {
	return &QueryRepo{q: dbgen.New(pool)}
}

// clampPage 把调用方传来的分页参数夹进安全区间。
// 分页大小是外部输入,不夹住等于把"一次拉全表"的口子交给调用方。
func clampPage(limit, offset int) (limitRows, offsetRows int32) {
	if limit <= 0 {
		limit = flowx.DefaultPageSize
	}
	if limit > flowx.MaxPageSize {
		limit = flowx.MaxPageSize
	}
	if offset < 0 {
		offset = 0
	}
	return int32(limit), int32(offset)
}

// PendingTasks 实现 [flowx.Query]。
func (r *QueryRepo) PendingTasks(ctx context.Context, f flowx.TaskFilter) (flowx.TaskPage, error) {
	limitRows, offsetRows := clampPage(f.Limit, f.Offset)
	rows, err := r.q.ListPendingTasks(ctx, dbgen.ListPendingTasksParams{
		Assignee:   f.Assignee,
		DefKey:     f.DefKey,
		LimitRows:  limitRows,
		OffsetRows: offsetRows,
	})
	if err != nil {
		return flowx.TaskPage{}, err
	}
	total, err := r.q.CountPendingTasks(ctx, dbgen.CountPendingTasksParams{
		Assignee: f.Assignee,
		DefKey:   f.DefKey,
	})
	if err != nil {
		return flowx.TaskPage{}, err
	}
	items := make([]flowx.TaskItem, 0, len(rows))
	for _, row := range rows {
		items = append(items, flowx.TaskItem{
			TaskID:         row.ID,
			InstanceID:     row.InstanceID,
			TokenID:        row.TokenID,
			NodeID:         row.NodeID,
			Status:         flowx.TaskStatus(row.Status),
			Action:         flowx.Action(row.Action),
			Comment:        row.Comment,
			ParentTaskID:   row.ParentTaskID,
			CreatedAt:      row.CreatedAt,
			UpdatedAt:      row.UpdatedAt,
			DefKey:         row.DefKey,
			DefVersion:     row.DefVersion,
			DefName:        row.DefName,
			BizKey:         row.BizKey,
			Starter:        row.Starter,
			InstanceStatus: flowx.InstanceStatus(row.InstanceStatus),
		})
	}
	return flowx.TaskPage{Items: items, Total: int(total)}, nil
}

// DoneTasks 实现 [flowx.Query]。
func (r *QueryRepo) DoneTasks(ctx context.Context, f flowx.TaskFilter) (flowx.TaskPage, error) {
	limitRows, offsetRows := clampPage(f.Limit, f.Offset)
	rows, err := r.q.ListDoneTasks(ctx, dbgen.ListDoneTasksParams{
		Assignee:   f.Assignee,
		DefKey:     f.DefKey,
		LimitRows:  limitRows,
		OffsetRows: offsetRows,
	})
	if err != nil {
		return flowx.TaskPage{}, err
	}
	total, err := r.q.CountDoneTasks(ctx, dbgen.CountDoneTasksParams{
		Assignee: f.Assignee,
		DefKey:   f.DefKey,
	})
	if err != nil {
		return flowx.TaskPage{}, err
	}
	items := make([]flowx.TaskItem, 0, len(rows))
	for _, row := range rows {
		items = append(items, flowx.TaskItem{
			TaskID:         row.ID,
			InstanceID:     row.InstanceID,
			TokenID:        row.TokenID,
			NodeID:         row.NodeID,
			Status:         flowx.TaskStatus(row.Status),
			Action:         flowx.Action(row.Action),
			Comment:        row.Comment,
			ParentTaskID:   row.ParentTaskID,
			CreatedAt:      row.CreatedAt,
			UpdatedAt:      row.UpdatedAt,
			DefKey:         row.DefKey,
			DefVersion:     row.DefVersion,
			DefName:        row.DefName,
			BizKey:         row.BizKey,
			Starter:        row.Starter,
			InstanceStatus: flowx.InstanceStatus(row.InstanceStatus),
		})
	}
	return flowx.TaskPage{Items: items, Total: int(total)}, nil
}

// Instances 实现 [flowx.Query]。
func (r *QueryRepo) Instances(ctx context.Context, f flowx.InstanceFilter) (flowx.InstancePage, error) {
	limitRows, offsetRows := clampPage(f.Limit, f.Offset)
	status := string(f.Status)
	rows, err := r.q.ListInstances(ctx, dbgen.ListInstancesParams{
		Starter:    f.Starter,
		BizKey:     f.BizKey,
		DefKey:     f.DefKey,
		Status:     status,
		LimitRows:  limitRows,
		OffsetRows: offsetRows,
	})
	if err != nil {
		return flowx.InstancePage{}, err
	}
	total, err := r.q.CountInstances(ctx, dbgen.CountInstancesParams{
		Starter: f.Starter,
		BizKey:  f.BizKey,
		DefKey:  f.DefKey,
		Status:  status,
	})
	if err != nil {
		return flowx.InstancePage{}, err
	}
	items := make([]flowx.InstanceBrief, 0, len(rows))
	for _, row := range rows {
		items = append(items, flowx.InstanceBrief{
			ID:         row.ID,
			DefKey:     row.DefKey,
			DefVersion: row.DefVersion,
			DefName:    row.DefName,
			BizKey:     row.BizKey,
			Starter:    row.Starter,
			Status:     flowx.InstanceStatus(row.Status),
			CreatedAt:  row.CreatedAt,
			UpdatedAt:  row.UpdatedAt,
			FinishedAt: row.FinishedAt,
		})
	}
	return flowx.InstancePage{Items: items, Total: int(total)}, nil
}

// Instance 实现 [flowx.Query]。
func (r *QueryRepo) Instance(ctx context.Context, id string) (*flowx.InstanceDetail, error) {
	row, err := r.q.GetInstance(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, flowx.ErrInstanceNotFound
	}
	if err != nil {
		return nil, err
	}
	// 与 Store 共用同一套解码口径:数字规范化为 int64 / float64,
	// 两边读出来的 vars 必须是同一种形状。
	vars, err := decodeVars(row.Vars)
	if err != nil {
		return nil, fmt.Errorf("decode vars of %s: %w", id, err)
	}

	taskRows, err := r.q.ListInstanceTasks(ctx, id)
	if err != nil {
		return nil, err
	}
	tokenRows, err := r.q.ListAliveTokens(ctx, id)
	if err != nil {
		return nil, err
	}
	histRows, err := r.q.ListInstanceHistory(ctx, id)
	if err != nil {
		return nil, err
	}

	d := &flowx.InstanceDetail{
		InstanceBrief: flowx.InstanceBrief{
			ID:         row.ID,
			DefKey:     row.DefKey,
			DefVersion: row.DefVersion,
			DefName:    row.DefName,
			BizKey:     row.BizKey,
			Starter:    row.Starter,
			Status:     flowx.InstanceStatus(row.Status),
			CreatedAt:  row.CreatedAt,
			UpdatedAt:  row.UpdatedAt,
			FinishedAt: row.FinishedAt,
		},
		Vars:    vars,
		Tasks:   make([]flowx.InstanceTask, 0, len(taskRows)),
		Tokens:  make([]flowx.InstanceToken, 0, len(tokenRows)),
		History: make([]flowx.HistoryEntry, 0, len(histRows)),
	}
	for _, t := range taskRows {
		d.Tasks = append(d.Tasks, flowx.InstanceTask{
			TaskID:       t.ID,
			TokenID:      t.TokenID,
			NodeID:       t.NodeID,
			Assignee:     t.Assignee,
			Status:       flowx.TaskStatus(t.Status),
			Action:       flowx.Action(t.Action),
			Comment:      t.Comment,
			ParentTaskID: t.ParentTaskID,
			CreatedAt:    t.CreatedAt,
			UpdatedAt:    t.UpdatedAt,
		})
	}
	for _, t := range tokenRows {
		d.Tokens = append(d.Tokens, flowx.InstanceToken{
			TokenID:   t.ID,
			NodeID:    t.NodeID,
			Status:    flowx.TokenStatus(t.Status),
			Scope:     t.Scope,
			CreatedAt: t.CreatedAt,
			UpdatedAt: t.UpdatedAt,
		})
	}
	for _, h := range histRows {
		d.History = append(d.History, flowx.HistoryEntry{
			Seq:       h.Seq,
			TokenID:   h.TokenID,
			NodeID:    h.NodeID,
			Event:     h.Event,
			Operator:  h.Operator,
			Comment:   h.Comment,
			CreatedAt: h.CreatedAt,
		})
	}
	return d, nil
}
