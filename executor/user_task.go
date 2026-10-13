package executor

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/plsenp/flowx"
)

var (
	_ flowx.NodeHandler       = (*userTask)(nil)
	_ flowx.Resumable         = (*userTask)(nil)
	_ flowx.ConfigValidator   = (*userTask)(nil)
	_ flowx.CountersignPolicy = (*userTask)(nil)
)

type userTask struct{}

type ApprovalMode string

const (
	ModeAll   ApprovalMode = "all"   // 会签:全部同意才通过,任一人拒绝即否决
	ModeAny   ApprovalMode = "any"   // 或签:任一人同意即通过,全部拒绝才否决
	ModeRatio ApprovalMode = "ratio" // 票签:同意数达标即通过,达标已不可能则否决
)

type UserTaskConfig struct {
	Mode ApprovalMode `json:"mode"`
	// 审批人规则,原样交给 Resolver 解析(指定人/角色/N 级上级/表单字段…)
	Assignee json.RawMessage `json:"assignee"`
	// 仅 ratio 模式:同意比例,1..100 的整数百分比。用整数避免浮点误差。
	RatioPercent int `json:"ratio_percent"`
	// 解析不出审批人时的兜底:"pass" 自动通过;其他值(含空)报错,事务回滚。
	OnEmpty string `json:"on_empty"`
}

func NewUserTaskNode() flowx.NodeHandler {
	return &userTask{}
}

func parseUserTaskConfig(raw json.RawMessage) (*UserTaskConfig, error) {
	var cfg UserTaskConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("user task config: %w", err)
	}
	if cfg.Mode == "" {
		cfg.Mode = ModeAll
	}
	return &cfg, nil
}

// Validate implements [flowx.ConfigValidator].
func (u *userTask) Validate(config json.RawMessage) error {
	cfg, err := parseUserTaskConfig(config)
	if err != nil {
		return err
	}
	switch cfg.Mode {
	case ModeAll, ModeAny:
	case ModeRatio:
		if cfg.RatioPercent < 1 || cfg.RatioPercent > 100 {
			return fmt.Errorf("ratio_percent must be in 1..100, got %d", cfg.RatioPercent)
		}
	default:
		return fmt.Errorf("unknown approval mode %q", cfg.Mode)
	}
	if len(cfg.Assignee) == 0 || string(cfg.Assignee) == "null" {
		return fmt.Errorf("assignee rule is required")
	}
	return nil
}

// Resume implements [flowx.Resumable].
func (u *userTask) Resume(ctx context.Context, ec *flowx.ExecContext, n *flowx.Node, ev flowx.Event) (flowx.Result, error) {
	cfg, err := parseUserTaskConfig(n.Config)
	if err != nil {
		return flowx.Result{}, err
	}
	switch decide(cfg, ec.View.TaskStats(ec.TokenID)) {
	case outPass:
		// 提前通过(或签、票签达标):取消本节点剩余待办,然后走出边
		return flowx.Result{Effects: []flowx.Effect{flowx.CancelTasks{}}}, nil
	case outReject:
		// terminate 会取消所有 pending 任务,不需要再发 CancelTasks
		return flowx.Result{Flow: flowx.Finish{Status: flowx.StatusRejected}}, nil
	}
	return flowx.Result{Flow: flowx.Wait{}}, nil
}

// Enter implements [flowx.NodeHandler].
func (u *userTask) Enter(ctx context.Context, ec *flowx.ExecContext, n *flowx.Node) (flowx.Result, error) {
	cfg, err := parseUserTaskConfig(n.Config)
	if err != nil {
		return flowx.Result{}, err
	}
	assignees, err := ec.Resolver.Resolve(ctx, cfg.Assignee, ec.View)
	if err != nil {
		return flowx.Result{}, fmt.Errorf("resolve approvers of %s: %w", n.ID, err)
	}
	assignees = dedupe(assignees)
	if len(assignees) == 0 {
		if cfg.OnEmpty == "pass" {
			return flowx.Result{}, nil
		}
		return flowx.Result{}, fmt.Errorf("approval node %s: no approver resolved", n.ID)
	}
	effs := make([]flowx.Effect, 0, len(assignees)+1)
	for _, user := range assignees {
		// InstanceID/TokenID/NodeID/Status 由引擎填
		effs = append(effs, flowx.CreateTask{Task: flowx.Task{ID: ec.NewID(), Assignee: user}})
	}
	effs = append(effs, flowx.Emit{
		Topic:   "task.created",
		Payload: map[string]any{"node_id": n.ID, "assignees": assignees},
	})
	return flowx.Result{Flow: flowx.Wait{}, Effects: effs}, nil
}

// Type implements [flowx.NodeHandler].
func (u *userTask) Type() flowx.NodeType {
	return NodeApproval
}

// AllowCountersign implements [flowx.CountersignPolicy].
//
// 会签只是审批节点的一种 mode 策略,不是另一个节点。只有 all 模式允许加签:
// 加签人必须参与"全员同意",与 all 语义一致;或签/票签下"加签后必须签"的口径
// 与节点的统计方式冲突,直接拒绝。
func (u *userTask) AllowCountersign(n *flowx.Node) bool {
	cfg, err := parseUserTaskConfig(n.Config)
	return err == nil && cfg.Mode == ModeAll
}

type outcome int

const (
	outWait outcome = iota
	outPass
	outReject
)

func dedupe(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	res := make([]string, 0, len(in))
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		res = append(res, s)
	}
	return res
}

// decide 是纯函数,是三种审批方式的全部规则。
// 统计口径见 InstanceView.TaskStats:只统计当前 token 的任务,cancelled 不计入。
func decide(cfg *UserTaskConfig, s flowx.TaskStat) outcome {
	switch cfg.Mode {
	case ModeAny:
		if s.Approved > 0 {
			return outPass
		}
		if s.Pending == 0 { // 没人同意且没人可投了,说明全部拒绝
			return outReject
		}
	case ModeRatio:
		need := (cfg.RatioPercent*s.Total + 99) / 100 // 向上取整所需同意数
		if s.Approved >= need {
			return outPass
		}
		if s.Approved+s.Pending < need { // 剩下的人全投同意也凑不够
			return outReject
		}
	default: // ModeAll
		if s.Rejected > 0 {
			return outReject
		}
		if s.Pending == 0 {
			return outPass
		}
	}
	return outWait
}
