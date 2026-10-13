// Package cel 用 CEL(Common Expression Language)实现 flowx 的条件表达式。
//
// CEL 是为"嵌入式求值"设计的:无副作用、无循环、求值必然终止。
// 用户写的条件要跑在引擎事务里,这些性质比表达能力重要。
//
// 两个入口对应 flowx 的两个接口:
//   - [Evaluator.Bool]  运行时求值,供条件节点选择出边,对应 flowx.Evaluator;
//   - [Evaluator.Check] 发布时校验,对应 flowx.ExprChecker,提前发现语法错误、
//     引用未声明变量、以及类型对不上的表达式。
//
// CEL 的编译(解析 + 类型检查)是这里最大的开销,所以编译结果按表达式缓存;
// 缓存用 sync.Map,实例可以被多个 Run 并发共用。
//
// 缓存没有容量上限:key 是"表达式 + 它引用的变量名集合",而流程变量的集合
// 由流程定义决定,条目数约等于(模板数 × 版本数 × 条件边数),是有界的。
// 如果将来允许运行时凭空造出新的变量名,这里要换成 LRU。
package cel

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	celgo "cel.dev/cel-go/cel"

	"github.com/plsenp/flowx"
)

var (
	_ flowx.Evaluator   = (*Evaluator)(nil)
	_ flowx.ExprChecker = (*Evaluator)(nil)
)

var (
	// ErrBadExpression:表达式本身有问题——语法错、引用了没声明的变量、类型不匹配。
	ErrBadExpression = errors.New("cel: bad expression")
	// ErrNotBool:表达式算不出布尔值。条件节点只能按布尔选分支,
	// 返回别的类型就是流程定义写错了。
	ErrNotBool = errors.New("cel: expression does not return a bool")
)

// Evaluator 用 CEL 求条件表达式。用 New 构造,零值可用但 New 能表达意图。
type Evaluator struct {
	// progs 缓存运行时求值的程序。变量按 dyn 声明(运行时才知道实际类型),
	// key = 表达式 + 变量名集合。
	progs sync.Map
	// checks 缓存发布校验已通过的表达式。变量按流程声明的类型,检查更严。
	// 只缓存通过的,失败的每次重新编译,这样错误信息始终一致。
	checks sync.Map
}

func New() *Evaluator { return &Evaluator{} }

// Bool implements [flowx.Evaluator].
func (e *Evaluator) Bool(expr string, vars map[string]any) (bool, error) {
	prg, err := e.program(expr, vars)
	if err != nil {
		return false, err
	}
	out, _, err := prg.Eval(normalizeVars(vars))
	if err != nil {
		return false, fmt.Errorf("eval %q: %w", expr, err)
	}
	b, ok := out.Value().(bool)
	if !ok {
		// dyn 环境下编译期放行了一些表达式(比如直接引用一个 dyn 变量),
		// 到这里才看得出它到底是不是布尔。
		return false, fmt.Errorf("%w: %q returned %T", ErrNotBool, expr, out.Value())
	}
	return b, nil
}

// program 编译(或复用)一个表达式的求值程序。
// 并发下同一个表达式可能被编译多次,结果一致,后写的覆盖先写的,没有正确性问题。
func (e *Evaluator) program(expr string, vars map[string]any) (celgo.Program, error) {
	names := sortedKeys(vars)
	key := expr + "\x00" + strings.Join(names, "\x00")
	if p, ok := e.progs.Load(key); ok {
		return p.(celgo.Program), nil
	}
	opts := make([]celgo.EnvOption, 0, len(names)+1)
	for _, n := range names {
		// dyn:变量的实际类型由 CEL 在求值时检查。流程变量的类型来自表单输入,
		// 编译期只能看到"这个值现在是什么",交给运行时判断更准。
		opts = append(opts, celgo.Variable(n, celgo.DynType))
	}
	env, err := newEnv(opts)
	if err != nil {
		return nil, err
	}
	prg, err := compile(env, expr)
	if err != nil {
		return nil, err
	}
	e.progs.Store(key, prg)
	return prg, nil
}

// Check implements [flowx.ExprChecker]:按变量声明做严格的类型检查。
func (e *Evaluator) Check(expr string, vars map[string]flowx.VarType) error {
	names := make([]string, 0, len(vars))
	for n := range vars {
		names = append(names, n)
	}
	sort.Strings(names)

	var b strings.Builder
	b.WriteString(expr)
	for _, n := range names {
		b.WriteString("\x00")
		b.WriteString(n)
		b.WriteString(":")
		b.WriteString(string(vars[n]))
	}
	key := b.String()
	if _, ok := e.checks.Load(key); ok {
		return nil
	}

	opts := make([]celgo.EnvOption, 0, len(names))
	for _, n := range names {
		t, err := celTypeOf(vars[n])
		if err != nil {
			return err
		}
		opts = append(opts, celgo.Variable(n, t))
	}
	env, err := newEnv(opts)
	if err != nil {
		return err
	}
	if _, err := compile(env, expr); err != nil {
		return err
	}
	e.checks.Store(key, struct{}{})
	return nil
}

// newEnv 构造 CEL 环境。
//
// CrossTypeNumericComparisons 是必须的:流程变量的类型只有 number,
// 不区分整数和小数。不打开它,`amount > 100` 这种最常见的写法会在发布校验时
// 因为 amount 是 double 而 100 是 int 被判为类型不匹配。
func newEnv(opts []celgo.EnvOption) (*celgo.Env, error) {
	opts = append(opts, celgo.CrossTypeNumericComparisons(true))
	env, err := celgo.NewEnv(opts...)
	if err != nil {
		return nil, fmt.Errorf("cel: build env: %w", err)
	}
	return env, nil
}

// compile 编译并要求表达式能得出布尔值。
func compile(env *celgo.Env, expr string) (celgo.Program, error) {
	ast, iss := env.Compile(expr)
	if iss.Err() != nil {
		return nil, fmt.Errorf("%w: %q: %w", ErrBadExpression, expr, iss.Err())
	}
	// 明确返回非布尔的(比如 amount + 1、name)在编译期就拒掉;
	// dyn 留到运行时判断,因为此刻还不知道它的实际类型。
	out := ast.OutputType()
	if !out.IsExactType(celgo.BoolType) && !out.IsExactType(celgo.DynType) {
		return nil, fmt.Errorf("%w: %q returns %s, want bool",
			ErrNotBool, expr, celgo.FormatCELType(out))
	}
	prg, err := env.Program(ast)
	if err != nil {
		return nil, fmt.Errorf("cel: build program %q: %w", expr, err)
	}
	return prg, nil
}

func celTypeOf(t flowx.VarType) (*celgo.Type, error) {
	switch t {
	case flowx.VarString:
		return celgo.StringType, nil
	case flowx.VarNumber:
		// number 不区分整数和小数,统一按 double。
		// 配合 CrossTypeNumericComparisons,和整数字面量比较不会报错。
		return celgo.DoubleType, nil
	case flowx.VarBool:
		return celgo.BoolType, nil
	}
	return nil, fmt.Errorf("%w: variable has unknown type %q", ErrBadExpression, t)
}

// ───────── 变量规范化 ─────────

// normalizeVars 把流程变量转成 CEL 认得的 Go 类型。
// 主要是 json.Number:CEL 不认它,得先落到 int64 或 float64
// (和 store.decodeVars 的规范化口径一致)。
func normalizeVars(vars map[string]any) map[string]any {
	out := make(map[string]any, len(vars))
	for k, v := range vars {
		out[k] = normalizeValue(v)
	}
	return out
}

func normalizeValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = normalizeValue(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = normalizeValue(e)
		}
		return out
	}
	return v
}

func sortedKeys(m map[string]any) []string {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
