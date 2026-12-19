package functions

import (
	"fmt"
	"math"
	"time"
)

// hysteresisState 施密特触发器/死区迟滞状态机。逐条 Apply，返回当前是否处于 on 区。
// enter≥exit：上越限（value≥enter 进 on，value≤exit 回 off）；
// enter<exit：下越限（value≤enter 进 on，value≥exit 回 off）。方向由两阈值大小自动判定。
// on/off 之间的迟滞区保持当前态，挡住边界抖动——这是 changed_col/lag 做不到的核心价值。
// 带 delaySec 时进入须持续满足：首次达到 enter 开始计时，期间任一行未达 enter（含迟滞区）
// 则清零重计，之后到达的满足行距起点满 delaySec 才进 on；退出不受延时影响。
// 行不带时间戳进状态机，只能按处理时刻计时：两行之间的间隔视为条件持续满足。
type hysteresisState struct {
	on      bool
	has     bool
	enterAt time.Time        // 进入条件首次满足的处理时刻；零值 = 未在计时
	now     func() time.Time // 时刻源，测试注入；nil = time.Now
}

func (s *hysteresisState) nowTime() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// parseHysteresisTail 解析第 4/5 参。已发布的 4 参签名里第 4 参是布尔 initial，为不破坏
// 兼容按类型分派：布尔（含 "true" 字符串）是 initial；数值是 delaySec（进入延时秒数，
// ≤0 不延时），此时第 5 参才是 initial。
func parseHysteresisTail(args []any) (delaySec float64, initial bool) {
	if len(args) < 4 {
		return 0, false
	}
	if b, ok := args[3].(bool); ok {
		return 0, b
	}
	d, ok := toFloat64Generic(args[3])
	if !ok {
		return 0, AnalyticToBool(args[3])
	}
	if len(args) >= 5 {
		initial = AnalyticToBool(args[4])
	}
	return d, initial
}

func (s *hysteresisState) Apply(args []any) any {
	if len(args) < 3 {
		return s.on
	}
	val, ok := toFloat64Generic(args[0])
	if !ok {
		return s.on // 非数值保持当前态
	}
	enter, ok1 := toFloat64Generic(args[1])
	exit, ok2 := toFloat64Generic(args[2])
	if !ok1 || !ok2 {
		return s.on // 阈值不可解析保持当前态（与 value 一致，避免静默退化成 0）
	}
	delaySec, initial := parseHysteresisTail(args)
	if !s.has {
		s.has = true
		s.on = initial // initial，缺省 off
	}
	if enter >= exit {
		// 上越限
		if s.on {
			if val <= exit {
				s.on = false
				s.enterAt = time.Time{}
			}
		} else if val >= enter {
			if s.enterSatisfied(delaySec) {
				s.on = true
			}
		} else {
			s.enterAt = time.Time{} // 跌破 enter（含迟滞区），重新计时
		}
	} else {
		// 下越限
		if s.on {
			if val >= exit {
				s.on = false
				s.enterAt = time.Time{}
			}
		} else if val <= enter {
			if s.enterSatisfied(delaySec) {
				s.on = true
			}
		} else {
			s.enterAt = time.Time{}
		}
	}
	return s.on
}

// enterSatisfied 进入条件是否已持续满 delaySec。≤0 立即满足；否则首个满足行只开始计时
// 并返回 false，之后到达的满足行距起点满 delaySec 才进 on。
func (s *hysteresisState) enterSatisfied(delaySec float64) bool {
	if delaySec <= 0 {
		return true
	}
	now := s.nowTime()
	if s.enterAt.IsZero() {
		s.enterAt = now
		return false
	}
	wait, ok := hysteresisDelay(delaySec)
	if !ok || now.Sub(s.enterAt) < wait {
		return false
	}
	s.enterAt = time.Time{}
	return true
}

// hysteresisDelay 延时秒数换算为时长。NaN 或超出 time.Duration 范围（约 292 年）返回 false：
// 强行换算会溢出成负值，时长比较恒真，相当于没有延时。
func hysteresisDelay(sec float64) (time.Duration, bool) {
	if math.IsNaN(sec) || sec >= math.MaxInt64/float64(time.Second) {
		return 0, false
	}
	return time.Duration(sec * float64(time.Second)), true
}

func (s *hysteresisState) Reset() {
	now := s.now
	*s = hysteresisState{now: now}
}

// HysteresisFunction hysteresis(value, enter, exit [, initial]) → bool，或
// hysteresis(value, enter, exit, delaySec [, initial]) → bool。initial 为初始态（缺省 off）；
// delaySec 为进入延时秒数，enter 条件持续满足满该时长才进 on，退出不受延时影响。
// 分析函数（TypeAnalytical）：跨行状态，只能作为字段或带 OVER 由状态机求值。
type HysteresisFunction struct {
	*BaseFunction
}

func NewHysteresisFunction() *HysteresisFunction {
	return &HysteresisFunction{
		BaseFunction: NewBaseFunction("hysteresis", TypeAnalytical, "分析函数", "施密特迟滞/死区（双阈值状态机，可选进入延时）", 3, 5),
	}
}

func (f *HysteresisFunction) Validate(args []any) error { return f.ValidateArgCount(args) }

// Execute 标量路径禁用：分析函数需跨行状态，只能作为独立字段/OVER 由状态机求值。
func (f *HysteresisFunction) Execute(ctx *FunctionContext, args []any) (any, error) {
	return nil, fmt.Errorf("analytic function %q must be used as a field or with OVER, not in a scalar expression", f.GetName())
}

func (f *HysteresisFunction) NewState() AnalyticState { return &hysteresisState{} }

// latchState SR/RS 布尔锁存状态机。set 置位、reset 复位；set 与 reset 同真时由
// setPriority 决定（默认 true=置位优先 SR，传 false=复位优先 RS）。两者皆假则保持。
type latchState struct {
	q bool
}

func (s *latchState) Apply(args []any) any {
	set := len(args) >= 1 && AnalyticToBool(args[0])
	reset := len(args) >= 2 && AnalyticToBool(args[1])
	setPriority := true
	if len(args) >= 3 {
		setPriority = AnalyticToBool(args[2])
	}
	switch {
	case set && reset:
		s.q = setPriority
	case set:
		s.q = true
	case reset:
		s.q = false
	}
	return s.q
}

func (s *latchState) Reset() { *s = latchState{} }

// LatchFunction latch(set, reset [, setPriority]) → bool。SR/RS 锁存。
type LatchFunction struct {
	*BaseFunction
}

func NewLatchFunction() *LatchFunction {
	return &LatchFunction{
		BaseFunction: NewBaseFunction("latch", TypeAnalytical, "分析函数", "SR/RS 布尔锁存", 2, 3),
	}
}

func (f *LatchFunction) Validate(args []any) error { return f.ValidateArgCount(args) }

func (f *LatchFunction) Execute(ctx *FunctionContext, args []any) (any, error) {
	return nil, fmt.Errorf("analytic function %q must be used as a field or with OVER, not in a scalar expression", f.GetName())
}

func (f *LatchFunction) NewState() AnalyticState { return &latchState{} }
