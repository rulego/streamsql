package functions

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// 上越限：enter=80 进 on，exit=78 才回 off；中间迟滞区保持——死区核心价值。
func TestHysteresisState_UpperLimit(t *testing.T) {
	s := &hysteresisState{}
	cases := []struct {
		val  any
		want bool
	}{
		{79, false}, // 未达上限
		{80, true},  // 达上限进 on
		{79, true},  // 迟滞区保持 on（无死区会在此刻误翻回 off）
		{78, false}, // 跌破恢复线才 off
		{77, false},
		{78, false}, // 回升未达上限，保持 off
		{80, true},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, s.Apply([]any{c.val, 80, 78}), "val=%v", c.val)
	}
}

// 下越限（低温告警）：enter<exit 自动判定方向，value≤enter 进 on，value≥exit 才 off。
func TestHysteresisState_LowerLimit(t *testing.T) {
	s := &hysteresisState{}
	cases := []struct {
		val  any
		want bool
	}{
		{12, false},
		{10, true},  // 跌入下限进 on
		{12, true},  // 迟滞区保持
		{15, false}, // 升破恢复线才 off
		{16, false},
		{14, false}, // 回落未达下限，保持 off
		{10, true},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, s.Apply([]any{c.val, 10, 15}), "val=%v", c.val)
	}
}

// initial 参数：首条即按初始态，缺省 off。
func TestHysteresisState_Initial(t *testing.T) {
	s := &hysteresisState{}
	assert.Equal(t, true, s.Apply([]any{79, 80, 78, true})) // initial=on，79 未跌破 78 保持 on
	assert.Equal(t, false, s.Apply([]any{70, 80, 78, true}))
}

// 非数值/nil 保持当前态。
func TestHysteresisState_NonNumericKeepsState(t *testing.T) {
	s := &hysteresisState{}
	assert.Equal(t, true, s.Apply([]any{80, 80, 78}))
	assert.Equal(t, true, s.Apply([]any{nil, 80, 78}))
	assert.Equal(t, true, s.Apply([]any{"x", 80, 78}))
}

// 非数值阈值保持态（与 value 非数值一致，不静默退化成 0）。
func TestHysteresisState_NonNumericThresholds(t *testing.T) {
	s := &hysteresisState{}
	assert.Equal(t, true, s.Apply([]any{80, 80, 78}))   // 进 on
	assert.Equal(t, true, s.Apply([]any{79, "x", nil})) // 阈值不可解析，保持 on
}

// initial 仅 seed 初始态，首值仍正常求值（initial=true + 首值已跌破 exit → 立即翻 false）。
func TestHysteresisState_InitialFlipsOnFirstValue(t *testing.T) {
	s := &hysteresisState{}
	assert.Equal(t, false, s.Apply([]any{70, 80, 78, true}))
}

func TestHysteresisState_Reset(t *testing.T) {
	s := &hysteresisState{}
	s.Apply([]any{80, 80, 78})
	s.Reset()
	assert.False(t, s.on)
	assert.False(t, s.has)
}

func TestHysteresisFunction_NewStateIsolation(t *testing.T) {
	f := NewHysteresisFunction()
	a, b := f.NewState(), f.NewState()
	a.Apply([]any{80, 80, 78})
	assert.Equal(t, false, b.Apply([]any{79, 80, 78}), "分区状态相互独立")
}

func TestHysteresisFunction_ScalarDisabled(t *testing.T) {
	f := NewHysteresisFunction()
	_, err := f.Execute(nil, []any{1, 80, 78})
	assert.Error(t, err)
}

// newTimedState 带可控时钟的状态，返回的函数把时钟拨快 sec 秒，免去真实 sleep。
func newTimedState() (*hysteresisState, func(sec float64)) {
	s := &hysteresisState{}
	cur := time.Unix(0, 0)
	s.now = func() time.Time { return cur }
	return s, func(sec float64) { cur = cur.Add(time.Duration(sec * float64(time.Second))) }
}

// 进入需持续满 delaySec：首条满足只开始计时，未满保持 off，满了才进 on。
func TestHysteresisState_DelayEnterHolds(t *testing.T) {
	s, adv := newTimedState()
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, 10}), "首条满足仅开始计时")
	adv(5)
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, 10}), "持续 5s 未满 10s")
	adv(5)
	assert.Equal(t, true, s.Apply([]any{82, 80, 78, 10}), "累计 10s 满，进 on")
}

// 中途跌破 enter 重新计时：跌破前的累计清零，重计满才进。
func TestHysteresisState_DelayResetOnDip(t *testing.T) {
	s, adv := newTimedState()
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, 10})) // 开始计时
	adv(6)
	assert.Equal(t, false, s.Apply([]any{76, 80, 78, 10}), "跌破 enter 不进") // 计时清零
	adv(9)
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, 10}), "重新开始计时，9s 前的累计已清零")
	adv(10)
	assert.Equal(t, true, s.Apply([]any{82, 80, 78, 10}), "重计满 10s 才进")
}

// 迟滞区（enter 与 exit 之间）也算未达 enter，同样重新计时。
func TestHysteresisState_DelayResetInDeadband(t *testing.T) {
	s, adv := newTimedState()
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, 10})) // 开始计时
	adv(8)
	assert.Equal(t, false, s.Apply([]any{79, 80, 78, 10}), "79 在迟滞区，未满不进且清零计时")
	adv(9)
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, 10}), "9s 前的累计不应计入")
	adv(1)
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, 10}), "仅 1s 未满")
	adv(9)
	assert.Equal(t, true, s.Apply([]any{82, 80, 78, 10}), "累计 10s 满")
}

// 退出路径不受延时影响：进 on 后跌破恢复线立即回 off。
func TestHysteresisState_DelayExitImmediate(t *testing.T) {
	s, adv := newTimedState()
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, 10}))
	adv(10)
	assert.Equal(t, true, s.Apply([]any{82, 80, 78, 10}))
	assert.Equal(t, false, s.Apply([]any{70, 80, 78, 10}), "跌破恢复线立即退出")
}

// 下越限镜像：≤enter 持续满才进 on，≥exit 立即退出。
func TestHysteresisState_DelayLowerLimit(t *testing.T) {
	s, adv := newTimedState()
	assert.Equal(t, false, s.Apply([]any{10, 10, 15, 10}), "跌入下限仅开始计时")
	adv(10)
	assert.Equal(t, true, s.Apply([]any{10, 10, 15, 10}), "持续满 10s 进 on")
	assert.Equal(t, false, s.Apply([]any{16, 10, 15, 10}), "升破恢复线立即退出")
}

// delaySec=0（含负数）等价原三参行为。
func TestHysteresisState_DelayZeroEquivalent(t *testing.T) {
	base := &hysteresisState{}
	zero := &hysteresisState{}
	neg := &hysteresisState{}
	cases := []any{79, 80, 79, 78, 77, 80, 70}
	for _, c := range cases {
		want := base.Apply([]any{c, 80, 78})
		assert.Equal(t, want, zero.Apply([]any{c, 80, 78, 0}), "delay=0 val=%v", c)
		assert.Equal(t, want, neg.Apply([]any{c, 80, 78, -3}), "delay<0 val=%v", c)
	}
}

// 小数秒延时按处理时刻差比较。
func TestHysteresisState_DelayFractional(t *testing.T) {
	s, adv := newTimedState()
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, 0.5}))
	adv(0.4)
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, 0.5}), "400ms 未满 500ms")
	adv(0.1)
	assert.Equal(t, true, s.Apply([]any{82, 80, 78, 0.5}), "500ms 满")
}

// 延时超出 time.Duration 范围（约 292 年）或为 NaN 时永不放行：直接换算会溢出成负值，
// 第二行就进 on。
func TestHysteresisState_DelayOutOfRange(t *testing.T) {
	for _, d := range []float64{1e11, math.Inf(1), math.NaN()} {
		s, adv := newTimedState()
		assert.Equal(t, false, s.Apply([]any{82, 80, 78, d}), "delay=%v 首行只开始计时", d)
		adv(3600 * 24 * 365)
		assert.Equal(t, false, s.Apply([]any{82, 80, 78, d}), "delay=%v 一年后仍不放行", d)
	}

	// 范围内的最大值照常计时
	s, adv := newTimedState()
	maxSec := float64(math.MaxInt64 / time.Second)
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, maxSec}))
	adv(3600 * 24 * 365)
	assert.Equal(t, false, s.Apply([]any{82, 80, 78, maxSec}))
}

// 第 4 参布尔仍是 initial；第 4 参为数值时第 5 参才是 initial。
func TestHysteresisState_DelayLegacyInitialBool(t *testing.T) {
	s := &hysteresisState{}
	assert.Equal(t, true, s.Apply([]any{79, 80, 78, true}), "第 4 参布尔 = initial")
	assert.Equal(t, false, s.Apply([]any{70, 80, 78, true}))
	s2 := &hysteresisState{}
	assert.Equal(t, true, s2.Apply([]any{79, 80, 78, 10, true}), "delay+initial=on，迟滞区保持")
}

// SR 锁存：默认 setPriority=true（置位优先）。
func TestLatchState_SR(t *testing.T) {
	s := &latchState{}
	assert.Equal(t, false, s.Apply([]any{false, false})) // 保持初始 off
	assert.Equal(t, true, s.Apply([]any{true, false}))   // set
	assert.Equal(t, true, s.Apply([]any{false, false}))  // 保持 on
	assert.Equal(t, false, s.Apply([]any{false, true}))  // reset
	assert.Equal(t, true, s.Apply([]any{true, true}))    // 冲突：SR 置位优先
}

// RS 锁存：setPriority=false（复位优先）。
func TestLatchState_RS(t *testing.T) {
	s := &latchState{}
	s.Apply([]any{true, false}) // on
	assert.Equal(t, false, s.Apply([]any{true, true, false}))
}

func TestLatchState_Reset(t *testing.T) {
	s := &latchState{}
	s.Apply([]any{true, false})
	s.Reset()
	assert.False(t, s.q)
}

func TestLatchFunction_NewStateIsolation(t *testing.T) {
	f := NewLatchFunction()
	a, b := f.NewState(), f.NewState()
	a.Apply([]any{true, false})
	assert.Equal(t, false, b.Apply([]any{false, false}))
}

func TestLatchFunction_ScalarDisabled(t *testing.T) {
	f := NewLatchFunction()
	_, err := f.Execute(nil, []any{true, false})
	assert.Error(t, err)
}
