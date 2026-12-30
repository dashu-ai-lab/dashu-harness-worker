package worker

// 本文件用表驱动 t.Run 核对候选台账的默认关闭行为。
// 覆盖主路径、显式启用请求与未知标识三类边界，并断言无候选入口注册。
// 断言只证明代码侧登记一致，不代表门禁已解除或已联签。

import (
	"strings"
	"testing"
)

// TestCandidateRegistryDefaultClosed 核对台账与代码清单一致且候选默认关闭。
func TestCandidateRegistryDefaultClosed(t *testing.T) {
	// 登记表为空属于配置缺陷，先阻断后续逐项断言。
	registered := Candidates()
	if len(registered) == 0 {
		t.Fatal("候选登记不得为空")
	}
	// 表驱动核对每个候选的状态与默认关闭行为。
	// 逐项子测试给出可定位的候选标识，失败时不需要排查整个登记表。
	for _, c := range registered {
		t.Run(string(c.ID), func(t *testing.T) {
			// 状态被提级即视为越权，不以测试结论替代责任域签认。
			if c.Status != GatePendingStatus {
				t.Fatalf("候选 %s 状态被提级为 %s", c.ID, c.Status)
			}
			// 登记表不允许出现默认启用的条目。
			if c.Enabled {
				t.Fatalf("候选 %s 默认不得启用", c.ID)
			}
			// 显式启用请求与实际关闭状态都必须返回 false。
			if CandidateEnabled(c.ID, false) || CandidateEnabled(c.ID, true) {
				t.Fatalf("候选 %s 显式启用请求不得改变默认关闭", c.ID)
			}
		})
	}
}

// TestCandidateRoutesEmpty 核对无候选路由注册，且未知标识不会放通。
func TestCandidateRoutesEmpty(t *testing.T) {
	// 路由为空与未知标识失败关闭共同构成候选默认阻断。
	// 候选默认关闭时不应产生任何可注册入口。
	if routes := CandidateRoutes(); len(routes) != 0 {
		t.Fatalf("候选默认关闭时不应注册入口：%s", strings.Join(routes, ","))
	}
	// 未登记标识即使携带显式启用请求也必须失败关闭。
	if CandidateEnabled("UNREGISTERED_CANDIDATE", true) {
		t.Fatal("未登记候选不得被显式启用请求放通")
	}
	// 副本修改不得影响登记表，防止调用方绕过默认关闭。
	copyOfRegistry := Candidates()
	copyOfRegistry[0].Enabled = true
	// 用首项标识复核登记表本身未被副本写穿。
	if CandidateEnabled(registeredFirstID(), true) {
		t.Fatal("登记表返回副本被修改后不应影响默认关闭状态")
	}
}

// 副本隔离断言确保登记表不被测试自身写穿。
// registeredFirstID 返回登记表首项标识，用于副本隔离断言。
func registeredFirstID() CandidateID {
	return Candidates()[0].ID
}
