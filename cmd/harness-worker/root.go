package main

// 本文件是 cmd/harness-worker 单一组合根：Load 读配置、Validate 校验、assemble 注入窄端口。
// 三段互不做对方的隐含工作，检查分面不打开 journal、不发起网络请求。
// 生产装配缺配置时拒绝启动，不回落演示模式，也不注入内存 fixture。
// 技术方案文档定目标行为，本文件只实现装配适配，不反推规范。

import (
	"context"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
	"github.com/dashu-ai-lab/dashu-harness-worker/internal/worker"
)

// rootConfig 是组合根加载后的配置快照，不含令牌明文与远端响应。
// 快照只读传递，避免装配阶段修改已校验的作用域与时间档。
type rootConfig struct {
	coordination coordinationConfig
	paths        assemblyPaths
}

// Load 读取协调配置与装配路径，不打开 journal、不发起网络请求。
func Load(env func(string) string) (rootConfig, error) {
	// 协调配置缺失（含 CA、证书、私钥、令牌与 journal 路径）先失败关闭。
	// 路径必须是绝对且规范化的，私钥权限与令牌可读性由协调加载一并核对。
	cfg, err := loadCoordination(env)
	if err != nil {
		return rootConfig{}, specconst.Wrap(specconst.CodeInternalError, err)
	}
	// 装配路径缺失同样归入配置错误，不延迟到运行时才暴露。
	// 加载会准备隔离工作区，但不启动子进程或建立远端连接。
	paths, err := loadAssemblyPaths(env)
	if err != nil {
		return rootConfig{}, specconst.Wrap(specconst.CodeInternalError, err)
	}
	return rootConfig{coordination: cfg, paths: paths}, nil
}

// Validate 在装配前逐项核对组合根完整性，缺项返回带错误码与描述的失败。
func (c rootConfig) Validate() error {
	// 每项给出可安全展示的独立描述，便于运维定位而不暴露凭据内容。
	// 时间档顺序与 runConfiguredWorker 的前置条件保持一致。
	checks := []struct {
		ok      bool
		message string
	}{
		{c.coordination.client != nil, "协调客户端未装配"},
		{c.coordination.scope.Valid(), "工作负载作用域无效"},
		{c.coordination.journal != "", "journal 路径未配置"},
		{c.paths.replay > 0, "重放窗口未配置"},
		{c.paths.margin > c.paths.renew, "安全边界窗口不合法"},
		{c.paths.replay > c.paths.margin, "重放窗口不合法"},
		// 部署时间档必须显式匹配冻结值；隔离测试的更小窗口不经由此处提级为契约口径。
		{c.paths.renew == worker.RenewInterval, "续租窗口与冻结时间档不一致"},
		{c.paths.replay <= worker.ClaimWindow, "重放窗口超出冻结领取窗口"},
		{c.paths.margin >= worker.ClockSkewBudget+worker.WindowTightening, "安全边界窗口未覆盖偏差预算"},
		{c.paths.poll > 0, "轮询间隔未配置"},
	}
	// 遇到首个缺项即返回，不累积多项错误导致描述含混。
	for _, check := range checks {
		if !check.ok {
			// 配置类明确内部异常固定使用已登记 500001，不临时编号。
			return specconst.Fail(specconst.CodeInternalError, check.message, worker.ErrInvalid)
		}
	}
	return nil
}

// assemble 注入仓内窄端口实现并创建运行时依赖，不启动领取循环。
func (c rootConfig) assemble(ctx context.Context, env func(string) string) (runtimeDependencies, error) {
	// 仓内实现只作受管适配；权威未接线时在执行期失败关闭而非装配期伪造成功。
	// 注入点固定为材料化端口与独立读凭据签发端口，二者不得复用协调令牌。
	deps, err := assembleWithPorts(ctx, c.coordination.scope, env,
		governedMaterializer{}, governedReadCredentialSource{})
	if err != nil {
		// 装配失败统一收敛为带错误码与描述的层间错误。
		return runtimeDependencies{}, specconst.Wrap(specconst.CodeInternalError, err)
	}
	return deps, nil
}

// checkAssembly 是装配校验分面：加载、校验、装配，不打开 journal 与网络。
func checkAssembly(ctx context.Context, env func(string) string) error {
	// 加载与校验分开执行，缺项能在装配前给出可定位的描述。
	cfg, err := Load(env)
	if err != nil {
		return err
	}
	// 校验通过才进入装配，避免无效配置触达窄端口实现。
	if err := cfg.Validate(); err != nil {
		return err
	}
	// 装配只验证可构造性，不代表契约冻结或生产放行。
	// 检查分面不写台账、不勾选 BG-S 判据、不提级 GATE_PENDING。
	// 输出只含错误码与可安全展示描述，不含路径、凭据或远端细节。
	_, err = cfg.assemble(ctx, env)
	return err
}
