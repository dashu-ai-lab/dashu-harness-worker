//go:build unix

package worker

import (
	"os/exec"
	"syscall"
)

// 为桥接进程及未脱离的后代建立独立进程组，避免回收时影响 Worker。
func isolateBridgeProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// 可信运行时 Stop：对原实例进程组发停止信号，不向入口发取消 RPC。
func stopBridgeProcess(cmd *exec.Cmd) {
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
}

// 异常回收仅尽力终止进程组，不能作为 SDK 已确认停止的证据。
func terminateBridgeProcess(cmd *exec.Cmd) {
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	_ = cmd.Process.Kill()
}
