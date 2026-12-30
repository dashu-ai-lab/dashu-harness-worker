//go:build !unix

package worker

import (
	"os"
	"os/exec"
)

func isolateBridgeProcess(*exec.Cmd) {}

// 非 Unix 平台只对入口进程发停止信号，不宣称其后代已经停止。
func stopBridgeProcess(cmd *exec.Cmd) {
	_ = cmd.Process.Signal(os.Interrupt)
}

// 非 Unix 平台仅回收桥接进程，不宣称其后代已经停止。
func terminateBridgeProcess(cmd *exec.Cmd) {
	_ = cmd.Process.Kill()
}
