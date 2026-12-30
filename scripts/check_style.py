#!/usr/bin/env python3
"""按 04 §5 检查新增/修改的手写 Go 代码，只作开发线静态门禁。"""

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MAX_COLUMNS = 120
MAX_FUNCTION_LINES = 80
MIN_COMMENT_RATIO = 0.30
CJK = re.compile(r"[\u4e00-\u9fff]")
# 只匹配真实打桩依赖的导入路径，避免把红线断言中的禁用词表误判为违规。
BANNED = re.compile(r"github\.com/agiledragon/gomonkey|gomonkey/v\d")


def changed_go_files():
    """从 git 状态收集本变更新增/修改的 Go 文件，排除基线存量清单。"""
    # 基线清单记录本变更开工前已存在的手写 Go 文件；按 04 §5 不一次性改写存量。
    baseline_file = ROOT / "docs" / "style-baseline.txt"
    baseline = set()
    if baseline_file.is_file():
        baseline = {
            line.strip() for line in baseline_file.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.startswith("#")
        }
    out = subprocess.run(
        ["git", "status", "--porcelain"], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout
    files = []
    for line in out.splitlines():
        name = line[3:].strip().strip('"')
        # 目录状态展开为其中新增的 Go 文件，避免漏检 docs/ 之外的目录项。
        target = ROOT / name
        if target.is_dir():
            candidates = [p for p in target.rglob("*.go")]
        else:
            candidates = [target]
        for path in candidates:
            if path.suffix == ".go" and path.is_file():
                relative = str(path.relative_to(ROOT))
                if relative not in baseline:
                    files.append(path)
    return sorted(set(files))


def physical_columns(line):
    """Tab 按 8 列折算，中文按一个字符计列，与 04 §5 口径一致。"""
    columns = 0
    for char in line.rstrip("\n"):
        columns += 8 if char == "\t" else 1
    return columns


def function_lengths(lines):
    """按大括号配平统计函数/方法物理行数，含空行与注释。"""
    lengths = []
    start = None
    depth = 0
    for index, line in enumerate(lines, 1):
        if start is None and re.match(r"^\s*func\s", line):
            start = index
            depth = 0
        if start is not None:
            depth += line.count("{") - line.count("}")
            if depth <= 0 and "{" in "".join(lines[start - 1:index]):
                lengths.append((start, index - start + 1))
                start = None
    return lengths


def display(path):
    """仓内文件用相对路径，仓外反例用绝对路径，保证报告可读。"""
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def check(path):
    """收集单个文件的全部违规项。"""
    problems = []
    name = display(path)
    lines = path.read_text(encoding="utf-8").splitlines()
    for number, line in enumerate(lines, 1):
        if physical_columns(line) > MAX_COLUMNS:
            problems.append(f"{name}:{number} 行宽超过 {MAX_COLUMNS} 列")
        if BANNED.search(line):
            problems.append(f"{name}:{number} 禁用运行时打桩依赖")
    for number, length in function_lengths(lines):
        if length > MAX_FUNCTION_LINES:
            problems.append(f"{name}:{number} 函数 {length} 行超过 {MAX_FUNCTION_LINES} 行")
    return problems


def comment_ratio(files):
    """按模块（目录）汇总手写生产 Go 代码的简体中文有效注释比例。"""
    # 04 §5 的口径是「手写生产 Go 代码按模块评审」，测试与日志不计入。
    modules = {}
    for path in files:
        if path.name.endswith("_test.go"):
            continue
        lines = path.read_text(encoding="utf-8").splitlines()
        nonempty = [line for line in lines if line.strip()]
        comments = [
            line for line in nonempty
            if line.strip().startswith("//") and CJK.search(line) and not line.strip().startswith("//go:")
        ]
        total, chinese = modules.get(path.parent, (0, 0))
        modules[path.parent] = (total + len(nonempty), chinese + len(comments))
    problems = []
    for directory, (total, chinese) in sorted(modules.items()):
        if not total:
            continue
        ratio = chinese / total
        if ratio < MIN_COMMENT_RATIO:
            label = display(directory)
            problems.append(
                f"{label} 模块简体中文有效注释 {ratio:.1%} 低于 {MIN_COMMENT_RATIO:.0%}"
            )
    return problems


def main():
    """执行 gofmt 与逐文件检查，存在违规即以非零码退出。"""
    parser = argparse.ArgumentParser(description="检查新增/修改的手写 Go 代码")
    parser.add_argument("--files", nargs="*", help="显式指定待检查的 Go 文件")
    args = parser.parse_args()
    files = [Path(f).resolve() for f in args.files] if args.files is not None else changed_go_files()
    files = [f for f in files if f.suffix == ".go" and f.is_file()]
    problems = []
    if files:
        result = subprocess.run(
            ["gofmt", "-l", *[str(f) for f in files]], capture_output=True, text=True, check=False
        )
        # gofmt 非零退出说明文件不可解析，按违规记录而非抛出脚本异常。
        if result.returncode != 0:
            problems.append(f"gofmt 解析失败：{result.stderr.strip()}")
        elif result.stdout.strip():
            problems.append(f"gofmt 未格式化：{result.stdout.strip()}")
    for path in files:
        problems.extend(check(path))
    problems.extend(comment_ratio(files))
    if not files:
        print("无新增/修改的手写 Go 文件，静态门禁跳过")
    for problem in problems:
        print(problem, file=sys.stderr)
    print(f"检查 {len(files)} 个 Go 文件，违规 {len(problems)} 项")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
