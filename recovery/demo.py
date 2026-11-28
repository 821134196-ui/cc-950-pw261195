#!/usr/bin/env python3
"""demo.py — 端到端演示：删列再建同名列的日志重放。

演示内容：
  1. 从「切换前」备份 b1 重放全部日志 -> 得到正确的最终状态
  2. 从「切换后」备份 b2 重放剩余日志 -> 两个备份时点收敛到同一结果
  3. 对比：--unsafe-name-guessing 会把旧字段的写入误写进同名新列（本工具拒绝这么做）
  4. 缺少必要模式记录时明确拒绝（退出码 2），而不是按当前列名猜
  5. 重放中断后再次运行：从上次 LSN 续跑，结果与未中断一致；第三次运行为空转

用法：python3 demo.py
"""
from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RECOVER = HERE / "recover.py"
MAKE_FIXTURE = HERE / "make_fixture.py"
OUT = HERE / "out"
FIXTURE = OUT / "fixture"

EXIT_MISSING_SCHEMA = 2
EXIT_CRASH = 3

# 手工推导的正确最终状态（与重放器实现相互独立）：
#   u1/u2 的 email 随字段 5 被 DROP 而消失；tx2 对旧字段 5 的写入被丢弃（u3 不存在）；
#   u4 的 email 是字段 9，被 tx4 覆盖为 dave@newer.com；tx5 中止（u5 不存在）。
EXPECTED_ROWS = {"u1": {}, "u2": {}, "u4": {"9": "dave@newer.com"}}

FAILED = False


def check(cond: bool, msg: str) -> None:
    global FAILED
    if cond:
        print(f"  ✓ {msg}")
    else:
        print(f"  ✗ 检查失败：{msg}")
        FAILED = True


def run_tool(args, expect: int | None = None) -> subprocess.CompletedProcess:
    printable = " ".join(str(a) for a in args)
    print(f"\n$ python3 {RECOVER.name} {printable}")
    proc = subprocess.run([sys.executable, str(RECOVER), *[str(a) for a in args]],
                          capture_output=True, text=True)
    if proc.stdout:
        print(proc.stdout, end="")
    if proc.stderr:
        # 工具的报错走 stderr；演示里统一转到 stdout 打印，保持叙事顺序
        print(proc.stderr, end="")
    if expect is not None:
        check(proc.returncode == expect,
              f"退出码应为 {expect}（实际 {proc.returncode}）")
    return proc


def rows_of(db: Path) -> dict:
    return json.loads((db / "data.json").read_text(encoding="utf-8"))["tables"]["users"]["rows"]


def section(title: str) -> None:
    print("\n" + "=" * 72)
    print(title)
    print("=" * 72)


def main() -> int:
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)

    section("0. 生成夹具：一段删列再建同名列的历史 + 两个备份时点")
    proc = subprocess.run([sys.executable, str(MAKE_FIXTURE), str(FIXTURE)],
                          capture_output=True, text=True)
    print(proc.stdout, end="")
    check(proc.returncode == 0, "夹具生成成功")
    wal = FIXTURE / "wal.jsonl"
    b1, b2 = FIXTURE / "backups" / "b1", FIXTURE / "backups" / "b2"

    section("1. 从备份 b1（列切换之前，LSN 5）重放全部日志")
    db1 = OUT / "db-from-b1"
    run_tool(["replay", "--backup", b1, "--wal", wal, "--db", db1], expect=0)
    run_tool(["inspect", "--db", db1], expect=0)
    check(rows_of(db1) == EXPECTED_ROWS,
          "最终数据与手工推导一致（u3 未出现：旧字段的写入没有误写进同名新列）")

    section("2. 从备份 b2（列切换之后，LSN 13）重放剩余日志")
    db2 = OUT / "db-from-b2"
    run_tool(["replay", "--backup", b2, "--wal", wal, "--db", db2], expect=0)
    run_tool(["inspect", "--db", db2], expect=0)
    check(rows_of(db2) == EXPECTED_ROWS, "从 b2 重放同样得到正确的最终状态")
    same = (json.loads((db1 / "data.json").read_text()) ==
            json.loads((db2 / "data.json").read_text()) and
            json.loads((db1 / "catalog.json").read_text()) ==
            json.loads((db2 / "catalog.json").read_text()))
    check(same, "两个不同备份时点启动的重放收敛到完全相同的数据与目录")

    section("3. 对比：如果按当前列名猜测（--unsafe-name-guessing，仅演示危害）")
    db_bad = OUT / "db-unsafe"
    run_tool(["replay", "--backup", b1, "--wal", wal, "--db", db_bad,
              "--unsafe-name-guessing"], expect=0)
    run_tool(["inspect", "--db", db_bad], expect=0)
    bad_rows = rows_of(db_bad)
    check(bad_rows.get("u3", {}).get("9") == "carol@old.com",
          "演示确认：按列名猜测会把 tx2 写给旧字段 5 的数据误写进同名新列（字段 9）")
    check("u3" not in rows_of(db1) and "u3" not in rows_of(db2),
          "正常模式（按字段编号）下两个重放都没有这条被污染的行")

    section("4. 缺少必要模式记录时明确拒绝，而不是按当前列名猜")
    broken_wal = OUT / "wal-missing-ddl.jsonl"
    with wal.open(encoding="utf-8") as f, broken_wal.open("w", encoding="utf-8") as g:
        for line in f:
            if json.loads(line)["lsn"] != 9:      # 删掉 add_column（字段 9）这条模式记录
                g.write(line)
    print(f"（已构造损坏日志 {broken_wal.name}：缺少 LSN 9 的 add_column 记录）")
    db_broken = OUT / "db-broken"
    proc = run_tool(["replay", "--backup", b1, "--wal", broken_wal, "--db", db_broken],
                    expect=EXIT_MISSING_SCHEMA)
    check("字段 9" in proc.stderr and "拒绝" in proc.stderr,
          "报错明确指出字段 9 缺少模式记录并拒绝猜测（退出码 2）")

    section("5. 重放中断后再次运行（崩溃 -> 续跑 -> 空转）")
    db_crash = OUT / "db-crash"
    run_tool(["replay", "--backup", b1, "--wal", wal, "--db", db_crash,
              "--crash-after", "6"], expect=EXIT_CRASH)
    print("\n中断时的中间状态：")
    run_tool(["inspect", "--db", db_crash], expect=0)
    check("u4" not in rows_of(db_crash), "中断点之后的数据（u4）尚未出现")

    print("\n--- 再次运行（不加 --crash-after，从上次 LSN 续跑） ---")
    run_tool(["replay", "--backup", b1, "--wal", wal, "--db", db_crash], expect=0)
    run_tool(["inspect", "--db", db_crash], expect=0)
    check(rows_of(db_crash) == EXPECTED_ROWS, "续跑后的最终状态与未中断的重放完全一致")

    print("\n--- 第三次运行（已经追平，应为空转） ---")
    proc = run_tool(["replay", "--backup", b1, "--wal", wal, "--db", db_crash], expect=0)
    check("没有需要重放的记录" in proc.stdout, "已完成的数据库目录上重放是空转（幂等）")

    section("总结")
    if FAILED:
        print("存在失败的检查，见上方 ✗ 标记。")
        return 1
    print("全部检查通过：")
    print("  · 两个备份时点（切换前 LSN 5 / 切换后 LSN 13）重放收敛到同一正确结果")
    print("  · 跨切换事务 tx2 写给旧字段 5 的数据被丢弃，未误写进同名新列（字段 9）")
    print("  · 缺少 add_column 模式记录时明确拒绝（退出码 2），不按列名猜测")
    print("  · 崩溃后续跑结果与未中断一致，重复运行为空转")
    return 0


if __name__ == "__main__":
    sys.exit(main())
