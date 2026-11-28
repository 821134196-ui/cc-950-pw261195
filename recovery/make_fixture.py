#!/usr/bin/env python3
"""make_fixture.py — 生成演示夹具。

构造一段「删列再建同名列」的 WAL（wal.jsonl），并用重放器自身从空库模拟
推进，在两个时点拍下备份：

  * backups/b1 —— 列切换之前（LSN 5），目录里只有旧字段 5（列名 email）
  * backups/b2 —— 列切换之后（LSN 13），目录里字段 5 已删除、字段 9 是同名列 email

用法：python3 make_fixture.py OUT_DIR
"""
from __future__ import annotations

import json
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from recover import Replayer, atomic_write_json  # noqa: E402

# 完整历史：email 列先是字段 5，被 DROP 后以同名重建为字段 9。
# tx2 在切换前开始、切换后才提交，其写记录仍携带旧字段编号 5。
WAL = [
    {"lsn": 1,  "type": "ddl", "op": "add_column", "table": "users", "field": 5, "name": "email"},
    {"lsn": 2,  "type": "begin", "txid": 1},
    {"lsn": 3,  "type": "write", "txid": 1, "table": "users", "row": "u1", "field": 5, "value": "alice@old.com"},
    {"lsn": 4,  "type": "write", "txid": 1, "table": "users", "row": "u2", "field": 5, "value": "bob@old.com"},
    {"lsn": 5,  "type": "commit", "txid": 1},
    # ---- 备份 b1 在此处（基线 LSN 5）----
    {"lsn": 6,  "type": "begin", "txid": 2},
    {"lsn": 7,  "type": "write", "txid": 2, "table": "users", "row": "u3", "field": 5, "value": "carol@old.com"},
    {"lsn": 8,  "type": "ddl", "op": "drop_column", "table": "users", "field": 5},
    {"lsn": 9,  "type": "ddl", "op": "add_column", "table": "users", "field": 9, "name": "email"},
    {"lsn": 10, "type": "begin", "txid": 3},
    {"lsn": 11, "type": "write", "txid": 3, "table": "users", "row": "u4", "field": 9, "value": "dave@new.com"},
    {"lsn": 12, "type": "commit", "txid": 3},
    {"lsn": 13, "type": "commit", "txid": 2},   # 切换前开始、切换后提交 -> 字段 5 的写入必须被丢弃
    # ---- 备份 b2 在此处（基线 LSN 13）----
    {"lsn": 14, "type": "begin", "txid": 4},
    {"lsn": 15, "type": "write", "txid": 4, "table": "users", "row": "u4", "field": 9, "value": "dave@newer.com"},
    {"lsn": 16, "type": "commit", "txid": 4},
    {"lsn": 17, "type": "begin", "txid": 5},
    {"lsn": 18, "type": "write", "txid": 5, "table": "users", "row": "u5", "field": 9, "value": "eve@new.com"},
    {"lsn": 19, "type": "abort", "txid": 5},    # 中止事务不得留下痕迹
]

B1_LSN = 5
B2_LSN = 13


def snapshot(rep: Replayer, out_dir: Path, lsn: int, note: str) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(rep.db_dir / "catalog.json", out_dir / "catalog.json")
    shutil.copyfile(rep.db_dir / "data.json", out_dir / "data.json")
    atomic_write_json(out_dir / "meta.json", {"lsn": lsn, "note": note})


def main() -> int:
    out_dir = Path(sys.argv[1] if len(sys.argv) > 1 else "out/fixture")
    out_dir.mkdir(parents=True, exist_ok=True)

    # 写 WAL
    wal_path = out_dir / "wal.jsonl"
    with wal_path.open("w", encoding="utf-8") as f:
        for rec in WAL:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    # 从「空库备份」（LSN 0）模拟推进，在两个时点拍快照
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        genesis = tmp / "genesis"
        genesis.mkdir()
        atomic_write_json(genesis / "catalog.json", {"tables": {}})
        atomic_write_json(genesis / "data.json", {"tables": {}})
        atomic_write_json(genesis / "meta.json", {"lsn": 0, "note": "空库"})

        rep = Replayer.initialize(genesis, tmp / "work")
        for rec in WAL:
            rep.process(rec)
            if rec["lsn"] == B1_LSN:
                snapshot(rep, out_dir / "backups" / "b1", B1_LSN,
                         "列切换之前：email 列 = 字段 5")
            elif rec["lsn"] == B2_LSN:
                snapshot(rep, out_dir / "backups" / "b2", B2_LSN,
                         "列切换之后：字段 5 已删除，email 列 = 字段 9")

    print(f"夹具已生成到 {out_dir}/")
    print(f"  wal.jsonl      共 {len(WAL)} 条记录（LSN {WAL[0]['lsn']}..{WAL[-1]['lsn']}）")
    print(f"  backups/b1     基线 LSN {B1_LSN}（列切换之前）")
    print(f"  backups/b2     基线 LSN {B2_LSN}（列切换之后）")
    print("历史梗概：email 列（字段 5）在 LSN 8 被 DROP，LSN 9 以同名重建为字段 9；")
    print("         tx2 在 LSN 6 开始、LSN 13 才提交，其写入仍携带旧字段编号 5。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
