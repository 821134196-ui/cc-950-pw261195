#!/usr/bin/env python3
"""recover.py — 按日志重放的本地恢复工具（point-in-time recovery）。

场景：某列被 DROP 后又以同名重建。WAL 里的写记录仍然携带「当时的字段编号」，
而不是列名；同名的新列是一个不同的字段编号。有的事务在切换前开始、切换后才
提交，其写记录带的仍是旧字段编号。

核心不变量：
  * 重放器只按「字段编号」解析写记录，并且使用「重放到当前 LSN 为止的目录
    （catalog）」，绝不按当前列名猜测目标列。
  * 写记录先按事务缓冲，在 commit 时按彼时的目录裁决：
      - 字段存活   -> 应用到该字段；
      - 字段已删除 -> 丢弃（警告），绝不写入同名的新列；
      - 字段未知   -> 报 MissingSchemaError 明确拒绝，说明缺少必要的模式记录。
  * 每处理一条记录就持久化（data.json -> catalog.json -> recovery/state.json，
    状态最后写），崩溃后再次运行会从上次 LSN 续跑；重复处理单条记录是幂等的。

用法：
  python3 recover.py replay --backup BACKUP_DIR --wal WAL.jsonl --db DB_DIR
      [--force] [--crash-after N] [--unsafe-name-guessing]
  python3 recover.py inspect --db DB_DIR
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from pathlib import Path

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_MISSING_SCHEMA = 2
EXIT_CRASH = 3


class MissingSchemaError(Exception):
    """日志/备份缺少必要的模式记录，无法确定字段编号对应的列。"""


class ReplayError(Exception):
    """其他重放错误（日志损坏、状态冲突等）。"""


# ---------------------------------------------------------------- JSON 工具

def read_json(path: Path):
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def atomic_write_json(path: Path, obj) -> None:
    """同目录临时文件 + rename，避免崩溃留下半个文件。"""
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, sort_keys=True)
        f.write("\n")
    os.replace(tmp, path)


def read_wal(path: Path):
    records = []
    with path.open("r", encoding="utf-8") as f:
        for lineno, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            if "lsn" not in rec or "type" not in rec:
                raise ReplayError(f"{path}:{lineno}: 记录缺少 lsn/type 字段")
            records.append(rec)
    for prev, cur in zip(records, records[1:]):
        if cur["lsn"] <= prev["lsn"]:
            raise ReplayError(f"日志 LSN 未严格递增：{prev['lsn']} 之后是 {cur['lsn']}")
    return records


def describe(rec: dict) -> str:
    t = rec["type"]
    if t == "write":
        return (f"write   tx{rec['txid']} {rec['table']}.{rec['row']} "
                f"字段{rec['field']} = {rec['value']!r}")
    if t == "ddl":
        if rec["op"] == "add_column":
            return f"ddl     add_column {rec['table']} 字段{rec['field']} 列名 {rec['name']!r}"
        return f"ddl     drop_column {rec['table']} 字段{rec['field']}"
    return f"{t:<7} tx{rec.get('txid')}"


# ---------------------------------------------------------------- 重放器

class Replayer:
    """把 WAL 重放到一个数据库目录（catalog.json + data.json + recovery/state.json）。"""

    def __init__(self, db_dir: Path, unsafe_name_guessing: bool = False):
        self.db_dir = db_dir
        self.unsafe = unsafe_name_guessing
        self.catalog = read_json(db_dir / "catalog.json")
        self.data = read_json(db_dir / "data.json")
        self.state = read_json(db_dir / "recovery" / "state.json")

    @classmethod
    def initialize(cls, backup_dir: Path, db_dir: Path,
                   unsafe_name_guessing: bool = False) -> "Replayer":
        """从备份目录（catalog.json + data.json + meta.json）初始化数据库目录。"""
        meta = read_json(backup_dir / "meta.json")
        (db_dir / "recovery").mkdir(parents=True, exist_ok=True)
        shutil.copyfile(backup_dir / "catalog.json", db_dir / "catalog.json")
        shutil.copyfile(backup_dir / "data.json", db_dir / "data.json")
        atomic_write_json(db_dir / "recovery" / "state.json", {
            "backup": str(backup_dir.resolve()),
            "last_lsn": meta["lsn"],
            "pending": {},          # txid -> [缓冲的写记录]，随状态一起持久化，支持跨事务续跑
        })
        return cls(db_dir, unsafe_name_guessing)

    def persist(self) -> None:
        # 顺序：数据 -> 目录 -> 恢复状态。状态最后写：若崩溃发生在两次写之间，
        # 续跑时会重复处理最后一条记录，而重复处理是幂等的（upsert 语义 + DDL 幂等）。
        atomic_write_json(self.db_dir / "data.json", self.data)
        atomic_write_json(self.db_dir / "catalog.json", self.catalog)
        atomic_write_json(self.db_dir / "recovery" / "state.json", self.state)

    @staticmethod
    def _warn(msg: str) -> None:
        print(f"警告：{msg}")

    # ---- 模式解析 ----

    def _field_entry(self, table: str, field_no: int, lsn: int) -> dict:
        """按字段编号查目录；查不到说明缺少必要的模式记录，明确拒绝。"""
        try:
            return self.catalog["tables"][table]["fields"][str(field_no)]
        except KeyError:
            raise MissingSchemaError(
                f"无法重放 LSN {lsn}：表 {table!r} 的字段 {field_no} 没有任何模式记录"
                "（add_column）。可能是日志或备份缺失了模式记录；"
                "拒绝按当前列名猜测目标列，请提供包含完整模式记录的日志/备份后重试。"
            )

    def _find_live_field_by_name(self, table: str, name: str):
        """仅供 --unsafe-name-guessing 演示模式使用：按列名猜目标字段。"""
        for fkey, meta in self.catalog["tables"].get(table, {}).get("fields", {}).items():
            if meta["status"] == "live" and meta["name"] == name:
                return int(fkey)
        return None

    # ---- 记录处理 ----

    def process(self, rec: dict) -> None:
        handler = getattr(self, f"_do_{rec['type']}", None)
        if handler is None:
            raise ReplayError(f"LSN {rec.get('lsn')}: 未知记录类型 {rec['type']!r}")
        handler(rec)
        self.state["last_lsn"] = rec["lsn"]
        self.persist()

    def _do_begin(self, rec: dict) -> None:
        self.state["pending"][str(rec["txid"])] = []

    def _do_write(self, rec: dict) -> None:
        txid = str(rec["txid"])
        if txid not in self.state["pending"]:
            raise ReplayError(
                f"LSN {rec['lsn']}: 事务 {txid} 的写记录没有对应的 begin（日志不完整）")
        # 写记录出现的时刻，其字段编号必须能被当时的目录解释，否则说明模式记录缺失
        self._field_entry(rec["table"], rec["field"], rec["lsn"])
        self.state["pending"][txid].append({
            "table": rec["table"], "row": rec["row"],
            "field": rec["field"], "value": rec["value"],
        })

    def _do_commit(self, rec: dict) -> None:
        txid = str(rec["txid"])
        writes = self.state["pending"].pop(txid, None)
        if writes is None:
            self._warn(f"LSN {rec['lsn']}: 未知事务 {txid} 的 commit，忽略")
            return
        for w in writes:
            self._apply_write(w, commit_lsn=rec["lsn"], txid=txid)

    def _do_abort(self, rec: dict) -> None:
        txid = str(rec["txid"])
        if self.state["pending"].pop(txid, None) is None:
            self._warn(f"LSN {rec['lsn']}: 未知事务 {txid} 的 abort，忽略")

    def _apply_write(self, w: dict, commit_lsn: int, txid: str) -> None:
        """commit 时按彼时的目录裁决一条缓冲的写入。"""
        table, row, fno = w["table"], w["row"], w["field"]
        entry = self._field_entry(table, fno, commit_lsn)   # 未知字段 -> 拒绝
        if entry["status"] == "dropped":
            if self.unsafe:
                target = self._find_live_field_by_name(table, entry["name"])
                if target is not None:
                    self._warn(
                        f"LSN {commit_lsn}: [unsafe] 把已删除字段 {fno}（列名 "
                        f"{entry['name']!r}）的写入按列名猜到了同名字段 {target} —— 这正是本工具要防止的错误")
                    self._set_value(table, row, target, w["value"])
                    return
            self._warn(
                f"LSN {commit_lsn}: 事务 {txid} 在列切换前开始、切换后提交，其写入指向"
                f"已删除的字段 {fno}（表 {table!r}，原列名 {entry['name']!r}），已丢弃；"
                "不会写入同名的新列")
            return
        self._set_value(table, row, fno, w["value"])

    def _set_value(self, table: str, row: str, field_no: int, value) -> None:
        rows = self.data["tables"].setdefault(table, {"rows": {}})["rows"]
        rows.setdefault(row, {})[str(field_no)] = value

    def _do_ddl(self, rec: dict) -> None:
        table = rec["table"]
        fields = self.catalog["tables"].setdefault(table, {"fields": {}})["fields"]
        fkey = str(rec["field"])
        if rec["op"] == "add_column":
            existing = fields.get(fkey)
            if existing is not None:
                if existing["name"] == rec["name"] and existing["status"] == "live":
                    return  # 幂等：崩溃后重复处理同一条记录
                raise ReplayError(
                    f"LSN {rec['lsn']}: 字段 {rec['field']} 已存在（列名 "
                    f"{existing['name']!r}），与 add_column {rec['name']!r} 冲突，日志不一致")
            fields[fkey] = {"name": rec["name"], "status": "live"}
        elif rec["op"] == "drop_column":
            entry = fields.get(fkey)
            if entry is None:
                raise MissingSchemaError(
                    f"无法重放 LSN {rec['lsn']}：drop_column 指向表 {table!r} 从未定义的"
                    f"字段 {rec['field']}；缺少必要的模式记录，拒绝猜测")
            if entry["status"] == "dropped":
                return  # 幂等
            entry["status"] = "dropped"
            # DROP COLUMN 会删除该列在所有行中的数据（行本身保留，行 id 是主键）
            for row_vals in self.data["tables"].get(table, {"rows": {}})["rows"].values():
                row_vals.pop(fkey, None)
        else:
            raise ReplayError(f"LSN {rec['lsn']}: 未知 DDL 操作 {rec['op']!r}")


# ---------------------------------------------------------------- 命令

def cmd_replay(args) -> int:
    db_dir = Path(args.db)
    wal_path = Path(args.wal)

    if args.force and db_dir.exists():
        shutil.rmtree(db_dir)

    state_file = db_dir / "recovery" / "state.json"
    if state_file.exists():
        rep = Replayer(db_dir, unsafe_name_guessing=args.unsafe_name_guessing)
        if args.backup:
            want = str(Path(args.backup).resolve())
            if rep.state["backup"] != want:
                print(f"错误：{db_dir} 是从另一个备份（{rep.state['backup']}）初始化的，"
                      f"与 --backup {want} 不一致。拒绝混用，请更换目录或用 --force 重新开始。",
                      file=sys.stderr)
                return EXIT_ERROR
        print(f"续跑：数据库目录 {db_dir} 已存在，从 LSN {rep.state['last_lsn']} 之后继续")
    else:
        if not args.backup:
            print("错误：首次重放必须提供 --backup", file=sys.stderr)
            return EXIT_ERROR
        rep = Replayer.initialize(Path(args.backup), db_dir,
                                  unsafe_name_guessing=args.unsafe_name_guessing)
        print(f"初始化：从备份 {args.backup}（基线 LSN {rep.state['last_lsn']}）启动重放")

    try:
        records = read_wal(wal_path)
    except ReplayError as e:
        print(f"错误：{e}", file=sys.stderr)
        return EXIT_ERROR

    todo = [r for r in records if r["lsn"] > rep.state["last_lsn"]]
    if not todo:
        print(f"没有需要重放的记录（已重放到 LSN {rep.state['last_lsn']}）。")
        return EXIT_OK

    processed = 0
    try:
        for rec in todo:
            rep.process(rec)
            processed += 1
            print(f"  已应用 LSN {rec['lsn']:>2}: {describe(rec)}")
            if args.crash_after is not None and processed >= args.crash_after:
                print(f"!! 模拟崩溃：应用了 {processed} 条记录后中断"
                      f"（已持久化到 LSN {rec['lsn']}，还有 {len(todo) - processed} 条未重放）")
                return EXIT_CRASH
    except MissingSchemaError as e:
        print(f"错误：{e}", file=sys.stderr)
        return EXIT_MISSING_SCHEMA
    except ReplayError as e:
        print(f"错误：{e}", file=sys.stderr)
        return EXIT_ERROR

    print(f"重放完成：本次应用 {processed} 条记录，推进到 LSN {rep.state['last_lsn']}")
    return EXIT_OK


def cmd_inspect(args) -> int:
    db_dir = Path(args.db)
    try:
        catalog = read_json(db_dir / "catalog.json")
        data = read_json(db_dir / "data.json")
        state = read_json(db_dir / "recovery" / "state.json")
    except FileNotFoundError as e:
        print(f"错误：{db_dir} 不是有效的数据库目录（{e}）", file=sys.stderr)
        return EXIT_ERROR
    print(f"数据库目录 {db_dir}（已重放到 LSN {state['last_lsn']}，源自备份 {state['backup']}）")
    for table, tmeta in catalog["tables"].items():
        print(f"表 {table}:")
        for fkey, fmeta in sorted(tmeta["fields"].items(), key=lambda kv: int(kv[0])):
            print(f"  字段 {fkey}: 列名 {fmeta['name']!r}  状态 {fmeta['status']}")
        live_names = {fk: m["name"] for fk, m in tmeta["fields"].items()
                      if m["status"] == "live"}
        rows = data["tables"].get(table, {}).get("rows", {})
        for row_id, vals in sorted(rows.items()):
            rendered = {live_names.get(fk, f"<已删除字段 {fk}>"): v
                        for fk, v in sorted(vals.items(), key=lambda kv: int(kv[0]))}
            print(f"  行 {row_id}: {json.dumps(rendered, ensure_ascii=False)}")
    pending = state.get("pending") or {}
    if pending:
        n = sum(len(v) for v in pending.values())
        print(f"（尚有 {len(pending)} 个未提交事务、{n} 条缓冲写入未裁决）")
    return EXIT_OK


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="recover.py", description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("replay", help="从备份初始化（或续跑）并重放 WAL")
    p.add_argument("--backup", help="备份目录（首次重放必需；续跑时用于一致性校验）")
    p.add_argument("--wal", required=True, help="WAL 文件（jsonl，每行一条记录）")
    p.add_argument("--db", required=True, help="数据库目录（输出）")
    p.add_argument("--force", action="store_true", help="删除已有数据库目录，从备份重新开始")
    p.add_argument("--crash-after", type=int, metavar="N",
                   help="模拟崩溃：应用 N 条记录后中断（用于演示续跑）")
    p.add_argument("--unsafe-name-guessing", action="store_true",
                   help="【仅用于演示危害】按当前列名猜测已删除字段的目标列")
    p.set_defaults(func=cmd_replay)

    p = sub.add_parser("inspect", help="查看数据库目录当前状态")
    p.add_argument("--db", required=True)
    p.set_defaults(func=cmd_inspect)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
