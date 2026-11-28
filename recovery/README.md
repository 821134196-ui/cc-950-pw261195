# recovery — 按日志重放的本地恢复工具

针对一类具体的恢复难题：**某列被 DROP 后又以同名重建**，需要按 WAL 重放这段历史
做本地时间点恢复（PITR）。

- WAL 里的写记录携带的是**当时的字段编号**，不是列名；同名的新列是**另一个字段编号**。
- 有的事务在列切换前开始、切换后才提交，其写记录仍带旧字段编号。
- 允许从**两个不同备份时点**启动重放（切换前 / 切换后），两者必须收敛到同一结果。

## 设计原则

1. **只按字段编号解析，绝不按列名猜。**
   每条写记录都通过「重放到当前 LSN 为止的目录（catalog）」解析字段编号。
   `--unsafe-name-guessing` 开关仅用于演示"按当前列名猜"会造成什么数据污染。

2. **写记录按事务缓冲，commit 时按彼时目录裁决：**
   - 字段存活 → 应用到该字段；
   - 字段已删除 → **丢弃并告警**（典型情形：事务跨列切换，旧字段的写入绝不写进同名新列）；
   - 字段未知 → 抛 `MissingSchemaError`，**明确拒绝**（退出码 2），
     报错指明 LSN、表、字段编号，提示日志/备份缺少 `add_column` 模式记录。

3. **备份 = `catalog.json` + `data.json` + `meta.json`（基线 LSN）。**
   重放从备份的基线 LSN 之后开始；DDL 记录（`add_column`/`drop_column`）就在 WAL 里，
   从旧备份启动会顺带重放模式演进。

4. **崩溃可续跑。** 每处理一条记录就持久化（`data.json` → `catalog.json` →
   `recovery/state.json`，状态最后写，均为临时文件 + rename 的原子写）。
   未提交事务的缓冲写入也存在 `recovery/state.json` 里，跨事务中断也能续。
   崩溃后重复处理最后一条记录是幂等的（写入是 upsert 语义，DDL 幂等）。
   续跑时若 `--backup` 与目录初始化来源不一致，拒绝混用。

## 文件

| 文件 | 作用 |
|---|---|
| `recover.py` | 恢复工具本体（`replay` / `inspect` 子命令），仅标准库 |
| `make_fixture.py` | 生成演示夹具：19 条 WAL + 两个备份时点（b1@LSN5 切换前，b2@LSN13 切换后） |
| `demo.py` | 端到端演示与断言（见下） |

## 运行

```bash
cd recovery
python3 demo.py          # 生成夹具并跑完全部演示与检查（输出目录 out/，可重复运行）
```

手动使用：

```bash
python3 make_fixture.py out/fixture
python3 recover.py replay --backup out/fixture/backups/b1 --wal out/fixture/wal.jsonl --db out/db
python3 recover.py replay --backup out/fixture/backups/b1 --wal out/fixture/wal.jsonl --db out/db --crash-after 6   # 模拟中断
python3 recover.py replay --wal out/fixture/wal.jsonl --db out/db    # 再次运行：自动续跑
python3 recover.py inspect --db out/db
```

退出码：`0` 成功（含"没有需要重放的记录"的空转）；`1` 日志损坏/状态冲突；
`2` 缺少必要模式记录（明确拒绝）；`3` 模拟崩溃。

## 演示历史（fixture）

```
LSN 1        add_column users.email = 字段 5
LSN 2-5      tx1 写 u1/u2 并提交
---- 备份 b1（LSN 5，切换前）----
LSN 6-7      tx2 开始，写 u3（字段 5）        <- 切换前开始
LSN 8        drop_column 字段 5
LSN 9        add_column users.email = 字段 9  <- 同名新列，新编号
LSN 10-12    tx3 写 u4（字段 9）并提交
LSN 13       tx2 提交                          <- 切换后提交：字段 5 的写入必须丢弃
---- 备份 b2（LSN 13，切换后）----
LSN 14-16    tx4 把 u4 覆盖为 dave@newer.com
LSN 17-19    tx5 写 u5 后 abort（不得留下痕迹）
```

正确终态：`u1={} u2={} u4={email: dave@newer.com}`，无 u3、无 u5。

## 数据格式

- `catalog.json`：`tables.<表>.fields.<字段编号> = {name, status: live|dropped}`
  （已删除字段保留墓碑，用于区分"已删除 → 丢弃写入"与"从未定义 → 拒绝重放"）
- `data.json`：`tables.<表>.rows.<行id>.<字段编号> = 值`（行 id 即主键，与列值分开存）
- `recovery/state.json`：`{backup, last_lsn, pending: {<txid>: [缓冲的写]}}`

## 已知限制

redo-only（无 undo/检查点压缩）；写记录为整列 upsert；单进程本地工具，面向恢复演练与审计场景。
