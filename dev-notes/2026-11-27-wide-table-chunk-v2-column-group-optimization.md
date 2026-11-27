# 千列宽表架构优化记录（Chunk V2 + `groupSize` 列分区）

- **日期时间**: 2026-11-27 09:47 (+08:00)
- **基准 Commit ID**: `9e2401c` (`bump version 0.1.29`)
- **分支**: `main`

---

## 1. 背景与目标场景

随着业务扩展到上千列级宽表（如财报宽表、日频/高频因子表），需要兼顾以下三类典型工作负载：

1. **窄时序表（列少、常全读）**：如 K 线、分红配送、股本变化等。列数通常较少，查询常读取全部或大部分字段。
2. **宽时序表（千列级、按需挑字段）**：如财报表、因子表等。通常已设置行级 `chunkSize`，但单次查询仅挑选少数指标列，列之间主要按逻辑业务归属而非物理读写耦合。
3. **非时序 KV 表**：`engine = kv` 的配置与映射表，直通 RocksDB，不经过 Worker 缓存与 Chunk 链路。

---

## 2. 千列宽表下的瓶颈与隐患分析

基于 `msd-db`、`msd-table`、`msd-store`、`msd-request` 与 `msd` 服务端的源码链路分析，上千列场景主要存在以下瓶颈：

### 2.1 存储读/写放大与 `new_table` CF 配置丢失
- **全列打包单 KV**：原 `flush_chunk` 将表内全部列序列化为单个 `Table` 字节块写入 `Key::new_data(obj, seq)`。查询 5 个字段时仍需从 RocksDB 读出并缓存整片千列数据；覆盖或追加写入时也需整片重编码。
- **新建 ColumnFamily 配置丢失**：原 `RocksDbStore::new_table` 调用 `create_cf(name, &Options::default())`，未继承 `RocksDbStore::new` 中配置的 256 MB 共享 LRU Block Cache、压缩策略及 BlobDB 选项，导致新建宽表在重启前以无压缩、无 Block Cache、无 BlobDB 的方式运行。

### 2.2 `Broadcast::Flush` 无限重复刷盘 Bug
- 原 `Worker::handle_broadcast` 处理 `Broadcast::Flush` 时条件为 `cache_item.last_changed + self.refresh_interval >= now`，且刷盘后仅更新 `cache_item.last_changed = now`。
- 由于后台 `bg_flush` 每 `refresh_interval / 2` 唤醒一次，满足 `now - last_changed < refresh_interval`，条件长期成立，导致写过一次的对象在后续每个周期都会全量重序列化并重写 RocksDB；在千列宽表下会成倍放大后台 CPU 与磁盘写负载。

### 2.3 V1 Chunk 元数据冗余与无列偏移目录
- **Metadata 重复落盘**：每个分片都完整序列化了 `Table` 内所有 `Field` 的 `name` 与 `metadata`（包含列描述 `desc` 等），千列场景下每个分片仅元数据就膨胀明显，也在 `CacheValue.cached` 中重复持有大量 `Field` 壳子。
- **缺乏 $O(1)$ 列偏移索引**：V1 分片内无列偏移目录，`LazyChunk::ensure_scanned` 与 `decode_projected_series` 必须从第 0 列顺序调用 `skip_field_header` / `skip_series`；其中 `DateTime`、`Decimal64`、`Int32`/`UInt32`/`Int64`/`UInt64`（varint 编码）和 `String`/`Bytes` 必须逐行解码跳过。

### 2.4 查询与写入链路的 $O(C \times P)$ 退化及稀疏状态膨胀
- **投影与过滤扫描退化**：`compute_projected_columns`、`resolve_extra_filters` 与旧 `decode_projected_series` 存在线性遍历；`collect_from_raw_bytes` 在存在 `ts_filters` 时会回退为 `DbBinary::from_bytes::<Table>` 全表反序列化。
- **Schema 深拷贝泛滥**：`MsdDb::get_schema` 每次都在读锁内克隆整张 `Table`（在 `import.rs` 与 `handlers/query.rs` 写入路径高频触发）。
- **稠密 `AggState` 与无谓排序重排**：`CacheValue.state` 为长度等于列数的 `Vec<Option<AggState>>`，即使无聚合列仍占用内存并在每行写入时全列遍历；`Table::sort_by_pk` 在数据已有序时仍重新分配并搬移全部列的 `Vec`。

---

## 3. 具体设计方案与改动

本次落地了 **Milestone 1**（基础止血、Chunk V2 格式、`Arc<TableSchema>`、稀疏 `AggState` 与裸 `Series` 写缓冲）与 **Milestone 2**（`groupSize` 自动列分区、`WriteBatch` / `multi_get`、Filter-then-Project 查询引擎与 `msd-db-viewer` 适配），对外网络/客户端协议保持不变，磁盘 100% 向后兼容 V1 老数据。

### 3.1 `msd-request`：大小写无关 `groupSize` 与分组 Key 编码
- **文件**:
  - `msd-request/src/sql/mod.rs`
  - `msd-request/src/keys.rs`
  - `msd-request/src/sql/tests.rs`
- **改动**:
  1. `parse_create_table` 中对 `chunkSize` 与 `groupSize`（支持任意大小写如 `groupsize` / `GROUPSIZE`）统一解析为 `Variant::UInt32` 并规范化键名。
  2. `Key` 新增分组数据 Key 格式：`obj + 0x00 + group_id(u16 BE) + '.' + (!seq)(i32 BE)`，满足 `(obj ASC, group_id ASC, seq DESC)` 字典序局部性（同一标的、同一列组的历史分片物理连续），与 `IndexKey`（`\x00\x00\x00\x00.` 前缀）及含 `.` 的 `obj`（如 `000001.SZ`）完全无冲突。
  3. 新增 `Key::new_data_group`、`Key::data_group_range`（返回半开区间 `[obj\x00, obj\x01)` 用于 `DeleteRange`）、`Key::is_grouped`、`Key::get_group`，并修复短 `obj` 名下 `get_seq` 的长度判断。

### 3.2 `msd-store`：共享 Block Cache、CF 参数统一与批量原语
- **文件**:
  - `msd-store/src/lib.rs`
  - `msd-store/src/store_rocksdb/mod.rs`
- **改动**:
  1. `MsdStore` 新增 `StoreBatchOp`（`Put` / `Delete` / `DeleteRange`）、`write_batch` 与 `multi_get` 接口（并提供默认回退实现）。
  2. `RocksDbStore` 持有共享的 256 MB LRU `Cache`，抽取 `build_cf_options` 统一挂载 `BlockBasedOptions`（Block Cache + 10 bits/key Bloom Filter）、分层压缩（LZ4 / Zstd）与 BlobDB（`min_blob_size = 64 KB`，避免小于 64 KB 的 PK 组与窄表分片进入 Blob 文件），确保 `new()` 与 `new_table()` 创建 CF 配置一致。
  3. 基于 `rocksdb::WriteBatch`（含 `delete_range_cf`）与 `db.multi_get_cf` 实现原子批写与批量点查。

### 3.3 `msd-table`：Chunk V2 二进制格式与 V1/V2 统一懒加载
- **文件**:
  - `msd-table/src/table/chunk.rs`（新增）
  - `msd-table/src/table/series.rs`
  - `msd-table/src/table/table.rs`
  - `msd-table/src/table/mod.rs`
  - `msd-table/src/lib.rs`
- **改动**:
  1. **Chunk V2 二进制布局（Little-Endian）**：
     ```text
     [0..4]   magic       = [0x4d, 0x7c, 0x00, 0x02]  (与 V1 首字节 0xFC 互斥)
     [4..6]   flags       = u16 (预留 0)
     [6..8]   col_count   = u16
     [8..12]  row_count   = u32
     [12..]   col_offsets = [u32; col_count + 1] (每列 Series 的绝对字节偏移)
     [payload]            = 连续编码的 Series (保留 DateTime GCD+Delta 与 Decimal64 Delta 压缩)
     ```
  2. `LazyChunk` 与 `decode_projected_series` / `decode_projected_series_with_types` 自动识别 V1 / V2：V2 支持 $O(1)$ 读取 `row_count`/`col_count` 与按 `col_offsets` 直接切片解码（无需 `ensure_scanned` / `skip_series`），V1 投影查找优化为排序双指针 $O(C + P)$；新增 `LazyChunk::into_all_series` 在写时物化时复用已解码列。
  3. 新增 `Series::empty_rows`（为未来表尾加列在老分片缺列时补 `NaN`/默认值预留）和 `Series::is_sorted`（`Table::sort_by_pk` 已有序时跳过重排）。

### 3.4 `msd-db` 与 `msd`：共享 Schema、列分区缓存与读写引擎
- **文件**:
  - `msd-db/src/schema.rs`（新增）
  - `msd-db/src/lib.rs`
  - `msd-db/src/db/mod.rs`
  - `msd-db/src/worker/cache.rs`
  - `msd-db/src/worker/chan.rs`
  - `msd-db/src/worker/init.rs`
  - `msd-db/src/worker/mod.rs`
  - `msd-db/src/worker/query.rs`
  - `msd-db/src/worker/insert.rs`
  - `msd-db/src/worker/delete.rs`
  - `msd/src/server/handlers/import.rs`
  - `msd/src/server/handlers/query.rs`
- **改动**:
  1. **`Arc<TableSchema>` 与自动 `groupSize`**：
     - 预计算 `col_name_to_idx`（小写哈希）、`col_types`、`col_loc`（`col_idx -> (group_id, local_idx)`）、`group_global_cols`、稀疏 `agg_specs` 与 `chan_templates`。
     - **分组映射规则**：启用 `groupSize` 时，主键列 `pk_col` 独占 **Group 0**，其余数据列按每组 `groupSize` 列切分到 **Group 1..K**（保证时间过滤最小读放大，且未来表尾加列不改变已有列位置）。
     - **新建宽表自动默认值**：`MsdDb::create_table` 中对非 KV 表，若未指定 `groupSize` 且列数 `> 128`（`AUTO_GROUP_COL_THRESHOLD`），自动写入 `"groupSize" = 64`（`DEFAULT_AUTO_GROUP_SIZE`）；显式传入 `groupSize = 0` 可关闭分区；KV 表禁止非零 `groupSize`。既有 `__SCHEMA__` 老表保持原 `group_size = 0`，确保历史数据零迁移兼容。
     - `MsdDb::get_schema_arc` 消除 `import.rs` 与 `handlers/query.rs` 的全量 `Table` 克隆；`update_schema_desc` 补充 Worker 广播同步。
  2. **统一 `CacheValue` 状态机与原子刷盘**：
     - `CacheValue.last` 使用 `LastChunk::Lazy(Vec<Option<LazyChunk>>)` 与 `LastChunk::Materialized(Vec<Series>)`，写缓冲只存裸 `Vec<Series>`（去掉千万级重复 `Field` 壳子）。
     - `ensure_cache_initialized` 仅读取 `index`，各列组在首次访问时按需通过 `get` / `multi_get` 加载。
     - `CacheValue.state` 改为稀疏 `Vec<(usize, AggState)>`；`dirty: bool` 配合 `WriteBatch` 原子刷盘 `flush_chunk_and_index` 根治 `Broadcast::Flush` 重复刷盘问题。
  3. **Filter-then-Project 查询引擎（`GroupReadPlan`）**：
     - 无额外过滤且分片完全落入 `date_range` 时，仅加载投影涉及的列组按范围切片拷贝。
     - 需要行过滤（部分重叠或 `ts_filters`）时，先仅加载 `filter_groups`（Group 0 + `ts_filters` 组）生成 `matched_indices`；若为空则直接跳过其余数据列组；否则复用已取出的缓冲并批量读取剩余投影列组。
     - 非分组表存在 `ts_filters` 时合并为单次 `decode_projected_series` 扫描，不再全表反序列化。
  4. **历史覆盖写与原子删除**：
     - 历史分片覆盖（`pk < cached_first_pk`）先仅读取并二分查找 PK 组；命中后按需加载被修改的非空列所在列组，仅将脏列组以 Chunk V2 写回。
     - `delete_object_data` 支持冷/热对象删除：分组表以单次 `WriteBatch`（`Delete(index_key) + DeleteRange(obj\x00..obj\x01)`）原子清理，非分组表同步支持冷删并批量清理所有分片。

### 3.5 `msd-db-viewer` 适配
- **文件**: `msd-db-viewer/src/main.rs`
- **改动**: 加载 `__SCHEMA__` 映射表，支持识别分组 Key 展示格式（`obj.g0001.00000000`）与 `is_chunk_v2` / `decode_all_series` 解码输出 JSON。

### 3.6 有界内存缓存（Weight-based LRU）
- **文件**:
  - `msd-table/src/table/series.rs`、`msd-table/src/table/chunk.rs`
  - `msd-db/src/worker/cache.rs`、`msd-db/src/worker/init.rs`、`msd-db/src/worker/mod.rs`、`msd-db/src/worker/query.rs`、`msd-db/src/worker/insert.rs`
  - `msd-db/src/db/mod.rs`
  - `msd/src/app_config.rs`、`msd/src/server/mod.rs`
- **改动**:
  1. **字节权重追踪**：在 `Series::approx_bytes`、`LazyChunk::approx_bytes` 与 `CacheValue::approx_bytes` 中统计原始分片缓冲区、已解码列数组、`lazy_prev` 与索引容量字节数，由 `WorkerCache` 统一维护全局 `total_bytes`。
  2. **预算配置**：`MsdDbOptions` 新增 `max_cache_bytes: usize`（`0` 表示不限制，均分到各 Worker）；`msd server` 新增 `--max-cache-mb` / `MSD_MAX_CACHE_MB`（默认 `1024` MB）。
  3. **四级分层 LRU 驱逐（85% 低水位滞回）**：当 `total_bytes > max_bytes` 时，固定保留当前请求 `pinned` 对象，按如下优先级淘汰至 `85%` 水位：
     - **Tier 1**：驱逐次新分片缓存 `lazy_prev`（按 `last_access` 升序）。
     - **Tier 2**：按统一 LRU 序驱逐 `LastChunk::Lazy` 中的冷列组，并将已刷盘且 `dirty == false` 的 `LastChunk::Materialized` 写缓冲降级回未加载 `Lazy` 壳（`demote_to_lazy` 保留 `state` 与 `chan` 状态）。
     - **Tier 3**：移除干净且无已加载列的空 `Lazy` 缓存条目。
     - **Tier 4（安全阀）**：若仍超预算（高并发写入场景），按 LRU 序将 `dirty == true` 的 `Materialized` 条目原子刷盘并降级释放。

---

## 4. 测试与基准验证结果

### 4.1 编译与单元测试 / 集成测试
- **`cargo check --workspace`**：全工作区编译通过（0 errors）。
- **`msd-table`（`cargo test -p msd-table --lib`）**：29 个 lib 单元测试全部通过（新增 `test_approx_bytes`，以及 Chunk V2 全类型 roundtrip、2,000 列投影、V1/V2 `LazyChunk` 与 `decode_projected_series` 等价性及缺列补空用例；`csv_test` 因既有日期字符串格式断言在基线已失败）。
- **`msd-request`**：新增 `test_grouped_key` 与 `test_sql_parse_group_size_case_insensitive` 通过（基线已有 `test_sql_parse_query_in` 与 `test_sql_parse_create_table` 两个无关用例失败）。
- **`msd-db`**：
  - 6 个 lib 单元测试全部通过（含 `test_table_schema_grouping_pk_zero_and_nonzero`、`test_worker_cache_weight_accounting`、`test_worker_cache_eviction_priority`）。
  - 12 个原有集成测试 + 5 个新增集成测试（`test_v1_backward_compatibility`、`test_wide_table_grouped_lifecycle`、`test_group_size_case_insensitive_and_auto`、`test_flush_idempotency`、`test_bounded_cache_eviction_and_reload`）全部通过（基线 `test_delete` 与 `test_drop_table` 因 `query.rs` 对不存在对象返回空表而非 `Err` 在基线已失败）。
- **`msd` 存储测试（`cargo test -p msd --test rocksdb_store_test -- --test-threads=1`）**：3 个测试全部通过（含新增 `store_write_batch_and_multi_get_test`）。

### 4.2 Release 宽表基准测试
- **执行命令**: `cargo test -r -p msd-db --test test_db bench_wide_table -- --ignored --nocapture`
- **测试数据集与目录**:
  - 数据目录：`/tmp/msd_store_test_db/`（来自 `.env` 中 `MSD_DB_PATH`，实测总磁盘占用 `421M`，远低于 10 GB 限制）
  - 规模：`1,200` 列（`ts` + `1,199` 个 `Float64` 列）× `300` 标的 × `100` 行，`chunkSize = 50`，8 个 Worker
  - 查询语句：`SELECT f0001, f0120, f0450, f0800, f1199 FROM wide_bench LIMIT -8`（6 列，跨分片倒序最新 8 行）

| 模式 | 写入耗时 | 写后目录大小 | 冷缓存查询耗时 (`BatchQueryFrame`) | 热缓存查询耗时 (`BatchQueryFrame`) |
| :--- | :---: | :---: | :---: | :---: |
| **`ungrouped_v2` (`groupSize = 0`)** | `920.86 ms` | `375.32 MB` | `114.22 ms` (135,000 B) | `194.55 µs` (135,000 B) |
| **`grouped_64_v2` (`groupSize = 64`)** | `804.25 ms` | `530.79 MB` (含未压缩 WAL；关闭后总库 `421 MB`) | **`30.31 ms`** (135,000 B) | `230.99 µs` (135,000 B) |

- **结论**：在 1,200 列宽表挑选 6 列的冷缓存查询场景下，开启 `groupSize = 64` 配合 Chunk V2 与按列组懒加载，将冷查询延迟从 `114.22 ms` 降至 `30.31 ms`（**~3.77x 提升**），热查询稳定保持在 ~`0.23 ms`。

---

## 5. 后续规划（Milestone 3 其余预留项）

1. **列式批量写入快路径**：`on_insert_existing` 在新批数据 `min_pk > cached_last_pk` 且无 `chan` 时直接按分片切片批量 `Series::extend_range`，避开 `RowIter` 与逐行 `Vec<Variant>` 堆分配。
2. **Worker 线程隔离与批量帧协议头去重**：将同步 RocksDB I/O 与编解码 Worker 从 Tokio 异步池迁至独立 OS 线程；针对千列 `SELECT *` 批量查询增加批次级共享 Schema 帧头，消除逐标的重复列头开销。
