# 接口与数据契约规范（SPEC）

## 1. 核心数据契约

### 1.1 地块候选项（`PlotCandidate`）

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `plot_id` | `str` | 苗圃地块唯一编号（如 `PLT-YN-001`） |
| `taxon_code` | `str` | 濒危植物拉丁学名编码（如 `ABIES_BESHHUANENSIS`） |
| `nursery_zone` | `str` | 保育苗圃片区标识 |
| `shard_id` | `str` | 微气候分片标识 |
| `survey_ts` | `int` | 野外调研 Unix 秒级时间戳 |
| `soil_ph` | `float` | 土壤酸碱度读数 |
| `chill_hours` | `float` | 冬季累计冷积温小时数 |
| `canopy_ratio` | `float` | 郁闭度比例 |
| `drainage_idx` | `float` | 坡面排水指数 |
| `frost_logit` | `float` | 霜冻安全风险对数几率 |
| `priority_weight` | `float` | 地块保育优先级权重（需大于 0 生效） |
| `is_fallow` | `bool` | 是否休耕轮作地块（为真时零贡献隔离） |
| `is_padding` | `bool` | 是否微批填充占位项（为真时零贡献隔离） |
| `is_sentinel` | `bool` | 是否异常哨兵占位项（为真时零贡献隔离） |

### 1.2 SQLite WAL 持久化表结构（`botanic_wal_db`）

- `botanic_epochs`：`epoch_id`（主键）、`policy_version`（唯一递增策略版本）、`parent_epoch_id`、`status`（`active` / `rolled_back`）、`weights_json`、`grand_score_dec`、`reduction_digest`、`note`、`created_ts`。
- `plot_commits`：`commit_key`（幂等主键）、`epoch_id`（外键）、`policy_version`、`shard_ids_csv`、`plot_count`、`score_dec`、`payload_hash`、`status`（`committed` / `retracted` / `rolled_back`）、`created_ts`。
- `frost_holds`：`hold_id`（主键）、`epoch_id`（外键）、`policy_version`、`shard_id`、`severity`（`quarantined` / `attenuated`）、`reason`、`active`（`0` / `1`）。
- `plot_restrictions`：逐地块霜冻限制台账（只追加审计行，不物理删除）。`row_id`（主键）、`plot_id`、`shard_id`、`severity`、`source`（`hold_seed` / `recheck_release`）、`basis_hold_id`（最后有效依据）、`reason`、`epoch_id`、`policy_version`、`active`（`0` / `1`）、`superseded_by_row`、`created_ts`。
- `frost_rechecks`：霜冻复查幂等回执。`recheck_key`（主键）、`epoch_id`（外键）、`policy_version`、`expected_policy_version`、`payload_hash`、`observed_count`、`released_plot_ids_csv`、`retained_plot_ids_csv`、`restricted_plot_ids_csv`、`status`（`committed` / `rolled_back`）、`created_ts`。

### 1.3 霜冻复查裁决规则

1. **保守逐地块解除**：仅当复查显式观测到某受限地块 `recovered=true` 时才解除；同片未复测地块一律保留其最后有效 `basis_hold_id`，不随片放行。
2. **部分到齐**：观测到的已恢复地块解除，未观测与观测未恢复地块继续挂起，系统按地块而非整片裁决。
3. **幂等**：同一 `recheck_key` 且语义负载哈希相同，回放原回执，不新增检查点、策略版本或解除凭据；负载哈希不包含 `expected_policy_version`，故同文即使携带旧版本仍返回原回执。
4. **整次拒收**：同一 `recheck_key` 携带不同观测内容返回 `409 IdempotencyConflictError`，事务回滚，名单与版本链不变。
5. **版本围栏**：新复查的 `expected_policy_version` 必须等于当前活跃版本，否则 `409 OptimisticLockConflictError`；目标版本之后到达的复查不能改写名单。
6. **记录不丢失**：解除只把旧限制行置为非活跃并追加 `recheck_release` 行；回滚按 `superseded_by_row` 精确恢复被本次回滚撤销的解除，目标检查点及之前的解除保持有效。

## 2. HTTP API 规范

所有接口返回 `application/json; charset=utf-8`。版本冲突、幂等负载冲突或策略围栏拦截返回 HTTP `409 Conflict`；参数缺失或格式错误返回 HTTP `400 Bad Request`。

### 2.1 `GET /healthz`
返回服务存活状态与当前账本策略版本：
```json
{
  "active_epoch_id": 1,
  "policy_version": 1,
  "service": "endemic_nursery_rank",
  "status": "ok"
}
```

### 2.2 `GET /routes`
返回全部已注册接口的路径、HTTP 方法及摘要。

### 2.3 `POST /api/v1/nursery/commit`
请求体：
```json
{
  "commit_key": "spring_batch_01",
  "season_cutoff_ts": 1767225600,
  "expected_policy_version": 1,
  "micro_batch_size": 3,
  "plots": []
}
```
响应包含 `epoch_id`、`policy_version`、`idempotent_replay`、`accepted_count`、`rejected_future_ids`、`masked_inactive_ids`、`quarantined_shards`、`grand_score_dec`、`weighted_mean_dec`、`reduction_digest`、`top_ranked` 与更新后的四维 `weights`。同一 `commit_key` 且 `payload_hash` 相同重复提交时幂等返回且不重复累计；同一 `commit_key` 携带不同负载返回 `409`。

### 2.4 `GET /api/v1/nursery/epochs`
返回 `active_epoch`、`epochs`、`commits` 与 `active_holds` 完整快照。

### 2.5 `POST /api/v1/nursery/rollback`
请求体：`{"target_epoch_id": 1, "reason": "revert_anomalous_shard"}`。将后续检查点与提交标记为 `rolled_back`，释放后续冻结单，生成严格递增的 `new_policy_version`，并同步重置梯度累积器与霜袋风控策略版本。

### 2.6 `POST /api/v1/nursery/retract`
请求体：`{"commit_key": "late_batch_02", "expected_policy_version": 3}`。将目标提交标记为 `retracted`，精确重算剩余地块聚合总分并写入新的活跃检查点。

### 2.7 `POST /api/v1/nursery/frost-recheck`
请求体：
```json
{
  "recheck_key": "frost_recheck_01",
  "expected_policy_version": 3,
  "observations": [
    {"plot_id": "PLT-YN-001", "shard_id": "shard_alpine_a", "recheck_ts": 1767312000, "recovered": true, "note": "new_growth_ok"}
  ]
}
```
响应包含 `epoch_id`、`policy_version`、`idempotent_replay`、`status`、`observed_count`、`released_plot_ids`、`retained_plot_ids`、`restricted_plot_ids` 与带最后有效依据的 `restricted_plots`。同键同文回放保持原回执且不新增版本；同键异文返回 `409`；旧策略版本或引用无活跃限制记录的地块分别返回 `409` 与 `400`。

### 2.8 `GET /api/v1/nursery/restricted-plots`
返回当前受限地块名单 `restricted_plot_ids` 及每个地块的最后有效依据 `restricted_plots`（含 `basis_hold_id`、`severity`、`source`、`reason`、`epoch_id`、`policy_version`）。

## 3. CLI 命令契约

- `python3 -m endemic_nursery_rank.cli demo [--dataset PATH]`
- `python3 -m endemic_nursery_rank.cli bench [--items N] [--batches B]`
- `python3 -m endemic_nursery_rank.cli frost-recheck --input PATH [--db-path PATH]`
- `python3 -m endemic_nursery_rank.cli restricted-list [--db-path PATH]`
- `python3 -m endemic_nursery_rank.cli recheck-bench [--plots N]`
- `python3 -m endemic_nursery_rank.cli fault-replay [--dataset PATH]`
- `python3 -m endemic_nursery_rank.cli serve [--host HOST] [--port PORT] [--db-path PATH]`

## 4. 第二阶段契约预留

- 预留 `GET /api/v1/nursery/taxa/{taxon_code}/history` 接口以支持跨季物候适生趋势查询。
- 预留地块经纬度坐标字段（`lat`、`lon`）与空间分散度权重参数以支持邻接梯田多样性约束。
