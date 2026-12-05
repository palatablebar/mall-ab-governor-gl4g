# 契约规范与状态传播架构（SPEC）

## 1. 业务目标与核心对象

本系统处理**商超导购首页流量请求与正交实验层分桶配置**，输出**确定性无污染分流裁决单**（`MultiLayerAssignmentVerdict`）与 **SRM 偏斜 / 护栏击穿自动回切凭证**（`RollbackVoucher`）。针对单层孤立评估无法发现的跨层策略叠加下跌，输出**跨层联合护栏诊断报告**（`JointGuardrailReport`）与**联合下跌诊断单**（`CircuitDiagnosticTicket`）；回切后的放量恢复输出**受控恢复计划**（`RecoveryPlan`）。

## 2. 模块依赖拓扑（严格无环 DAG）

所有跨模块依赖仅通过对方子包的 `contracts.py`、`service.py` 或 `__init__.py` 公开门面衔接，禁止直接导入兄弟子包的 `*_engine.py` 私有实现：

```text
M1 shopper_hash_router (leaf)
M3 traffic_epoch_store (leaf, uses core.ab_wal_db)
  ├─> M2 ortho_layer_matrix  (consumes M1 + M3)
  ├─> M4 srm_chi_detector    (consumes M3.contracts)
  ├─> M5 gmv_guardrail_watch (consumes M3.contracts)
  ├─> M6 auto_rollback_switch(consumes core + M3 + M4.contracts + M5.contracts)
  └─> M7 experiment_verdict_db(consumes core + M2/M3/M4/M5/M6.contracts)
```

## 3. 跨模块状态与版本传播链路

1. **配置版本提交（M3 `traffic_epoch_store`）**：在 SQLite WAL `BEGIN IMMEDIATE` 事务内通过 `WHERE layer_id = ? AND epoch_version = ?` 乐观锁推进 `epoch_version`，重新计算规范化 SHA-256 `config_digest`，记录 `epoch_history`，并向 `ConfigDigestCache` 发射失效事件。
2. **路由表同步失效（M3 → M2 `ortho_layer_matrix`）**：M2 读取活跃 WAL 版本，经 `get_cached_artifact(epoch, builder)` 按 `(layer_id, epoch_version, config_digest)` 获取槽位计划。一旦 M3 提交新版本或回切基线，旧路由缓存立即驱逐并按 M1 最大余额法重建新槽位表。
3. **版本对齐的监测评估（M3 → M4 / M5）**：M4（SRM 卡方检验）与 M5（客单价/加购率护栏）将目标 `epoch_version` 与 `config_digest` 绑定写入 `SrmEvaluationReport` 与 `GuardrailWatchReport`；M5 跨层联合诊断将各涉事层版本与摘要绑定写入 `JointGuardrailReport` 并计算联合配置指纹。
4. **连续窗口确认防抖（M6）**：M6 对 SRM/护栏/联合报告按 `(作用域, config_digest)` 维护连续击穿窗口计数（WAL 表 `circuit_breaker_state`）。单次瞬时毛刺仅登记 `PENDING_CONFIRMATION`；连续 `consecutive_breach_windows` 个窗口击穿才执行回切；健康窗口立即清零计数，同一窗口标记重复评估幂等。`ZERO_QUOTA_LEAKAGE` 等结构性泄漏列入 `immediate_breach_sources`，不受防抖限制立即止损。
5. **原子熔断回切（M4 / M5 → M6 → M3）**：M6 先校验报告携带的版本号与摘要是否匹配当前 WAL 活跃版本（拦截陈旧滞后告警）；确认击穿后调用 M3 原子回切至 100% 基线桶（`status = "ROLLED_BACK"`），驱逐 M2 路由缓存，并签发 HMAC-SHA256 `RollbackVoucher`。联合击穿时仅回切诊断单定位的交互层对（`CROSS_LAYER_JOINT_BREACH`），未涉事正交层保持活跃，避免错杀无辜层。
6. **受控放量恢复（M6 → M3）**：回切后 `start_recovery` 从 `epoch_history` 检索最近一次 `ACTIVE` 配置，按 `recovery_ladder`（严格递增、末级 1.0、至少两级）第一级阶梯放量并置 `RECOVERING`；`advance_recovery` 必须携带匹配当前版本的新鲜健康报告才推进一级阶梯，恢复窗口再次击穿立即中止并回切基线。机制上不存在一次性切回原权重的越权路径。
7. **审计落账与流量守恒核验（M2 / M4 / M5 / M6 → M7）**：M7 将裁决单、巡检记录（含 `JOINT_GUARDRAIL`）、回切凭证与联合诊断单持久化至 SQLite WAL，核验每层分配总数等于裁决单总数且回切后 100% 命中基线桶，并支持原子写出 JSON 审计报告。

## 4. 核心数据表结构（SQLite WAL）

| 表名 | 主键 | 用途 |
| --- | --- | --- |
| `traffic_epochs` | `layer_id` | 保存各正交层当前活跃 `epoch_version`、`config_digest`、`status` 与分桶规则 JSON |
| `epoch_history` | `history_id` (`UNIQUE(layer_id, epoch_version)`) | 不可变流量版本变更审计历史 |
| `verdict_records` | `verdict_id` | 保存每次首页请求的跨层分流裁决单与集群快照摘要 |
| `rollback_vouchers` | `voucher_id` | 保存带 HMAC-SHA256 签名的自动/手动回切凭证与证据快照 |
| `inspection_records` | `inspection_id` | 保存 SRM 卡方、客单价/加购率护栏与跨层联合护栏巡检明细 |
| `circuit_breaker_state` | `state_key` | 保存熔断防抖连续击穿窗口计数（按作用域与配置摘要绑定） |
| `recovery_plans` | `plan_id` | 保存受控恢复阶梯计划、原始权重快照与当前阶梯进度 |
| `diagnostic_tickets` | `ticket_id` | 保存跨层联合下跌诊断单：交互组合定位、确认窗口与各层回切结果 |

## 5. HTTP 与 CLI 契约

- HTTP 健康检查与契约清单：`GET /healthz`、`GET /routes`
- 读写接口：`GET /api/epochs`、`GET /api/audit/orthogonality`、`GET /api/ledger/summary`、`POST /api/assign`、`POST /api/epochs/advance`（乐观锁冲突返回 `409 Conflict`）、`POST /api/srm/check`、`POST /api/guardrail/check`、`POST /api/guardrail/joint`、`POST /api/rollback/evaluate`（支持 `joint_events` 联合评估与 `window_marker` 防抖窗口标记）、`POST /api/rollback/manual`、`POST /api/rollback/recover`（`action=start|advance`）、`POST /api/ledger/export`
- CLI 子命令：`demo`、`degraded`、`joint`、`assign`、`check-srm`、`joint-check`、`rollback`、`recover`
