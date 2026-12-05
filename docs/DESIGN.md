# 系统设计文档 · 商超首页推荐正交实验分流与流量互斥熔断（`mall_ab_governor`）

## 1. 系统定位与架构概览

- 项目名称：商超首页推荐正交实验分流与流量互斥熔断（`mall_ab_governor`）
- 所属方向：`AI/ML - 搜索与推荐`
- 交付形态：纯后端（Python 3.11 纯标准库 CLI + HTTP API）
- 规模档位：精简（compact）
- **业务对象与输出**：对象：商超导购首页流量请求与正交实验层分桶配置；结果：确定性无污染分流裁决单与 SRM 偏斜自动回切凭证
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| `shopper_hash_router` | 会员/设备确定性加盐哈希分桶、最大余额法配额精确守恒与稳定对数似然 | 模块门面 `service.py` | `src/mall_ab_governor/shopper_hash_router/contracts.py` `src/mall_ab_governor/shopper_hash_router/router_engine.py` `src/mall_ab_governor/shopper_hash_router/service.py` | `tests/test_shopper_hash_router.py` |
| `ortho_layer_matrix` | 多层正交实验矩阵、跨层盐值污染拦截、重叠生效窗冲突检测与 Cramér's V 审计 | 模块门面 `service.py` | `src/mall_ab_governor/ortho_layer_matrix/contracts.py` `src/mall_ab_governor/ortho_layer_matrix/matrix_engine.py` `src/mall_ab_governor/ortho_layer_matrix/service.py` | `tests/test_ortho_layer_matrix.py` |
| `traffic_epoch_store` | SQLite WAL 分桶版本乐观锁推进、变更历史追踪与配置摘要驱动缓存失效 | 模块门面 `service.py` | `src/mall_ab_governor/traffic_epoch_store/contracts.py` `src/mall_ab_governor/traffic_epoch_store/epoch_engine.py` `src/mall_ab_governor/traffic_epoch_store/service.py` | `tests/test_traffic_epoch_store.py` |
| `srm_chi_detector` | 样本比例失配 SRM 卡方统计检验、零样本/空配额除零保护与 Welford 稳定方差 | 模块门面 `service.py` | `src/mall_ab_governor/srm_chi_detector/contracts.py` `src/mall_ab_governor/srm_chi_detector/chi_engine.py` `src/mall_ab_governor/srm_chi_detector/service.py` | `tests/test_srm_chi_detector.py` |
| `gmv_guardrail_watch` | 客单价（AOV）/加购率（ATC）护栏监测、防未来窗口事件穿越严格时序截断与跨层联合下跌交互诊断 | 模块门面 `service.py` | `src/mall_ab_governor/gmv_guardrail_watch/contracts.py` `src/mall_ab_governor/gmv_guardrail_watch/guardrail_engine.py` `src/mall_ab_governor/gmv_guardrail_watch/service.py` | `tests/test_gmv_guardrail_watch.py` |
| `auto_rollback_switch` | SRM 偏斜或护栏击穿自动触发基线回切、连续窗口确认防抖、跨层联合诊断单签发、受控阶梯恢复、陈旧报警拦截与 HMAC-SHA256 凭证签发 | 模块门面 `service.py` | `src/mall_ab_governor/auto_rollback_switch/contracts.py` `src/mall_ab_governor/auto_rollback_switch/switch_engine.py` `src/mall_ab_governor/auto_rollback_switch/state_store.py` `src/mall_ab_governor/auto_rollback_switch/service.py` | `tests/test_auto_rollback_switch.py` |
| `experiment_verdict_db` | 分流裁决单/回切凭证 WAL 审计台账持久化、流量守恒核验与原子 JSON 导出 | 模块门面 `service.py` | `src/mall_ab_governor/experiment_verdict_db/contracts.py` `src/mall_ab_governor/experiment_verdict_db/ledger_engine.py` `src/mall_ab_governor/experiment_verdict_db/service.py` | `tests/test_experiment_verdict_db.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 离散配额舍入守恒分配 | M1 `shopper_hash_router` | 朴素截断分桶权重会丢失余数槽位引发结构性 SRM；改用 `Decimal` 最大余额法（Hamilton Method）+ 字典序破平局保证 `sum(slot_count) == total_slots` 严格守恒 | `src/mall_ab_governor/shopper_hash_router/router_engine.py:84` | `tests/test_shopper_hash_router.py::TestShopperHashRouter::test_largest_remainder_exact_slot_conservation` |
| 版本生效时间窗重叠控制 | M2 `ortho_layer_matrix` | 互斥层内不同实验半开时间窗 `[start_ts, end_ts)` 重叠或不同正交层复用相同哈希盐会导致跨层流量污染；前置冲突拦截并容许相邻半开窗连续衔接 | `src/mall_ab_governor/ortho_layer_matrix/matrix_engine.py:17` `src/mall_ab_governor/ortho_layer_matrix/matrix_engine.py:60` | `tests/test_ortho_layer_matrix.py::TestOrthoLayerMatrix::test_overlapping_experiment_windows_blocked` `tests/test_ortho_layer_matrix.py::TestOrthoLayerMatrix::test_cross_layer_duplicate_salt_contamination_blocked` |
| 并发更新乐观锁冲突拦截 | M3 `traffic_epoch_store` | 并发调整实验流量配额时若缺少版本校验会覆盖新配置；在 SQLite WAL `BEGIN IMMEDIATE` 事务中执行 CAS 乐观锁并抛出 `StaleEpochConflictError` | `src/mall_ab_governor/traffic_epoch_store/epoch_engine.py:137` | `tests/test_traffic_epoch_store.py::TestTrafficEpochStore::test_optimistic_lock_rejects_stale_epoch_write` |
| 极端得分数值溢出稳定性 | M1 `shopper_hash_router` | 极端 logits 直接 `math.exp` 上溢或对 0 概率项取 `math.log` 抛异常；采用最大值平移 `log-sum-exp` 与概率下界钳制确保全有限归约 | `src/mall_ab_governor/shopper_hash_router/router_engine.py:35` `src/mall_ab_governor/shopper_hash_router/router_engine.py:50` | `tests/test_shopper_hash_router.py::TestShopperHashRouter::test_stable_log_softmax_extreme_logits_no_overflow` `tests/test_shopper_hash_router.py::TestShopperHashRouter::test_log_likelihood_guards_zero_probability_arm` |
| 单趟方差归约与零方差保护 | M4 `srm_chi_detector` | 零样本、空观测字典或 0 配额停用桶存在泄漏流量时直接按 `(O-E)^2/E` 相除会触发 `ZeroDivisionError`；显式防护零样本降级并独立标记 `ZERO_QUOTA_LEAKAGE` | `src/mall_ab_governor/srm_chi_detector/chi_engine.py:160` | `tests/test_srm_chi_detector.py::TestSrmChiDetector::test_zero_sample_and_empty_bucket_no_zero_division` `tests/test_srm_chi_detector.py::TestSrmChiDetector::test_zero_quota_bucket_traffic_leakage_detected_without_div_zero` |
| 时序防穿越与折外隔离 | M5 `gmv_guardrail_watch` | 回放或延迟日志中 `event_ts > decision_cutoff_ts` 的未来大额订单或 `event_ts < exposure_ts` 的曝光前订单会掩盖真实客单价跌落；严格按因果时序点截断并计数 | `src/mall_ab_governor/gmv_guardrail_watch/guardrail_engine.py:25` | `tests/test_gmv_guardrail_watch.py::TestGmvGuardrailWatch::test_future_window_events_excluded_exposing_true_gmv_breach` `tests/test_gmv_guardrail_watch.py::TestGmvGuardrailWatch::test_pre_exposure_orders_rejected` |
| 空集与零正样本安全评测 | M4 `srm_chi_detector` | 大均值偏移（如 `1e9` 量级）下朴素方差公式 `E[X^2]-(E[X])^2` 发生灾难性相消；改用 Welford/Chan 单遍与分片并行稳定方差归约 | `src/mall_ab_governor/srm_chi_detector/chi_engine.py:74` | `tests/test_srm_chi_detector.py::TestSrmChiDetector::test_welford_stable_variance_resists_catastrophic_cancellation` `tests/test_srm_chi_detector.py::TestSrmChiDetector::test_chan_parallel_shard_merge_matches_single_pass` |
| 版本与参数变更缓存自动失效 | M3 `traffic_epoch_store` | 流量切分更新或熔断回切后若未失效路由派生缓存会导致新旧分桶脑裂；按 `(layer_id, epoch_version, config_digest)` 强绑定校验并在提交及跨进程读取时立即驱逐陈旧项 | `src/mall_ab_governor/traffic_epoch_store/epoch_engine.py:288` `src/mall_ab_governor/traffic_epoch_store/epoch_engine.py:318` | `tests/test_traffic_epoch_store.py::TestTrafficEpochStore::test_config_digest_cache_invalidation_on_commit` `tests/test_traffic_epoch_store.py::TestTrafficEpochStore::test_stale_cache_read_evicted_even_without_explicit_notify` |
| 单层孤立评估漏检联合下跌 | M5 `gmv_guardrail_watch` | 召回与精排策略叠加导致联合 cell 客单价击穿，但各层边际回撤均在阈值内，单层孤立评估必然漏检；按 `(bucketA, bucketB)` 联合 cell 与层内边际双口径对比，标记 `interaction_only` 精准定位交互组合 | `src/mall_ab_governor/gmv_guardrail_watch/guardrail_engine.py:254` | `tests/test_gmv_guardrail_watch.py::TestCrossLayerJointGuardrail::test_interaction_decline_detected_when_isolated_marginals_healthy` |
| 单次毛刺直接永久熔断 | M6 `auto_rollback_switch` | 单次瞬时抖动即回切会造成实验反复误杀；按 `(作用域, config_digest)` 维护连续击穿窗口计数，连续 `consecutive_breach_windows` 窗口确认才熔断，健康窗口清零、同窗口重复评估幂等，0 配额结构性泄漏列入立即触发源不受防抖限制 | `src/mall_ab_governor/auto_rollback_switch/state_store.py:37` `src/mall_ab_governor/auto_rollback_switch/service.py:75` | `tests/test_auto_rollback_switch.py::TestAutoRollbackSwitch::test_single_glitch_window_does_not_trip_breaker` `tests/test_auto_rollback_switch.py::TestAutoRollbackSwitch::test_healthy_window_resets_consecutive_streak` |
| 全层熔断误杀无辜层 | M6 `auto_rollback_switch` | 联合下跌时全层熔断止损最快但错杀代价高；仅回切诊断单定位的交互层对并签发 `CircuitDiagnosticTicket` 记录组合、确认窗口与各层回切结果，未涉事层保持活跃 | `src/mall_ab_governor/auto_rollback_switch/service.py:202` | `tests/test_auto_rollback_switch.py::TestAutoRollbackSwitch::test_joint_breach_pending_then_rolls_back_pair_with_diagnostic_ticket` |
| 回切后越权一次性切回原权重 | M6 `auto_rollback_switch` | 回切后直接恢复原权重会在未验证健康时二次放量；恢复阶梯严格递增且末级才为 1.0（至少两级），每级须凭匹配当前版本的新鲜健康报告推进，恢复窗口再击穿立即中止回切基线 | `src/mall_ab_governor/auto_rollback_switch/switch_engine.py:238` `src/mall_ab_governor/auto_rollback_switch/service.py:422` | `tests/test_auto_rollback_switch.py::TestAutoRollbackSwitch::test_controlled_recovery_restores_weights_stepwise` `tests/test_auto_rollback_switch.py::TestAutoRollbackSwitch::test_one_shot_restore_ladder_rejected_by_policy_validation` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性配置指纹并同步失效关联子系统缓存。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。
- **熔断触发审慎性**：瞬时指标毛刺不得直接永久熔断，须经连续窗口确认；结构性泄漏（0 配额流量泄漏）不受防抖限制立即止损。
- **恢复放量受控性**：回切后的流量恢复必须沿阶梯逐级推进且每级凭新鲜健康证据放行，机制上禁止越权一次性切回原权重。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。
