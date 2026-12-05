# 架构与核心设计 · 商超首页推荐正交实验分流与流量互斥熔断（mall-ab-governor）

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `shopper_hash_router` | 会员/设备确定性加盐哈希分桶、最大余额法配额精确守恒与稳定对数似然 | `src/mall_ab_governor/shopper_hash_router/contracts.py` `src/mall_ab_governor/shopper_hash_router/router_engine.py` `src/mall_ab_governor/shopper_hash_router/service.py` | `tests/test_shopper_hash_router.py` |
| `ortho_layer_matrix` | 多层正交实验矩阵、跨层盐值污染拦截、重叠生效窗冲突检测与 Cramér's V 审计 | `src/mall_ab_governor/ortho_layer_matrix/contracts.py` `src/mall_ab_governor/ortho_layer_matrix/matrix_engine.py` `src/mall_ab_governor/ortho_layer_matrix/service.py` | `tests/test_ortho_layer_matrix.py` |
| `traffic_epoch_store` | SQLite WAL 分桶版本乐观锁推进、变更历史追踪与配置摘要驱动缓存失效 | `src/mall_ab_governor/traffic_epoch_store/contracts.py` `src/mall_ab_governor/traffic_epoch_store/epoch_engine.py` `src/mall_ab_governor/traffic_epoch_store/service.py` | `tests/test_traffic_epoch_store.py` |
| `srm_chi_detector` | 样本比例失配 SRM 卡方统计检验、零样本/空配额除零保护与 Welford 稳定方差 | `src/mall_ab_governor/srm_chi_detector/contracts.py` `src/mall_ab_governor/srm_chi_detector/chi_engine.py` `src/mall_ab_governor/srm_chi_detector/service.py` | `tests/test_srm_chi_detector.py` |
| `gmv_guardrail_watch` | 客单价（AOV）/加购率（ATC）护栏监测与防未来窗口事件穿越严格时序截断 | `src/mall_ab_governor/gmv_guardrail_watch/contracts.py` `src/mall_ab_governor/gmv_guardrail_watch/guardrail_engine.py` `src/mall_ab_governor/gmv_guardrail_watch/service.py` | `tests/test_gmv_guardrail_watch.py` |
| `auto_rollback_switch` | SRM 偏斜或护栏击穿自动触发基线回切、陈旧报警拦截与 HMAC-SHA256 凭证签发 | `src/mall_ab_governor/auto_rollback_switch/contracts.py` `src/mall_ab_governor/auto_rollback_switch/switch_engine.py` `src/mall_ab_governor/auto_rollback_switch/service.py` | `tests/test_auto_rollback_switch.py` |
| `experiment_verdict_db` | 分流裁决单/回切凭证 WAL 审计台账持久化、流量守恒核验与原子 JSON 导出 | `src/mall_ab_governor/experiment_verdict_db/contracts.py` `src/mall_ab_governor/experiment_verdict_db/ledger_engine.py` `src/mall_ab_governor/experiment_verdict_db/service.py` | `tests/test_experiment_verdict_db.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | M1 `shopper_hash_router`：常规截断分桶权重会丢失余数槽位引发结构性 SRM；改用 `Decimal` 最大余额法（Hamilton Method）+ 字典序破平局保证 `sum(slot_count) == total_slots` 严格守恒 | `src/mall_ab_governor/shopper_hash_router/router_engine.py:84` | `tests/test_shopper_hash_router.py::TestShopperHashRouter::test_largest_remainder_exact_slot_conservation` |
| INV-02 | M2 `ortho_layer_matrix`：互斥层内不同实验半开时间窗 `[start_ts, end_ts)` 重叠或不同正交层复用相同哈希盐会导致跨层流量污染；前置冲突拦截并容许相邻半开窗连续衔接 | `src/mall_ab_governor/ortho_layer_matrix/matrix_engine.py:17` `src/mall_ab_governor/ortho_layer_matrix/matrix_engine.py:60` | `tests/test_ortho_layer_matrix.py::TestOrthoLayerMatrix::test_overlapping_experiment_windows_blocked` `tests/test_ortho_layer_matrix.py::TestOrthoLayerMatrix::test_cross_layer_duplicate_salt_contamination_blocked` |
| INV-03 | M3 `traffic_epoch_store`：并发调整实验流量配额时若缺少版本校验会覆盖新配置；在 SQLite WAL `BEGIN IMMEDIATE` 事务中执行 CAS 乐观锁并抛出 `StaleEpochConflictError` | `src/mall_ab_governor/traffic_epoch_store/epoch_engine.py:137` | `tests/test_traffic_epoch_store.py::TestTrafficEpochStore::test_optimistic_lock_rejects_stale_epoch_write` |
| INV-04 | M1 `shopper_hash_router`：极端 logits 直接 `math.exp` 上溢或对 0 概率项取 `math.log` 抛异常；采用最大值平移 `log-sum-exp` 与概率下界钳制确保全有限归约 | `src/mall_ab_governor/shopper_hash_router/router_engine.py:35` `src/mall_ab_governor/shopper_hash_router/router_engine.py:50` | `tests/test_shopper_hash_router.py::TestShopperHashRouter::test_stable_log_softmax_extreme_logits_no_overflow` `tests/test_shopper_hash_router.py::TestShopperHashRouter::test_log_likelihood_guards_zero_probability_arm` |
| INV-05 | M4 `srm_chi_detector`：零样本、空观测字典或 0 配额停用桶存在泄漏流量时直接按 `(O-E)^2/E` 相除会触发 `ZeroDivisionError`；显式防护零样本降级并独立标记 `ZERO_QUOTA_LEAKAGE` | `src/mall_ab_governor/srm_chi_detector/chi_engine.py:160` | `tests/test_srm_chi_detector.py::TestSrmChiDetector::test_zero_sample_and_empty_bucket_no_zero_division` `tests/test_srm_chi_detector.py::TestSrmChiDetector::test_zero_quota_bucket_traffic_leakage_detected_without_div_zero` |
| INV-06 | M5 `gmv_guardrail_watch`：回放或延迟日志中 `event_ts > decision_cutoff_ts` 的未来大额订单或 `event_ts < exposure_ts` 的曝光前订单会掩盖真实客单价跌落；严格按因果时序点截断并计数 | `src/mall_ab_governor/gmv_guardrail_watch/guardrail_engine.py:25` | `tests/test_gmv_guardrail_watch.py::TestGmvGuardrailWatch::test_future_window_events_excluded_exposing_true_gmv_breach` `tests/test_gmv_guardrail_watch.py::TestGmvGuardrailWatch::test_pre_exposure_orders_rejected` |
| INV-07 | M4 `srm_chi_detector`：大均值偏移（如 `1e9` 量级）下常规方差公式 `E[X^2]-(E[X])^2` 发生灾难性相消；改用 Welford/Chan 单遍与分片并行稳定方差归约 | `src/mall_ab_governor/srm_chi_detector/chi_engine.py:74` | `tests/test_srm_chi_detector.py::TestSrmChiDetector::test_welford_stable_variance_resists_catastrophic_cancellation` `tests/test_srm_chi_detector.py::TestSrmChiDetector::test_chan_parallel_shard_merge_matches_single_pass` |
| INV-08 | M3 `traffic_epoch_store`：流量切分更新或熔断回切后若未失效路由派生缓存会导致新旧分桶脑裂；按 `(layer_id, epoch_version, config_digest)` 强绑定校验并在提交及跨进程读取时立即驱逐陈旧项 | `src/mall_ab_governor/traffic_epoch_store/epoch_engine.py:288` `src/mall_ab_governor/traffic_epoch_store/epoch_engine.py:318` | `tests/test_traffic_epoch_store.py::TestTrafficEpochStore::test_config_digest_cache_invalidation_on_commit` `tests/test_traffic_epoch_store.py::TestTrafficEpochStore::test_stale_cache_read_evicted_even_without_explicit_notify` |
