> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 商超首页推荐正交实验分流与流量互斥熔断（mall-ab-governor）

面向商超导购首页推荐（召回 / 精排 / 重排混排）的纯 Python 3.11 标准库正交实验分流、样本比例失配（SRM）卡方检验、客单价/加购率护栏监测与自动熔断回切服务。

## 核心能力

- **确定性加盐分桶与最大余额法守恒分摊（M1 `shopper_hash_router`）**：使用 SHA-256 结合层专属盐值对会员 ID（缺失时自动降级为设备 ID）做无偏分桶；基于 `Decimal` 最大余额法（Hamilton Method）精确分摊哈希槽位，确保总槽位严格守恒；采用平移 `log-sum-exp` 稳定计算对数似然。
- **多层正交实验矩阵与防污染拦截（M2 `ortho_layer_matrix`）**：跨层盐值冲突拦截、层内互斥实验半开生效时间窗 `[start_ts, end_ts)` 重叠拦截、Cramér's V 列联独立性审计，以及过期时间窗自动回落基线桶。
- **SQLite WAL 乐观锁版本管理与摘要缓存失效（M3 `traffic_epoch_store`）**：在 SQLite WAL 事务中通过 CAS 乐观锁推进实验层版本，拒收过期版本覆盖写入；每次提交生成规范化 SHA-256 `config_digest` 并主动失效陈旧派生路由缓存。
- **SRM 卡方检验与 Welford 稳定方差归约（M4 `srm_chi_detector`）**：纯标准库正则化不完全 Gamma 函数精确计算任意自由度卡方右尾 p 值，防护零样本与零配额桶除零崩溃（精准检出 0 配额泄漏流量），并使用 Welford/Chan 单遍算法防止大基准偏移方差相消。
- **客单价/加购率护栏监测与防未来事件穿越（M5 `gmv_guardrail_watch`）**：按决策截止时间戳 `decision_cutoff_ts` 执行严格时序截断，拦截 `event_ts > decision_cutoff_ts` 的未来窗口穿越订单与 `event_ts < exposure_ts` 的曝光前误归因记录，防止大额未来订单掩盖客单价跌落。
- **跨层联合下跌交互诊断（M5 `gmv_guardrail_watch`）**：按 `(bucketA, bucketB)` 联合 cell 与层内边际双口径评估，检出"各层孤立评估均健康、策略叠加后联合击穿"的交互下跌组合（如召回 × 精排叠加），输出 `interaction_only` 精准定位。
- **自动熔断回切与 HMAC 签名凭证（M6 `auto_rollback_switch`）**：核验报警报告与当前 WAL 版本摘要一致性，在 SRM 偏斜、0 配额泄漏或护栏击穿时原子回切至 100% 基线桶并签发防篡改 HMAC-SHA256 回切凭证。
- **连续窗口确认防抖（M6 `auto_rollback_switch`）**：单次瞬时毛刺仅登记待确认窗口，连续 N 个窗口（默认 2）击穿才执行熔断；健康窗口清零计数、同窗口重复评估幂等；0 配额结构性泄漏不受防抖限制立即止损；防抖状态持久化 WAL，跨进程重启不丢。
- **联合诊断单与精准层对回切（M6 `auto_rollback_switch`）**：联合下跌确认后仅回切诊断定位的交互层对（不错杀无辜正交层），签发 `CircuitDiagnosticTicket` 记录交互组合、连续确认窗口与各层回切结果，并入 M7 台账可审计。
- **回切后受控阶梯恢复（M6 `auto_rollback_switch`）**：放量必须沿 `recovery_ladder`（严格递增、末级 1.0）逐级推进，每级凭匹配当前版本的新鲜健康报告放行，恢复窗口再击穿立即中止回切；机制上禁止越权一次性切回原权重。
- **裁决审计台账与原子报告导出（M7 `experiment_verdict_db`）**：在 SQLite WAL 持久保存分流裁决单、巡检记录、回切凭证与联合诊断单，执行全量流量守恒核验，并通过同目录临时文件 + `fsync` + `os.replace` 原子导出审计 JSON 报告。

## 快速启动

### 1. 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 演练与单次操作

```bash
# 正常商超晚高峰正交分流与护栏巡检演练
PYTHONPATH=src python3 -m mall_ab_governor.cli demo

# 降级场景演练（SRM 偏斜 + 0 样本保护 + 未来事件穿越拦截 + 连续窗口确认后客单价熔断回切）
PYTHONPATH=src python3 -m mall_ab_governor.cli degraded

# 联合下跌场景演练（单层孤立评估健康，召回×精排叠加联合击穿，诊断单定位交互组合）
PYTHONPATH=src python3 -m mall_ab_governor.cli joint

# 单次请求多层正交分流
PYTHONPATH=src python3 -m mall_ab_governor.cli assign \
  --request-id req_demo_01 --shopper-id mbr_10001 --store-id store_bj_01

# 指定层 SRM 卡方检验
PYTHONPATH=src python3 -m mall_ab_governor.cli check-srm \
  --layer-id layer_home_recall \
  --counts '{"recall_ctrl":6200,"recall_fresh_cf":1900,"recall_basket_graph":1900}'

# 跨层联合护栏诊断（不触发熔断，仅输出联合报告）
PYTHONPATH=src python3 -m mall_ab_governor.cli joint-check \
  --events-file joint_events.json --cutoff-ts 1741003600

# 手动熔断回切基线并签发凭证
PYTHONPATH=src python3 -m mall_ab_governor.cli rollback \
  --layer-id layer_home_recall --actor ops_oncall --reason promo_freeze

# 回切后受控放量恢复（start 启动阶梯；advance 凭健康证据逐级推进）
PYTHONPATH=src python3 -m mall_ab_governor.cli --db data/governor.db recover \
  --layer-id layer_home_recall --action start --actor ops_oncall
PYTHONPATH=src python3 -m mall_ab_governor.cli --db data/governor.db recover \
  --layer-id layer_home_recall --action advance \
  --counts '{"recall_ctrl":8750,"recall_fresh_cf":625,"recall_basket_graph":625}'
```

### 3. 启动标准库 HTTP 诊断服务

```bash
PYTHONPATH=src python3 -m mall_ab_governor.server --host 127.0.0.1 --port 8000
```

或使用 Docker Compose 启动（容器内监听 8000，宿主机映射端口 `18316`）：

```bash
docker compose up --build
```

## 目录结构

- `configs/mall_ab_layers.json`：商超首页召回/精排/重排三层正交实验默认配置
- `src/mall_ab_governor/core/ab_wal_db.py`：SQLite WAL 事务基础设施与原子 JSON 落盘
- `src/mall_ab_governor/<subpackage>/`：7 个物理隔离的功能子包（各自包含 `__init__.py`、`contracts.py`、核心引擎与 `service.py`）
- `src/mall_ab_governor/cli.py`：命令行入口与场景编排运行时
- `src/mall_ab_governor/server.py`：标准库 `ThreadingHTTPServer` HTTP API 服务
- `sample_data/`：正常、降级与跨层联合下跌商超首页流量演练数据
- `tests/`：7 个模块独立单元测试与端到端集成测试
