# SPEC · 工业电缆线规简写查询改写与阻燃词典换版规格契约

## 1. 模块输入输出数据结构契约

| 模块 | 输入契约 | 输出契约 | 核心约束 |
|---|---|---|---|
| M1 `awg_gauge_lexer` | `raw_query: str`（含全半角、上标 `mm²`、组合音标、Emoji） | `LexedCableQuery`（`normalized_query`, `tokens: tuple[GaugeToken]`, `cores: tuple[CoreSpec]`, `total_copper_area_mm2: float`, `conductor_material: str`） | 每个 `GaugeToken.span` 为原文半开区间 `[start, end)`，满足 `raw_query[start:end] == token.surface` |
| M2 `flame_grade_norm` | `LexedCableQuery` | `FlameGradeSpec`（`canonical_prefix`, `canonical_family`, `canonical_model`, `flame_tier in 0..4`, `fire_survival_min in {0,90,180}`, `halogen_free: bool`, `armored: bool`, `bio_sequence`） | 序列标注严格遵循 BIO 合法转移掩码，`illegal_transitions_blocked` 记录被拦截的贪心非法跳转数 |
| M3 `cable_syngraph` | `LexedCableQuery`, `FlameGradeSpec`, `rules: Sequence[SynonymRule]` | `RewriteTree`（`root_signature`, `edition_id`, `config_hash`, `cache_key`, `branches: tuple[RewriteBranch]`, `topological_order`） | 展开前执行三色 DFS 环检测；若存在环则抛出 `CycleDetectedError` 并返回完整环路径 |
| M4 `sheath_block_gate` | `FlameGradeSpec`, `candidates: Sequence[CandidateSafetyProfile]`, `total_area_mm2`, `has_known_gauge` | `GateEvaluationResult`（`gate_status`, `ood_rejected`, `ood_energy`, `feature_distance`, `approved_candidates`, `calibrated_scores`, `block_slips: tuple[DowngradeBlockSlip]`） | 任何阻燃/耐火/无卤/铠装降级必产出 `DowngradeBlockSlip`；OOD 样本或校准置信度低于阈值显式拒识 |
| M5 `ampacity_match_scorer` | `query_cores`, `required_ampacity_a`, `RewriteTree`, `GateEvaluationResult`, `candidates: Sequence[SkuCandidate]` | `AmpacityScoreResult`（`logsumexp`, `ranked_matches: tuple[ScoredSkuMatch]`） | `stable_logsumexp_and_probs` 对任意有限 Logits（含 `[-500, +500]`）无 `NaN/Inf` |
| M6 `cable_dict_deploy` | `edition_id`, `expected_version: int`, `effective_from`, `effective_to`, `rules` | `DeployTransitionReceipt`（`action`, `edition`, `propagated_modules`, `journal_trace_id`） | WAL `BEGIN IMMEDIATE` 校验 `expected_version`，并检查半开区间 `[effective_from, effective_to)` 冲突 |
| M7 `cable_trace_journal` | `trace_id`, `event_type`, `edition_id`, `config_hash`, `upstream_digest`, `summary` | `TraceRecord` / `LineageVerificationReport` | `entry_hash = SHA256(seq_no \| trace_id \| event_type \| cache_fingerprint \| prev_entry_hash \| summary_json)` |
| M8 `batch_procurement` | `items: Sequence[BatchItem]`, `policy in {PIN_EDITION, CUTOVER_EDITION}`, `pinned_edition_id?` | `BatchOrder` / `BatchAuditReport`（`pinned_edition`, `cutover: CutoverDecision`, `item_edition_routing`, `all_vouchers`） | 单笔采买整单只绑定一个版次（M3 改写与 M4 门控同版）；切版边界由系统按 `(effective_from, ledger_version)` 确定性裁定且只落在条目之间；拦截凭证 `voucher_no` 全局唯一，重试幂等不重复签发 |

## 2. 核心数学公式与数值容限

1. **ASTM B258 AWG 截面积换算**：
   $$A_{\text{mm}^2}(n) = 0.012668 \times 92^{\frac{36 - n}{19.5}}$$
   其中 $1/0 \dots 4/0$ 对应 $n = 0, -1, -2, -3$。相对 IEC 60228 标准截面偏差 $\le 12\%$ 时吸附至最近标准截面。
2. **长度归一化束搜索得分（M3）**：
   $$\text{Score}_{\text{norm}}(\text{path}) = \frac{\sum_{e \in \text{path}} \log w_e}{L^\alpha}, \quad \alpha = 0.65$$
   并施加 2-gram 重复阻断。
3. **温度缩放概率校准与自由能 OOD 判定（M4）**：
   $$p_{\text{cal}}(z) = \sigma(z / T), \quad E(x) = -T \cdot \text{LogSumExp}\!\left(\frac{z_1}{T}, \dots, \frac{z_k}{T}\right)$$
   其中温度 $T > 0$ 通过最小化验证集 NLL 拟合，要求校准后 Expected Calibration Error（10 等宽分箱 ECE）低于未校准基线。
4. **在线 Max-Shifted Softmax 与参考基线容限（M5）**：
   $$\text{LSE}(z) = m + \ln \sum_i e^{z_i - m}, \quad p_i = e^{z_i - \text{LSE}(z)}$$
   相对 50 位十进制精度 `decimal.Decimal` Oracle，在 `[-500, +500]` 极端区间要求：
   - 绝对概率误差 $\max_i |p_i - p_i^{\text{oracle}}| < 10^{-6}$
   - LogSumExp 误差 $|\text{LSE} - \text{LSE}^{\text{oracle}}| < 10^{-6}$
5. **多路尺度不变融合（M5）**：
   $$\text{RRF}(d) = \frac{1}{k + r_{\text{BM25}}(d)} + \frac{1}{k + r_{\text{cal}}(d)}, \quad k = 60$$
6. **批量采买切版边界确定性裁定（M8）**：`CUTOVER_EDITION` 策略下，目标版次取版次全序键 `(effective_from, ledger_version)` 中严格新于钉住版次的最大者；切版条目下标
   $$b = 1 + \bigl(v_{\text{pinned}} \bmod \max(1, N - 1)\bigr), \quad 1 \le b < N$$
   其中 $N$ 为条目数、$v_{\text{pinned}}$ 为钉住版次的 `ledger_version`。下标 $< b$ 的条目沿用旧版，$\ge b$ 的条目整体采用新版（旧改写与新门控不得在同一条目混用）；`PIN_EDITION` 策略恒有 $b = \varnothing$。

## 3. 退化样本原因码与错误码表

| 错误码 / 原因码 | HTTP 状态 | 触发模块 | 含义 |
|---|---|---|---|
| `LEXER_INVALID_INPUT` | 422 | M1 | 空查询或超出有效范围的 AWG/截面积 |
| `SYNGRAPH_CYCLE_DETECTED` | 422 | M3 / M6 | 同义替换规则图存在有向环，附带 `cycle_path` |
| `OOD_REJECTED` | 200 (门控拒识) | M4 | 自由能或特征空间距离越界，或缺少有效线规语法 |
| `LOW_FLAME_DOWNGRADE_BLOCKED` | 200 (签发拦截单) | M4 | 候选阻燃等级、耐火时长、无卤或铠装属性低于请求 |
| `CALIBRATION_INPUT_INVALID` | 422 | M4 / M5 | 非有限 Logits 或空/不等长校准样本 |
| `EDITION_WINDOW_OVERLAP` | 409 | M6 | 半开区间 `[effective_from, effective_to)` 与现行有效版本重叠 |
| `OPTIMISTIC_LOCK_CONFLICT` | 409 | M6 | 提交的 `expected_version` 与 WAL 账本当前版本不一致 |
| `CACHE_SIGNATURE_STALE` | 412 | M3 / M7 | 下游缓存指纹 `(code_version, edition_id, config_hash, upstream_digest)` 与当前生效配置不符 |
| `BATCH_ORDER_NOT_FOUND` | 404 | M8 | 审计回读或恢复时指定的批量采买单号不存在 |
| `BATCH_ORDER_STATE_INVALID` | 409 | M8 | 批量采买单状态不允许该操作（如对失败单继续推进、重复开单） |
| `BATCH_POLICY_INVALID` | 422 | M8 | 切版策略不在 `{PIN_EDITION, CUTOVER_EDITION}` 或空批量/钉住版次不在账本 |
| `BLOCK_VOUCHER_DUPLICATE` | 409 | M8 | 同一拦截单凭证并发重复签发，唯一约束拦截并回退 |
