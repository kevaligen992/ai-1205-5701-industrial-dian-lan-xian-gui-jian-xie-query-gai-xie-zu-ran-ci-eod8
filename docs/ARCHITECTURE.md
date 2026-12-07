# 架构与核心设计 · cable_gauge_query

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：面向机电采购 AWG/截面积混写查询与阻燃耐火替代词典，提供 NFKC 偏移对齐词法器、Viterbi BIO 阻燃规整、无环同义改写 DAG、温度校准 OOD 与低阻燃错代拦截门、在线 Softmax 载流量排序，以及 WAL 乐观锁词典换版与跨模块缓存失效传播。
- **业务场景**：工业品搜索与电气采购系统工程师校验混写线规归一化、低阻燃错代拦截单签发、极端得分数值稳定及词典换版原子性。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| 线规混写词法器 (`awg_gauge_lexer`) | 解析全半角 AWG/截面积/多芯简写并保留原文字符跨度 | `src/cable_gauge_query/awg_gauge_lexer/contracts.py` `src/cable_gauge_query/awg_gauge_lexer/gauge_scanner.py` `src/cable_gauge_query/awg_gauge_lexer/service.py` | `tests/test_awg_gauge_lexer.py` |
| 阻燃耐火规整器 (`flame_grade_norm`) | 执行 Viterbi 合法 BIO 解码并映射四维阻燃安全格 | `src/cable_gauge_query/flame_grade_norm/contracts.py` `src/cable_gauge_query/flame_grade_norm/flame_mapper.py` `src/cable_gauge_query/flame_grade_norm/service.py` | `tests/test_flame_grade_norm.py` |
| 同义改写树 (`cable_syngraph`) | 检测同义规则环并按长度归一化束搜索生成改写树 | `src/cable_gauge_query/cable_syngraph/contracts.py` `src/cable_gauge_query/cable_syngraph/synonym_dag.py` `src/cable_gauge_query/cable_syngraph/service.py` | `tests/test_cable_syngraph.py` |
| 低阻燃错代拦截门 (`sheath_block_gate`) | 校准置信度、拒识 OOD 查询并签发低阻燃错代拦截单 | `src/cable_gauge_query/sheath_block_gate/contracts.py` `src/cable_gauge_query/sheath_block_gate/jacket_guard.py` `src/cable_gauge_query/sheath_block_gate/service.py` | `tests/test_sheath_block_gate.py` |
| 载流量匹配排序器 (`ampacity_match_scorer`) | 校准载流量裕度、RRF 多路融合与在线 Softmax 排序 | `src/cable_gauge_query/ampacity_match_scorer/contracts.py` `src/cable_gauge_query/ampacity_match_scorer/ampacity_calibrator.py` `src/cable_gauge_query/ampacity_match_scorer/service.py` | `tests/test_ampacity_match_scorer.py` |
| 词典换版账本 (`cable_dict_deploy`) | 以 WAL 乐观锁与半开区间校验发布/回滚词典并传播失效 | `src/cable_gauge_query/cable_dict_deploy/contracts.py` `src/cable_gauge_query/cable_dict_deploy/edition_ledger.py` `src/cable_gauge_query/cable_dict_deploy/service.py` | `tests/test_cable_dict_deploy.py` |
| 追踪审计日志 (`cable_trace_journal`) | 写入防篡改哈希链记录并核验上下游缓存指纹一致性 | `src/cable_gauge_query/cable_trace_journal/contracts.py` `src/cable_gauge_query/cable_trace_journal/journal_writer.py` `src/cable_gauge_query/cable_trace_journal/service.py` | `tests/test_cable_trace_journal.py` |
| 批量采买版次治理 (`batch_procurement`) | 钉住/裁定整单版次边界、断点续跑、拦截凭证唯一签发与审计回读 | `src/cable_gauge_query/batch_procurement/contracts.py` `src/cable_gauge_query/batch_procurement/cutover.py` `src/cable_gauge_query/batch_procurement/batch_store.py` `src/cable_gauge_query/batch_procurement/service.py` | `tests/test_batch_procurement.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 同义替换词典引入环路规则（如 `WDZA -> LSZH-A -> ZA-LSZH -> WDZA`）：展开前先做三色 DFS 环检测，返回 `CycleDetectedError` 与完整 `cycle_path` | `src/cable_gauge_query/cable_syngraph/synonym_dag.py:37` | `tests/test_cable_syngraph.py::TestCableSyngraph::test_cycle_detection_returns_explicit_cycle_path` |
| INV-02 | 新旧阻燃词典生效时间窗口发生重叠：按半开区间 `[effective_from, effective_to)` 判交并拒绝重叠提交，相邻边界放行 | `src/cable_gauge_query/cable_dict_deploy/edition_ledger.py:38` | `tests/test_cable_dict_deploy.py::TestCableDictDeploy::test_half_open_window_overlap_rejected_while_adjacent_allowed` |
| INV-03 | 并发管理端提交词典换版覆盖较新版本：WAL `BEGIN IMMEDIATE` 校验 `expected_version`，陈旧提交抛出 `StaleVersionError` | `src/cable_gauge_query/cable_dict_deploy/edition_ledger.py:148` | `tests/test_cable_dict_deploy.py::TestCableDictDeploy::test_optimistic_lock_rejects_stale_expected_version` |
| INV-04 | 候选打分 Logits 达到 ±500 极端量级：单趟在线 max-shifted LogSumExp/Softmax，相对 50 位 Decimal 基线误差 `<1e-6` | `src/cable_gauge_query/ampacity_match_scorer/ampacity_calibrator.py:17` | `tests/test_ampacity_match_scorer.py::TestAmpacityMatchScorer::test_extreme_logits_online_softmax_matches_decimal_oracle` |
| INV-05 | 未校准原始高 Logit 候选误放行分布外噪声查询：温度缩放校准降低 ECE，结合自由能与特征距离显式标记 `OOD_REJECTED` | `src/cable_gauge_query/sheath_block_gate/jacket_guard.py:161` | `tests/test_sheath_block_gate.py::TestSheathBlockGate::test_ood_query_triggers_explicit_rejection` |
| INV-06 | 全角数字、上标 `mm²`、组合音标与 Emoji 混排导致偏移错位：逐簇建立 NFKC 到原始字符串的 `[start, end)` 映射表，确保逐字回切吻合 | `src/cable_gauge_query/awg_gauge_lexer/gauge_scanner.py:49` | `tests/test_awg_gauge_lexer.py::TestAwgGaugeLexer::test_nfkc_fullwidth_combining_emoji_offsets` |
| INV-07 | 重复修饰词与对抗发射得分诱导非法 BIO 标签跳转：Viterbi 解码器施加合法 BIO 转移掩码，并对邻接重复词缀降权抑制 | `src/cable_gauge_query/flame_grade_norm/flame_mapper.py:182` | `tests/test_flame_grade_norm.py::TestFlameGradeNorm::test_viterbi_blocks_illegal_bio_transitions` |
| INV-08 | 词典换版或改写超参变更后下游仍复用陈旧缓存特征：换版同步清理 M3/M4/M5 缓存并生成四元组指纹，发现漂移抛出 `CacheStaleError` | `src/cable_gauge_query/cable_trace_journal/journal_writer.py:23` | `tests/test_cable_trace_journal.py::TestCableTraceJournal::test_cache_fingerprint_invalidates_on_config_or_edition_change` |
| INV-09 | 并发换版下同单口径分裂：开单钉住版次，`CUTOVER_EDITION` 由系统按 `(effective_from, ledger_version)` 确定性裁定条目边界，条目内 M3/M4/M5 整体同版并做一致性防御校验 | `src/cable_gauge_query/batch_procurement/cutover.py:24` | `tests/test_batch_procurement.py::TestBatchProcurementService::test_cutover_edition_catches_new_redline_at_system_boundary` |
| INV-10 | 中断恢复后合法查询被误判过期漂移：批量条目授权版次绑定传入哈希链核验，未授权痕迹才判陈旧，审计按单号范围过滤 | `src/cable_gauge_query/cable_trace_journal/journal_writer.py:180` | `tests/test_batch_procurement.py::TestBatchProcurementService::test_interrupted_order_resumes_without_stale_drift_judgement` |
| INV-11 | 并发拦截单凭证重复：`block_vouchers` 全局 UNIQUE 约束 + UUIDv5 确定性凭证号，重试返回原凭证不重复签发 | `src/cable_gauge_query/batch_procurement/batch_store.py:196` | `tests/test_batch_procurement.py::TestBatchProcurementService::test_concurrent_batches_each_get_distinct_voucher_credentials` |
| INV-12 | 审计回读整单版次与拦截去向：`BatchAuditReport` 回读钉住版次、切版裁定、每条目版次路由与全部凭证 | `src/cable_gauge_query/batch_procurement/service.py:434` | `tests/test_batch_procurement.py::TestBatchProcurementService::test_audit_readback_replays_whole_order_edition_and_interception_routing` |
