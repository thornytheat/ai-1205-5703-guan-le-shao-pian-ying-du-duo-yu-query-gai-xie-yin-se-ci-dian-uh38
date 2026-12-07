# 契约与数学规格说明（`musical_reed_query`）

## 1. 模块输入输出数据结构契约

| 子包 | 输入契约 | 输出契约 | 关键约束与退化码 |
|---|---|---|---|
| `reed_strength_lexer` | `raw_text: str`（支持 UTF-8 中法德英混排、组合变音符号、全角字符、Unicode 分数与 Emoji） | `LexedQuery`（含 `spans: tuple[LexedSpan, ...]`、`flags: tuple[LexicalAnomalyFlag, ...]`） | 每个 Span 同时给出 `[char_start, char_end)` 与 `[utf8_byte_start, utf8_byte_end)`；空输入返回 `EMPTY_INPUT` |
| `cane_cut_normalizer` | `(brand, cut, instrument, strength_value, mouthpiece_tip_mm, mouthpiece_facing)` | `NormalizedCaneProfile`（含 `stiffness_index`、`stiffness_band`、`compatible_tip_min/max_mm`、`mouthpiece_fit_score`） | 缺失字段或未知切口返回显式 `DEFAULT_*` / `UNKNOWN_BRAND_CUT` / `STRENGTH_CLAMPED` / `TIP_OPENING_*` 诊断码 |
| `mouthpiece_syngraph` | `(brand, cut, instrument, stiffness_index, mouthpiece_tip_mm)` + 图边集 `RewriteEdge` | `RewriteGraphResult`（含 `RewriteCandidate` 列表、`CycleDiagnostic`、`pruned_mismatch_count`） | 环图返回 `CYCLE_REJECTED` 与 `ERR_SYNONYM_CYCLE`；有效跨牌改写受 `max_stiffness_step`、`max_total_stiffness_drift` 与 `cut_style` 转移掩码约束 |
| `discontinued_lot_gate` | `(lot_code, sku_id, evaluated_at)` | `LotBlockDecision`（停产旧批次阻断单：`blocked`、`disposition`、`matched_window`、`overlap_detected`） | 所有时刻归一化为 UTC，严格执行半开区间 `[valid_from, valid_until)`，区间重叠标注 `OVERLAP_CONFLICT` |
| `timbre_logit_scorer` | `(target_timbre, target_stiffness, candidates, lexical_coverage)` | `TimbreScoreResult`（`calibrated_prob`、`free_energy`、`is_ood`、`ood_reason`） | 空候选返回 `EMPTY_CANDIDATES`，自由能或距离越界返回 `OOD_REJECTED` |
| `reed_dict_publisher` | `(edition_id, payload, expected_version)` 或 `rollback_edition(expected_version)` | `EditionDeployOutcome`（含 `invalidated_caches` 计数） | 版本号不匹配抛出 `ERR_STALE_VERSION_CONFLICT`（HTTP 409），含环词典抛出 `ERR_SYNONYM_CYCLE`（HTTP 422） |
| `reed_rewrite_ledger` | `RewriteLedgerRecord` / `EditionTransitionEvent` | `LedgerVerificationReport` 与审计序列 | 每条记录绑定 `prev_hash` 与 `entry_hash`（SHA-256），支持全链篡改检测与原子 JSON 快照导出 |
| `reed_batch_receipt` | 批次行集合（`raw_text` + `mouthpiece_tip_mm` + `mouthpiece_facing` + `target_timbre` + `requested_lot` + `evaluated_at`）与可选 `batch_id` / `performance_at` / `early_delivery_lead_minutes` / `max_rows` | `BatchReceipt`（`status`、`delivery` 裁决、`summary` 计数、逐行 `BatchRowReceipt` 含 `content_fingerprint` / `change_reasons` / `result` / `ledger_seq_id`） | 行指纹 `sha256(canonical(结论输入))`；同 `(batch_id,row_id)` 当前回执唯一；指纹变更即 `PENDING` 重跑并把旧尝试置 `SUPERSEDED`；未知批次 `ERR_BATCH_RECEIPT_NOT_FOUND`（HTTP 404），空批次 `ERR_BATCH_EMPTY`（HTTP 400） |

## 2. 核心数学公式与数值容限

1. **分段线性刚度映射与风口匹配**：
   - 品牌号数 $s$ 按各型号锚点 $\{(s_k, \kappa_k)\}$ 分段线性插值得到标准刚度指数 $\kappa \in [1.0, 5.2]$。
   - 兼容风口中心 $w_{\text{center}}$ 随 $\kappa$ 线性收窄，风口适配度定义为高斯核：
     $$\text{fit\_score}(w) = \exp\left(-\frac{(w - w_{\text{center}})^2}{2 (1.45 \cdot \Delta w)^2}\right)$$
2. **长度归一化束搜索评分**：
   - 对路径长度 $L$ 的累计对数分 $S_{\text{raw}}$ 应用 Wu 长度惩罚：
     $$S_{\text{norm}} = \frac{S_{\text{raw}}}{\left(\frac{5 + L}{6}\right)^\alpha}, \quad \alpha = 0.65$$
   - 仅当 $|\kappa_{\text{next}} - \kappa_{\text{prev}}| \le \Delta_{\text{step}}$、$|\kappa_{\text{next}} - \kappa_{\text{anchor}}| \le \Delta_{\text{drift}}$ 且乐器及 `cut_style` 转移合法时允许扩展。
3. **稳定 LogSumExp 与温度缩放 / 能量 OOD**：
   - 对任意实数向量 $z = (z_1, \dots, z_K)$，令 $m = \max_i z_i$：
     $$\text{LSE}(z) = m + \ln \sum_{i=1}^K \exp(z_i - m)$$
   - 相对 `Decimal(prec=60)` 参考实现误差上界：`atol < 1e-6`。
   - 自由能与预期校准误差（ECE）：
     $$E(z; T) = -T \cdot \text{LSE}(z / T), \qquad \text{ECE} = \sum_{b=1}^{B} \frac{|B_b|}{N} \left|\text{acc}(B_b) - \text{conf}(B_b)\right|$$
   - 当 $E(z; T) > \tau_{\text{OOD}}$ 或特征欧氏距离超过阈值或木管词法覆盖度 $< 0.25$ 时触发 `OOD_REJECTED`。

## 3. 退化样本与异常原因码

| 原因码 / 状态 | 触发条件 | 处理语义 |
|---|---|---|
| `ERR_SYNONYM_CYCLE` | 同义改写图存在多跳环或自环 | Tarjan SCC 阻断图加载与发版，返回 HTTP 422 与环路径 |
| `ERR_STALE_VERSION_CONFLICT` | 发版或回滚传入过期 `expected_version` | SQLite WAL 事务回滚，拒绝陈旧提交，返回 HTTP 409 |
| `BLOCKED_RECALL` / `DISCONTINUED_NO_REWRITE` | 批号处于 UTC 半开召回/停产窗口 | 生成停产旧批次阻断单并剔除不合规候选 |
| `OVERLAP_CONFLICT` | 同批号同 SKU 存在重叠有效时间窗 | 保留高优先级规则并在诊断信息中显式标记冲突 |
| `OOD_REJECTED` | 自由能超阈或非木管乐器查询 | 阻断高置信误放行，返回空推荐列表与拒识理由 |

## 4. 可续跑批查回执语义（`reed_batch_receipt`）

### 4.1 行内容指纹与失效

- 每行的结论输入规范化为 `{raw_text, mouthpiece_tip_mm, mouthpiece_facing, target_timbre, requested_lot, evaluated_at}`，经 `canonical_json_hash` 得到 `content_fingerprint`；其中硬度以词法器解析的 `strength_value` 形成 `strength_signature`，风口以归一化毫米值形成 `tip_signature`，音色偏好以小写去空白串形成 `timbre_signature`。
- 重传对账时，同一 `(batch_id, row_id)`：
  - 指纹相同且行状态为 `COMPLETED`：直接复用持久化回执与 `ledger_seq_id`，**不调用查询链、不追加审计记录**；
  - 指纹不同（硬度 / 风口 / 音色偏好或其他结论输入变更）：旧当前行结论立即失效（清空 `result`、回到 `PENDING`、`attempt+1`、记录 `change_reasons ∈ {strength, tip_opening, timbre_preference, other_input}`），旧尝试在 `batch_row_attempts` 中标记 `superseded_at_utc`，随后仅重跑该行并追加一条新的哈希链审计记录；
  - `PENDING / PROCESSING / FAILED` 行视为未完成，续跑时补齐；单行执行异常落为 `FAILED`（带 `error_code/message`）且不中断同批其他行，再次续跑自动重试。
- 当前回执表以 `PRIMARY KEY (batch_id, row_id)` upsert，保证重复续跑不产生重复行回执；审计账本只增不改，旧结论的审计记录保留在哈希链中。

### 4.2 交付裁决与汇总一致性

- 裁决输入：当前逐行状态、`now(UTC)`、`performance_at`（演出开始，支持 `Z`/偏移）、`early_delivery_lead_minutes`（策略默认 120）、`early_delivery_min_ready`（默认 1）。
- 规则（按序）：
  1. 全部行 `COMPLETED`（当前指纹）→ `DELIVER_FULL / DELIVER_FULL_BATCH`，整批交付；
  2. 存在未完成行且 `minutes_to_performance ≤ lead`（演出进入提前窗口；已过期时分钟数为负，同样立即放行就绪行）且可交付就绪行数 ≥ 最小值 → `EARLY_PARTIAL / RELEASE_READY_ROWS_EARLY`，只发布 `COMPLETED && deliverable` 的行；
  3. 在提前窗口但无满足最小数的就绪行 → `WAIT_FULL_BATCH / EARLY_WINDOW_BUT_NO_READY_ROWS`；
  4. 无演出时间或距演出仍超出提前窗口 → `WAIT_FULL_BATCH / WAIT_FOR_FULL_BATCH`，批次保持可续跑。
- 汇总计数严格由当前行回执聚合：`completed + waiting(PENDING/PROCESSING/STALE) + failed == total`；`passed_count ≤ completed_count`，任何 `PENDING/PROCESSING/FAILED/STALE` 行 `passed=false`。提前交付响应中的 `delivered_rows` 仅含就绪行 id，未完成项只进入 `pending_row_ids`。
- 不变量：相同批次输入（同 `batch_id` 与同指纹行集）补齐后，回执中每行 `result` 与 `pipeline.run_query` 同参（`record_ledger=False`）的业务结论逐字段一致，且 `summary` 各计数等于对应行状态的计数；重复续跑后审计 `QUERY_REWRITE` 条数等于“实际执行过的行版本数”（未变更行每版本恰好一条）。
