# 数据连接与集成：本期 12 项需求覆盖矩阵（DI-01..DI-12）

起草 2026-11-16，基线 commit `664165f3`（分支 `codex/dataset-pipeline-file-io`，本次规划调整前工作区干净）；同日修订于 `424921bd`（该提交只改文档，源码定位不变）。文中源码定位均于 2026-11-16 对当前代码静态复核；本文是**将来验收的标准**，不是完成报告：所有验收条款均未勾选，现有实现只如实分级，不把 README 描述、路由空壳或未被调用的源码算作需求完成。

**2026-11-17 登记**：S1 工程契约 v1 已冻结（[契约文档](data-integration-s1-dataset-contract.md)，满足 B2 开工门槛）；WP2.1（Webhook 租户隔离）/WP2.2（独立凭据密钥启动门槛）两项安全修复在**当前未提交工作树**完成并通过工程验收（[验收报告](data-integration-s1-security-acceptance.md)，GLM 编制执行 / Codex review）。本文对基线 `424921bd` 的缺口描述保持原状（基线事实）；涉及项已随文标注当前工作树状态。DI-01/DI-02 整项仍未完成，验收条款不因此勾选。

**2026-11-17 增登（WP3.1）**：**WP3.1（T8 决策支持）工程评估完成**（GLM 编制，Codex 两轮 review+最终局部条件复核）：[data-integration-wp3-1-t8-scheduling-assessment.md](data-integration-wp3-1-t8-scheduling-assessment.md)——A/B 两条链路接线差距、四方案比较、待裁决清单与 WP3.2 验收草案。**工程评估完成≠机制获批≠接线验收**：T8 仍未裁决（DI-03 管道调度不因此标完成），WP3.2 未实施、未验收，T2/T8 范围不变。提交状态更正：上述 S1/安全验收及此前规划登记**已随 `f4c6194ca93d2899162887bbde10ff4126fdf618` 提交并推送至 `origin/codex/dataset-pipeline-file-io`**，前段「未提交工作树」措辞保留为验收时点快照；WP3.1 评估为该提交之后新增，不包含在该提交中。

**WP3.2 工程实现与真实隔离验收完成（2026-11-17，本轮纳入分支提交；提交与远端状态以 Git 记录为准）**：用户已选 ADR-0037 CronJob→Kafka 本模块基线；GLM-5.3 初始实现，额度耗尽后 GPT-6.1 Sol 继续，Codex review。API/producer/CDC/Apicurio/canonical 产品及 V1–V8 均通过，见[隔离验收报告](data-integration-wp3-2-acceptance.md)、[决策记录](data-integration-t8-scheduling-decision.md)、[部署 profile](data-integration-wp3-2-deployment-profile.md)。非生产部署、默认 Off；生产 authorizer/DSN/Secret 等前置仍须满足。DI-03/B2 不整体关闭、manual F15 不全局关闭；T2 及其他 T 项、其它 WP 状态不变，WP3.3 不自动启动。历史 P0–P3.1 与原未决措辞保留为登记快照；T0 314–555 与各 WP 冻结估算、源版本均不变。

**交付库**：交付库已确定为 OpenFoundry，源码基线为 `424921bd`，无需再询问；按本仓的工程重估已完成（T0：**工程重估与复核完成 2026-11-17**，见「来源」）。路线图的「已有/补齐」和规模按「11-16 主干」粗查（`路线图.md` 第一阶段细点说明），所指仓库未确认；已核对当前仓库代码/依赖，未定位路线图所述对应实现（PipelineDef 定义、DuckDB 引擎接线、`packages/mcp-server`、紫鸟/noon/领星连接器），无法据此识别源规划主干。注意 main（`d7c40cf5`）的 [pipeline-build-service/README.md:43](../../services/pipeline-build-service/README.md) 出现「without DuckDB/DataFusion」字样（说明本仓 runtime 不依赖二者）——不能说相关文本全仓零命中，但它是描述性说明而非实现检出，也不据此认定源主干。路线图的现状、规模和日期在本仓只作参照，不转为承诺（承诺须交付负责人正式确认）；跨仓复用仍须先补源码位置、责任人和接口再定。

## 来源

- **版本**：需求库 `palantir-research` 钉住 `c8588e03c089ba248f2d273dd3311d23ec5d8b2b`（2026-11-16 复核时其工作区另有 `README.md` 改动与未跟踪的 `knowledge-base/design/`，均不涉及 `_index/`）。需求点以条目键引用：`裁剪标签.json` 的 `units` 与 `路线图.json` 的 `items` 共用同一键，形如 `data-integration::Building pipelines`，细点形如 `data-integration::Building pipelines>>Pipelines on unstructured data`；DI-12 的键为 `data-integration::page::/foundry/data-integration/foundry-s3-api/`。文中行号只作辅助定位，产品重新导出后可能漂移；规模、依赖和时间窗以 `路线图.json` 的 `items` 为准。
- 需求与优先级（主依据，完整 base）：`/Volumes/ExternalSD/projects/palantir-research/knowledge-base/_index/` 下 `裁剪汇总.md`（「数据连接与集成」227-238 行原始 12 项顺序，DI-01..DI-12 与之一一对应）、`裁剪标签.json`（标注原始数据）、`裁剪判据.md`（定稿 v4）。
- 阶段与规模：同目录 `路线图.md` / `路线图.json`——阶段、规模、依赖和时间窗以 `路线图.json` 的 `items` 为准；`路线图.md` 仅作人读说明并含第一阶段细点现状粗查表。当前裁决期限表只能作为按原路线图倒推的目标日期；T0 重估和工作量复核完成前，不转成本仓硬承诺。
- 官方原文（完整 base，与本仓不同 repo）：`/Volumes/ExternalSD/projects/palantir-research/knowledge-base/docs/foundry/` 下 `dataset-preview/time-travel/en.md`、`dataset-preview/csv-parsing/en.md`、`microsoft-excel/transforms-excel-parser/en.md`、`data-integration/foundry-s3-api/en.md`、`health-checks/checks-reference/en.md`、`maintaining-pipelines/recommended-health-checks/en.md`。
- 本仓架构决策：调度相关 ADR-0025（自研调度器退役）与 ADR-0037（Accepted，Foundry 式编排，第 23-25 行把 ADR-0025 的替代机制改为 K8s `CronJob`→Kafka 事件，不用 Temporal `ScheduleClient`），见 T8。
- 本仓证据入口：[business-platform-implementation-plan.md](business-platform-implementation-plan.md)（历史验收章节）；P1 最终验收 [2026-11-13-build-http/summary.md](../../tools/smoke/business-platform-p1/results/2026-11-13-build-http/summary.md)（9 PASS、60 包单测、26 项必需 PG16；更早的 p1-mainline-baseline 是 7/0/1 未覆盖时点，不混用）；P2 最终封存 [FINAL-BRIEF.md](../../tools/smoke/business-platform-p2-6/results/w9/final-seal-attempt1/FINAL-BRIEF.md) 及同目录批准 seal/terminal；P3.1 为计划历史章节 + 仓库内测试（commit `664165f3` 为代码定位；`/private/tmp` 报告为本机临时证据，不视为入仓闭包）。
- **证据存放与可移交性**：上述 P1/P2 的 `tools/smoke/**/results/` 归档是**本机工作树文件，非 Git 跟踪**（`git ls-files` 无输出，`.gitignore` 第 92 行 `/tools/smoke/**/results/` 命中），fresh clone 不自带，获取位置=本机该路径；源码/测试/fixture/验收工具脚本在 Git 内。历史验收结论仍有效，本矩阵引用时均已注明获取位置；不复制归档、不改 ignore、不将其纳入提交。
- **T0 重估**：[data-integration-openfoundry-t0-reestimate.md](data-integration-openfoundry-t0-reestimate.md)（2026-11-17 **工程重估与复核完成**：编制 GLM-5.3、工程确认 Codex，12 项实际 review 及算术/范围/依赖复核通过）。12 项按本仓证据的 bottom-up 工程人日区间（已知必做合计 314–555）+替代情景/未知量单列；源路线图任务点/日期仅作参照不换算；估算不构成产品/架构裁决或交付负责人的人日/日期承诺，不替代本矩阵验收标准。

## 证据分级

| 级 | 含义 |
| --- | --- |
| A | 历史真实验收：明确验收范围与结果的验收档或计划文档内验收记录。物证分两类：计划文档记录（Git 跟踪）与 `tools/smoke/**/results/` 本机归档（**非 Git 跟踪、fresh clone 不自带**，须注明获取位置）；源码/测试/验收工具在 Git。源码 commit 本身不构成 A |
| B | 源码存在且有单测/类型定义，但未进入真实验收链 |
| C | 部分实现或未接线：catalog 声明、planned 标记、adapter 未注册、handler 壳 |
| D | 未核实/待盘点（含有限检索未定位——**不推定全无**，他组声明亦入此级） |
| E | 本仓确认无实现（须以盘点为前提，本期需新建） |

## 总览

| ID | 需求点（裁剪汇总顺序） | 优先级 | 路线图阶段 | 当前结论 |
| --- | --- | --- | --- | --- |
| DI-01 | Core concepts | P0 | 1 | 数据集/构建已验收，定时限于同步链调度；健康检查概念未验收（他组声明待对接）；Views 有元数据接口无 SQL 物化；Iceberg/Media sets 独立后续、Virtual tables/Views 建议后挪，冲突待对齐 |
| DI-02 | Data Connection | P0 | 1 | 普通 NDJSON 事务上传已验发布、坏行拒绝及租户隔离；REST 与三种通用快照源已有发布下载证据，电商三个仍待真实批次对账。见 DI-02 八源盘点。 |
| DI-03 | Building pipelines ★ | P0 | 1 | 管道=代码已定（d769）；轻量执行链已验收但无聚合/窗口/反连接；管道调度仅源码单测且机制待 T8；非结构化细点（CSV/JSON 推断）为 P2 |
| DI-04 | Maintaining pipelines | P1 | 1 | 健康检查仅 4 枚举+形态上报，无真实数据求值；「6 类」与官方 5 类映射待定 |
| DI-05 | Pipeline Builder Expressions ★ | P1 | 1 | 标量签名目录与求值子集并存且不一致；需清单核对，不做官方 338 全量 |
| DI-06 | Pipeline Builder Transforms | P1 | 1 | 01–24 已完成功能验收，25（UDF）待产品决定；三项新增变换已验轻量路径 |
| DI-07 | Data Lineage | P1 | 2 | 服务/前端/发布侧写入已有；NodeKind 仅 3 类；nodes/relations 有 PG 表与接线，read-model 默认内存；组织/项目隔离未验收；生产事件接线缺 |
| DI-08 | Dataset Preview | P1 | 1 | 预览参数仅 limit/offset/format；Time Travel 有 ts/txn 原语未接到预览；CSV 参数固定（本项负责持久化解析配置）；SQL 相关能力的关闭条件待 T9 |
| DI-09 | SQL in Foundry | P2 | 4 | FlightSQL 真实现+远程 delegate；本地查询引擎仅 literal SELECT；Dataset 与 Ontology 双侧整项目标未动工验收 |
| DI-10 | Pipeline Builder ★ | P2 | 1 | 画布与编辑器仍在，readonly 策略有差距；需保留节点查看/真预览 |
| DI-11 | Microsoft Excel | P2 | 1 | P3.1 普通上传已验收≠管道 Excel Parser；raw Excel 管道变换在本仓无实现（E），分批范围待裁 |
| DI-12 | S3-compatible API | 本期做·优先级未定（路线图暂按 P2） | 4 | 本仓无对外 S3 兼容端点（E，`424921bd` 全仓盘点）；需新建；不依赖 Iceberg 上线 |

★ = 需关注（做法与 Palantir 不同，d769：管道与表达式由研发写代码，画布只读，配置台不做编辑）。

---

## DI-01 Core concepts（数据集、构建、定时、健康检查概念）

**优先级/阶段**：P0 / 阶段 1（规模 L，路线图排 11-23~11-30，做法「补齐」）。细点 11 项，顺序照官方：Datasets、Streams、Media sets、Branching、Builds、Schedules、Health checks、Iceberg tables、Virtual tables、CDC、Views。

**本期范围**：数据集、构建、定时、健康检查这套概念照官方立；流（Streams）后续。**范围冲突按细点区分（待对齐 T1）**：Media sets 与 Iceberg tables 各有独立需求点标「后续」；Virtual tables 与 Views 无独立后续条目，是路线图第一阶段细点「建议往后挪」；另有 `data-integration::Data Connection>>p:Add virtual tables to a Marketplace product` 标「后续：随虚拟表一起后续」（`裁剪汇总.md:303`），说明产品倾向虚拟表后续，但这条标注挂在 Data Connection 下，不是 Core concepts 细点的例外。按 `裁剪判据.md` 第五节第 2 条，细点例外须写进上级关注点，而 Core concepts 关注点目前只例外了 Streams。因此在源标注统一前，四项形式上仍跟上级（P0），**不得当作已批准延期**；四者的裁决需产品/路线图给出，本矩阵不代决。

**已有实现与证据**：
- A：Datasets——DVS 数据集/分支/事务/版本模型与租户隔离（P1 最终验收 [summary.md](../../tools/smoke/business-platform-p1/results/2026-11-13-build-http/summary.md)）；发布时版本/文件索引/血缘同事务原子写入 [publish.go:208](../../services/dataset-versioning-service/internal/repo/publish.go)。
- A：Builds——Build/Job 分库 HTTP 流程与取消/补偿（P1.5，同上 summary 9/9）。
- A（限定）：Schedules——仅 Connector REST snapshot 同步链的 cron 调度已验收（P2.4，见计划历史章节）；管道自身调度归 DI-03；P2.4 是对 ADR-0025 的限定例外（计划 P2.4 章节），明确不是通用调度框架，平台调度机制见 T8。
- D（他组声明待对接）：Health checks 概念的数据侧基础「数据停更按店通知」（G-09）只有路线图「已有/理顺」标签，本仓未核对，不作为已验收证据；类型映射见 DI-04。
- B：Branching——DVS main/feature 分支读写（P1.5 验收含非 main 分支）；数据集分支与全局分支（BR-01..26，开发者工具链）的边界待对齐。
- B：Views——view/schema 元数据读写与按 ts/txn 取视图已实现（[views_schema_preview.go:116](../../services/dataset-versioning-service/internal/handlers/views_schema_preview.go)、[parity.go:1266](../../services/dataset-versioning-service/internal/repo/parity.go)），DVS README「views 未做」的说法已过期；但 `RefreshDatasetView`（[parity.go:1236](../../services/dataset-versioning-service/internal/repo/parity.go)）目前主要刷新时间戳——有元数据接口不等于 SQL 物化。
- C：Virtual tables——连接注册查询会拼虚拟表响应（[registrations.go:457](../../services/connector-management-service/internal/handlers/registrations.go)、`:517`），无 `sample_rows` 时生成 `selector`/`row_number` 假行（`:528`），不读真实源。
- C：Iceberg——`services/iceberg-catalog-service` 有实质源码、ADR-0041 为设计决策，均未纳入本轮已核对验收链（现存设计/待接线，不等于上线；亦不断言全无相邻能力）。
- C：CDC——[applier.go:335](../../services/ingestion-replication-service/internal/reconcile/applier.go) 构建Debezium PostgreSQL 连接器的 Strimzi CR，未纳入本轮已核对验收链。
- D：Media sets——`services/media-sets-service` 有实质源码目录，未纳入本轮已核对验收链，接线与能力未核实。
- 后续（不在本期）：Streams。

**缺口**：T1 裁决（区分「独立后续」与「建议后挪」两类）；Views 物化语义；CDC 真实链路或明确后续；Media sets 与「CSV/JSON 结构推断不扩成 PDF/图片 Media sets」的边界（后者归 DI-03）。

**前置依赖/协作边界**：健康检查概念与可观测性组共用类型口径；Branching 与全局分支协作；Iceberg 关联 ADR-0029/0041 决策（架构组）。

**验收标准（将来，未勾选）**：
1. 11 个细点逐项落「照官方概念对齐」状态表：概念在代码/文档中的对应物、名称是否照官方、结论（本期/后挪/后续），经产品确认。
2. T1 裁决后：留在本期的细点各有可运行证据或验收记录；后挪/后续的细点在矩阵更新中有明确决定编号。
3. Views：按裁定的物化语义有真实查询验收（若裁定仅保留元数据接口+时间戳刷新，则写入状态表并如实表述）。
4. CDC：一条真实变更→数据集可见链路的端到端验收，或产品明确后续的记录。
5. Builds/Schedules 概念命名与官方对齐核对（Build/Job/Schedule 术语表落盘）。

## DI-02 Data Connection（连接目录与连接器）

**优先级/阶段**：P0 / 阶段 1（规模 L，12-07~12-14，「补齐」；24 细点）。已有基础：连接独立应用、统一连接目录（G-15，d740，他组规划声明）。

**本期范围**：统一连接目录与连接安全；本期连接器=电商三个（Amazon 经紫鸟、noon、领星）+通用**五个**（文件上传、REST、S3、PostgreSQL、MySQL）（产品 11-15 定）。细点裁决：Webhooks（4 页）本期 P1=动作触发后调外部系统的出站通道；Agents/agent worker、Listeners（HTTP/WS/Email）、Exports、OIDC、外部代码直连均后续；Legacy 文档不做。

### 八个来源的验收盘点（2026-12-03）

盘点基线为 `ed1342fbb`。本节对应验收标准 1。表中“脚本覆盖”表示仓内有该断言；“实测”对应已完成的指定批次。S3 隔离与坏行重同步已在盘点基线补跑，PostgreSQL 隔离与撤权重同步在 `f30056495` 补跑，其余项目沿用已登记的批次。

| 来源及源端 | 发布、只读下载、行值与哈希 | 租户隔离 | 失败不发布半成品 | 剩余缺口与证据 |
| --- | --- | --- | --- | --- |
| 普通文件上传 · 本地 NDJSON、CSV | #128 页面显式发布唯一 v1；只读账号按事务下载 119 字节，两行订单与 SHA-256 匹配 | #129 合并后，B 对 A 的版本、事务文件列表、下载均收到 404，A 再读同一文件 | #129 第 2 行与第 4601 行损坏均在创建前拒绝，两个 POST 计数均为零，原 v1 可读 | **普通页 NDJSON 事务模式已验收。** NDJSON 的首次构建与输入升版后重跑见[固定版本联调](#ndjson-pipeline-pin)。 默认直接上传返回 201；CSV 的正常发布、回执重试、租户隔离和坏行修正见[同页验收记录](#csv-transactional)，下游构建见[固定版本联调](#csv-pipeline-pin)。Excel 的历史验收范围另见下文。[脱敏结果](evidence/di-02/ndjson-upload.json) |
| REST · 本地 HTTP 订单源 | 同一来源和同步任务先用原 Bearer 发布 v1，更换已保存的凭据后发布 v2；源端逐请求核对凭据，两版各含两行订单 | B 经网关查版本、分别列出两笔事务的文件、按两个已知文件 ID 下载，五次均为 404 | 目标拒绝当前凭据后，同步失败；仍为两个版本、两个事务文件，A 只读账号按两笔原事务回读，文件 ID、字节和 SHA-256 各自一致 | `eb1564c32` 同批次通过。固定 v1 的下游构建见[REST 订单联调](#rest-pipeline-pin)。[脱敏结果](evidence/di-02/rest-bearer-rotation.json) · [P1 用例](../../tools/smoke/business-platform-p1/smoke/smoke.py) |
| S3 · 本地 RustFS | 普通向导在 `2388f7d73` 实测同键覆盖、发布 v2、只读按原事务回读 v1；两版哈希与各自回执一致 | 本轮 B 经同一网关查版本、列事务文件、按文件 ID 下载均为 404 | 本轮破坏第二行后重跑原同步失败，版本和事务文件均仍为一项，A 按原事务回读字节相同 | 普通向导的隔离和坏行保旧已验收。下游构建见[Pipeline 固定版本输入验收](#s3-pipeline-tenant)。[同批次结果](evidence/di-02/s3-isolation.json) · [WP2.3 用例](../../tools/smoke/data-integration-wp2-3/orders.py) |
| PostgreSQL · 独立 PostgreSQL 16 源库 | 普通向导在 `2388f7d73` 实测更新一行后 v2 与原 v1 的文件、订单和哈希 | 在 `f30056495` 的同一批次，B 经网关查询 A 的版本、事务文件及下载均为 404，无重定向 | 撤销测试源账号对 `sales.orders` 的 SELECT 后直接读表被拒；原同步失败，无新版本和事务文件。A 按原事务回读的文件 ID、109 字节与 SHA-256 均一致 | Chromium 普通向导、独立 PG16 源库、真实连接器和网关，租户身份由本地夹具签发。下游构建见[Pipeline 固定版本输入验收](#postgresql-pipeline-pin)。[同批次结果](evidence/di-02/postgresql-isolation.json) · [WP2.5 用例](../../tools/smoke/data-integration-wp2-5/orders.py) |
| MySQL · 独立 MySQL 8.4 源库 | 普通向导注册 sales.orders 后，同一同步任务发布 v1；订单 0007 的金额由 1255 改为 1742 后发布 v2 | B 经网关查版本、分别列两笔事务的文件、下载两个已知文件，五次均为 404 | 撤销源账号 SELECT 后同步失败，仍为两个版本、两个事务文件；A 的只读账号按两笔原事务逐一复核文件 ID、字节和 SHA-256，均与各自首次下载一致 | 在 `f30056495` 同批次验收通过。下游构建见[Pipeline 固定版本输入验收](#mysql-pipeline-pin)。[脱敏结果](evidence/di-02/mysql-isolation.json) · [MySQL 夹具](../../tools/smoke/data-integration-wp2-4/orders.py) |
| 领星 · 合成商品批次 | 真实 S3、Dataset、Pipeline 发布并回读 mock 商品，按 SKU、成本和哈希对账 | 其他租户的 schema、固定输入读取被拒 | 分页失败、源删除、同键冲突保留先前发布 | 缺授权真实导出、批次归属与字段对账。[商品验收](../../tools/smoke/data-integration-wp2-8/README.md) |
| noon · 合成订单行 | mock 快照进入真实服务，固定版本下载并核对价格和哈希 | 已有跨组织输入拒绝及原租户回读记录 | 第二批不可用或输入被拒时零下游发布 | 缺真实抽取批次及逐行对账。[订单验收](../../tools/smoke/data-integration-wp2-8/noon/README.md) |
| Amazon 经紫鸟 · 合成月结 CSV 及交付记录 | 真实服务校验长度与哈希，按发布版本回读并核对交易行 | 已有他组织读取数据集、事务、文件的拒绝记录 | 文件长度不符拒绝交付，输入拒绝后最后成功版本可读 | 缺授权 Transaction View 文件、实际列布局及交付记录对账。[月结验收](../../tools/smoke/data-integration-wp2-8/amazon/README.md) |

#### 八源复核（2026-12-06，盘点基线 `a1e4dd36a`）

本轮按 DI-02 原验收标准 1–5 核对仓内记录。上表提供源端发布、租户隔离、失败保旧和下载证据入口。下表列出各用例实际执行的版本，本轮未重跑服务。

| 来源 | 实测基线与回读结果 | 标准 1 的状态 |
| --- | --- | --- |
| 普通上传（一个来源，两种格式） | CSV 错配与跨租户拒绝见 `84dcd8f68`、`fc0a0c93e`，NDJSON 见 `3a9818347`、`850ddfc45`。两种格式均按原事务下载并核对订单、文件 ID 与哈希。 | 已覆盖普通页事务上传、坏行拒绝及隔离。 |
| REST | `eb1564c32` 更换凭据后发布两版并按事务回读。错配与跨租户拒绝见 `b6f2f4741`、`6bebfc1ef`。 | 本地 HTTP 源的发布、隔离和失败保旧均有记录。 |
| S3 | `ed1342fbb` 核对坏行重同步及原文件。跨租户、错配与原输出下载见 `3191acbe4`、`d8e428322`。 | 本地 RustFS 实际对象已覆盖。 |
| PostgreSQL | `f30056495` 撤权后按原事务回读。Pipeline 跨租户、错配及原文件回读见 `abe64153a`、`1e1f0b25c`。 | PostgreSQL 16 源表已覆盖。 |
| MySQL | `f30056495` 撤权后按两笔事务回读。Pipeline 跨租户、错配及原文件回读见 `eba829261`、`1112ce144`。 | MySQL 8.4 源表已覆盖。 |
| 领星商品 | `05699aafc` 的合成清单关联上游批次、原件摘要和商品事务，验证重复交付及原事务下载。 | 待获授权的脱敏导出、批次归属及可关联的 SKU 和成本，逐 SKU 对账。 |
| noon 订单行 | `98f780a2b` 的双店合成订单核对店铺、行键和报价，`33d9b0c53` 记录输入拒绝后原产物回读。 | 待获授权的订单行批次，保留店铺、item_nr、offer_price 和币种，逐行对账。 |
| Amazon 经紫鸟月结 | OpenFoundry `12072542b` 与 Core `c6684d0bb` 核对合成 Transaction View 原件、交付登记及按事务下载。 | 待获授权的原 CSV 与对应交付登记，核对店铺、站点、月份、列布局、文件字节及交易行。 |

**其余条款。** 标准 2 的三个来源均已有 WP2.7 实现位置与交接映射，见本文各来源小节。标准 3 的出站 Webhook 已有 WP2.1 的 29/29 项真实 HTTP 与 PostgreSQL 验收。标准 4 的四类来源已完成本地凭据复验，见[证据汇总与生产待办](#di02-standard4-review)。标准 5 的同部署复验见下文。

**标准 5 收尾验收（基线 `f3042488d`，#164 合入 develop）。** 本机 Docker 部署的在线目录返回 33 个类型。真实浏览器的普通「新建数据源」页隐藏 `postgres` 别名后显示 32 张卡片；逐项比对名称、说明、可用状态和出现次数，全部一致。5 张可选卡片为 PostgreSQL、MySQL、Amazon S3、Kafka 和 REST API。可选表示可进入向导，不代表已验证外部来源连通性。

用同一租户预置 #163 的 12 类及 #164 的 4 类来源。16 个详情页均可打开，能力接口均返回 `supports_connection_testing=false`，页面均显示不可用说明，连接测试按钮可见且禁用。Kafka 正对照的能力为 true，按钮可点击，实际连接本地 Kafka 3.7.1 成功。该部署的普通目录与上述详情页验收通过。浏览器身份由测试夹具提供，未验收其他部署、生产连通性或业务同步。[同部署逐项结果](evidence/di-02/catalog-and-detail-capabilities.json)

**MySQL 凭据专项复核（2026-12-06，基线 `a1e4dd36a`）。** 本地普通向导保存一次性密码后同步成功，锁定源账号后同一同步任务失败。成功运行 `d59123dc-2def-4728-be11-3fb020105b48`，认证失败运行 `1fa67efa-2e3b-49d9-b17b-e16090795c64`。检查的 11 个公开响应、详情页正文和连接器日志（2 行、443 字节）均未出现明文测试密码。

网关归因复核使用同一批次的启动参数和日志计数。成功与失败请求均经真实网关，验收时间窗内 Docker stdout/stderr 为 0 行、0 字节。网关的进程日志使用 stdout。API 请求经审计中间件处理，只有配置 NATS 发布器时才尝试向 `of.audit.gateway` 发布事件。发布器为空时，中间件在下游返回后直接结束；启动及代理异常的进程日志不提供逐请求样本。本次夹具未传入 `OF_NATS_URL` 或挂载网关配置，默认 `nats_url` 为空。结论为**当前部署未产生逐请求日志，网关日志脱敏未验证**。未改变部署配置或重复执行同步，启用 NATS 的环境仍需用实际事件验证。[配置默认值](../../services/edge-gateway-service/internal/config/config.go) · [发布器初始化](../../services/edge-gateway-service/internal/server/server.go) · [逐请求审计实现](../../services/edge-gateway-service/internal/middleware/audit.go) · [进程日志出口](../../libs/observability/logging.go)

**MySQL 凭据专项复核补验（启用 NATS，实测基线 `698e30627`）。** 本地网关连接 NATS JetStream 2.10.29。在保存一次性测试密码前订阅 `of.audit.gateway`，先用目录请求确认能收到对应事件。使用已保存的凭据同步成功，随后锁定同一 MySQL 读取账号，确认直接读取被拒，再次同步因连接失败而结束。两次触发均返回 HTTP 202；通过各自运行 ID 回读终态，并分别按请求 ID 匹配触发与回读的网关事件。

采集窗口内共检查 17 条完整事件 JSON，合计 12,273 字节，包含保存凭据的请求。逐条检查均未发现一次性 MySQL 明文密码。本结论仅覆盖本次本地部署、主题与采集窗口。归档的[脱敏事件索引](evidence/di-02/mysql-nats-gateway-audit.json)保留请求与事件的关联、字节数和摘要，不含原始消息或凭据。

**标准 4 · S3 凭据的网关审计事件（实测基线 `567e59d55`）。** 在本地 RustFS 和 NATS JetStream 2.10.29 部署中，先订阅 `of.audit.gateway`，用目录请求确认能收到事件，再通过普通向导保存有效密钥并同步发布 v1。在同一来源保留 access key ID，仅将 `secret_access_key` 换成无效值。同一订单对象用两把密钥直接读取分别返回 HTTP 200 和 403。重跑同步时 `GetObject` 返回 HTTP 403，失败前后的版本清单均只有 v1，事务 ID 未变。

两次凭据保存、两次同步触发和两次终态回读均按请求 ID 匹配到独立的网关事件。两个触发请求均返回 HTTP 202，同步结果由各自运行的终态回读确认。采集窗口内 16 条完整事件 JSON 共 11,641 字节，有效和无效测试密钥的明文命中数均为零。[脱敏事件索引](evidence/di-02/s3-nats-gateway-audit.json)中每条事件的 `key_matches` 依次对应有效、无效密钥。结论仅覆盖本次部署、主题和采集窗口。

**S3 公开 JSON 与 Connector 服务日志（实测基线 `ea4f68970`）。** 在本地 Docker 部署中，用同一 S3 来源和同步任务核对了凭据保存、来源详情、凭据列表、同步触发及终态回读的公开 JSON，并扫描对应时间窗内 Connector 容器带时间戳的 stdout/stderr。有效密钥使订单发布为 v1。保持 access key ID 与对象键不变，仅换存无效的 `secret_access_key` 后，RustFS 对同一对象的直接读取由 HTTP 200 变为 403，同步以 `S3 GetObject returned HTTP 403` 失败。只读账号回查仍只有原事务的 v1。

| 同步场景 | 公开 JSON 响应 | Connector 日志 |
| --- | --- | --- |
| 有效密钥 | 8 项，3,421 字节 | 1 行，223 字节 |
| 无效密钥 | 6 项，2,434 字节 | 1 行，220 字节 |
| 合计 | 14 项，5,855 字节 | 2 行，443 字节 |

上述响应和日志中，两把测试密钥的明文命中数均为零。[脱敏响应索引与日志计数](evidence/di-02/s3-public-json-connector-logs.json)中的 `hits` 依次对应有效、无效密钥。结论限于本次部署、响应和采集窗口。本批未启用 NATS。

**标准 4 · REST 订单 Bearer 令牌的网关审计事件（实测基线 `9bc8ab92f`）。** 在本地 NATS JetStream 2.10.29 部署中，先订阅 `of.audit.gateway` 并用目录请求确认采集。订单来源通过 `secret_ref=oauth_token` 引用已保存的凭据。使用有效令牌时，测试订单服务两次返回 HTTP 200，同步发布 v1。同一来源换存无效令牌后，订单服务返回 HTTP 401，同一同步任务失败。只读账号回查的版本清单仍只有 v1，事务 ID 未变。

两次凭据保存、两次同步触发和两次终态回读均按请求 ID 匹配到独立的网关事件。采集窗口内检查了 11 条完整事件 JSON，共 7,441 字节，两枚测试令牌的明文命中数均为零。[脱敏事件索引](evidence/di-02/rest-bearer-nats-gateway-audit.json)中的 `token_matches` 依次记录有效、无效令牌的命中数。结论限于本次部署、主题和采集窗口。

**REST 订单来源的公开 JSON 与 Connector 日志（实测基线 `f356a6876`）。** 同一来源通过 `secret_ref=oauth_token` 使用有效令牌，订单服务两次返回 HTTP 200，首次同步发布 v1。只替换为无效令牌后，订单服务返回 HTTP 401，同步失败。只读账号回查仍只有原事务的 v1。

两轮均检查了凭据保存、来源详情、凭据列表、同步触发和终态回读的公开 JSON，并扫描对应时间窗内 Connector 容器带时间戳的 stdout/stderr。

| 同步场景 | 公开 JSON 响应 | Connector 日志 |
| --- | --- | --- |
| 有效令牌 | 8 项，5,027 字节 | 1 行，223 字节 |
| 无效令牌 | 6 项，3,259 字节 | 1 行，220 字节 |
| 合计 | 14 项，8,286 字节 | 2 行，443 字节 |

上述响应和日志中，两枚一次性 Bearer 令牌的明文命中数均为零。[脱敏响应索引与日志计数](evidence/di-02/rest-public-json-connector-logs.json)中的 `hits` 依次对应有效、无效令牌。本批未启用 NATS。

**标准 4 · PostgreSQL 订单来源密码的网关审计事件（实测基线 `382709c75`）。** 本地网关连接 NATS JetStream 2.10.29。保存密码前先订阅 `of.audit.gateway`，用目录请求确认采集。有效读取密码使 `sales.orders` 首次同步成功并发布 v1。保持主机、账号和表不变，只替换密码后，同一同步任务失败，源库新增一条该账号的密码认证失败记录。只读账号回查仍只有 v1，事务 ID 未变。

两次凭据保存、两次同步触发和两次终态回读均按请求 ID 匹配到独立事件。采集窗口内检查了 11 条完整事件 JSON，共 7,440 字节，两枚一次性测试密码的明文命中数均为零。[脱敏事件索引](evidence/di-02/postgresql-nats-gateway-audit.json)中的 `password_matches` 依次记录有效、无效密码的命中数。结论限于本次本地部署、主题及采集窗口。

**同一 PostgreSQL 来源的公开 JSON 与 Connector 服务日志（实测基线 `af21b4c55`）。** 在本地 Docker 部署中分别保存有效和无效的读取密码。两条路径均核对凭据保存、来源详情、凭据列表、同步触发及终态回读的公开 JSON，并扫描同一时间窗内 Connector 容器输出的带时间戳日志（stdout/stderr）。有效密码使 `sales.orders` 发布 v1；替换为无效密码后，源库新增一条认证失败记录，只读回查仍只有原事务的 v1。

| 同步场景 | 公开 JSON 响应 | Connector 日志 |
| --- | --- | --- |
| 有效密码 | 8 项，3,400 字节 | 1 行，223 字节 |
| 无效密码 | 6 项，2,434 字节 | 1 行，220 字节 |
| 合计 | 14 项，5,834 字节 | 2 行，443 字节 |

上述响应和日志中，两枚一次性密码的明文命中数均为零。[脱敏响应索引与日志计数](evidence/di-02/postgresql-public-json-connector-logs.json)中的 `hits` 依次对应有效、无效密码。结论限于本次部署、响应及采集窗口。本批未启用 NATS；网关事件沿用上一批的独立记录。

#### 标准 4 收尾盘点（2026-12-07） {#di02-standard4-review}

**本地逐源复验通过。** 各来源的公开 JSON、Connector 容器日志和网关 NATS 事件按各自实测提交与采集窗口核对，所查凭据的明文命中数均为零。MySQL 的失败场景通过锁定读取账号触发，检查同一枚密码；其余三类分别检查有效和无效两枚测试凭据。

| 来源 | 公开 JSON | Connector 日志 | 网关 `of.audit.gateway` 事件 |
| --- | --- | --- | --- |
| MySQL | 11 项，另查详情页正文 | 2 行，443 字节 | [17 条，12,273 字节](evidence/di-02/mysql-nats-gateway-audit.json) |
| S3 | [14 项，5,855 字节](evidence/di-02/s3-public-json-connector-logs.json) | 2 行，443 字节 | [16 条，11,641 字节](evidence/di-02/s3-nats-gateway-audit.json) |
| PostgreSQL | [14 项，5,834 字节](evidence/di-02/postgresql-public-json-connector-logs.json) | 2 行，443 字节 | [11 条，7,440 字节](evidence/di-02/postgresql-nats-gateway-audit.json) |
| REST 订单 | [14 项，8,286 字节](evidence/di-02/rest-public-json-connector-logs.json) | 2 行，443 字节 | [11 条，7,441 字节](evidence/di-02/rest-bearer-nats-gateway-audit.json) |

**独立密钥启动门控已通过工程验收。** [WP2.2 验收报告](data-integration-s1-security-acceptance.md)记录了 11/11 项二进制启动检查。生产模式缺少独立 `CREDENTIAL_ENCRYPTION_KEY` 时，进程在连接数据库前拒绝启动。空白、长度错误或等于旧 JWT 派生值的密钥也被拒绝；配置合规密钥的生产模式正对照通过健康检查。

- [ ] **独立待办：核验实际生产部署配置。** 在具备授权访问条件后，核对运行中 Connector 的版本、生效的部署环境标识、独立密钥的 Secret 引用及健康状态。仅记录非敏感配置引用和结果，无需读取或归档密钥值。该项尚未执行，标准 4 保留生产待办。

### MySQL 订单作为 Pipeline 固定版本输入 {#mysql-pipeline-pin}

**跨租户输入拒绝（WP2.4，实测基线 `eba829261`）。** A、B 分别从本地 MySQL 8.4 的两张订单表同步合成数据并发布 v1。B 的 Pipeline 先用本租户的 v1 构建成功（运行 `7e53e769-6ab5-493e-8e75-dd43aa1c3c77`），随后仅将输入切换到 A 的数据集、`main`、v1 和对应的已提交事务。配置保存返回 HTTP 200。运行 `f9ff7d8b-253e-4432-b797-2b31f500058b` 在输入节点报 `batched_dataset_404: dataset not found`，投影和输出节点均被取消。

拒绝前后，B 的输出清单均只有一个版本、一个事务文件。两侧独立只读账号分别按原事务下载，各自的文件 ID、字节和 SHA-256 均与拒绝前一致。

| 回读对象 | 事务 ID | 文件 ID | 订单号 | SHA-256 |
| --- | --- | --- | --- | --- |
| A 的 MySQL 同步输入 v1 | `a1522c34-012b-41c8-b324-0165c2d6a603` | `45ace02e-adf9-47d8-b9af-36aa4a2b6a1a` | `9007`、`9011` | `a65148e61faeb6a5c06a3addbc01a08af7069c2ac4e25d3b253ca790fd80f796` |
| B 的最后成功输出 | `77ed145a-ff8c-45fb-b3b9-29d05fd0c579` | `75dd4109-ff01-47e3-9a03-b0b2e2152256` | `0007`、`0011` | `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054` |

**版本与事务错配（实测基线 `1112ce144`）。** 首次绑定 v1 构建成功。将 `sales.orders` 中订单 `0007` 的金额从 1255 分改为 1742 分，用同一同步任务发布 v2，独立只读账号按 v2 事务下载并确认新金额。随后保留同一数据集、`main` 和声明版本 v1，仅将绑定事务改为 v2。运行 `8119005b-3196-4564-b26e-76bc9693dd73` 在输入节点报 `batched_scan_binding_invalid`，回执列出 v1 实读事务 `da8dc3da-33b5-47db-a270-7fe2f588888a` 和绑定的 v2 事务 `4c959d15-018b-4b18-a202-25996bf2211e`。投影和输出节点均被取消。

拒绝前后，输出清单均只有一个版本、一个事务文件。只读账号按原输出事务 `fa8efff6-ecad-4527-85f4-8ec0b87d501d` 下载，两次文件 ID 均为 `93d1f563-994a-4d87-a3d6-8225b9a14516`，字节相同，SHA-256 均为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`。订单 `0007` 仍为 1255 分，`0011` 仍为 0 分。

### PostgreSQL 订单作为 Pipeline 固定版本输入 {#postgresql-pipeline-pin}

**跨租户输入拒绝（WP2.5，实测基线 `abe64153a`）。** A、B 分别从本地 PostgreSQL 16 的两张订单表同步合成数据并发布 v1。B 的 Pipeline 先用本租户输入构建成功（运行 `d308c1d0-e535-4743-980d-4ac16a4ff4f4`），随后仅将输入改为 A 的数据集、`main`、v1 和对应的已提交事务。配置保存返回 HTTP 200。运行 `81fe1457-d43e-4ad8-9fd2-60d5cc76c5c7` 在输入节点报 `batched_dataset_404: dataset not found`，投影与输出节点均被取消。

拒绝前后，B 的输出清单均只有一个版本、一个事务文件。双方独立只读账号分别按原事务下载，各自的文件 ID、字节和 SHA-256 均与拒绝前一致。

| 回读对象 | 事务 ID | 文件 ID | 订单号 | SHA-256 |
| --- | --- | --- | --- | --- |
| A 的 PostgreSQL 同步输入 v1 | `0b555431-446a-4042-96e2-f75cfecf1637` | `885cb96e-008b-4908-9658-04d8eb631772` | `9007`、`9011` | `7565872b403af8a804c192a855ac4b4c95552c7aec56afb689d29637626ef82b` |
| B 的最后成功输出 | `ed8522ea-dd37-4f6d-9104-e21677baa399` | `1ffa520a-5b97-444b-a696-f33f1f1863e1` | `0007`、`0011` | `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054` |

**版本与事务错配（实测基线 `1e1f0b25c`）。** 首次绑定 v1 构建成功。将 `sales.orders` 中订单 `0007` 的金额从 1255 分改为 1742 分，用同一同步任务发布 v2，独立只读账号按 v2 事务下载并确认新金额。随后保留同一数据集、`main` 和声明版本 v1，仅将绑定事务改为 v2。运行 `6f7489b1-720f-4733-885f-36c5389c49e1` 在输入节点报 `batched_scan_binding_invalid`，回执列出 v1 实读事务 `e5f9410f-ea87-4f33-a82f-7eb6b4fa6eb8` 和绑定的 v2 事务 `64b247b6-51fe-48ff-8cc7-9067b52cec7c`。投影和输出节点均被取消。

拒绝前后，输出清单均只有一个版本、一个事务文件。只读账号按原输出事务 `89acdb2e-da35-4fe3-b357-08c2ffc9a3cb` 下载，两次文件 ID 均为 `6a88daf5-7f56-49b0-bbd0-c3396104a774`，字节相同，SHA-256 均为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`。订单 `0007` 仍为 1255 分，`0011` 仍为 0 分。

### S3 订单作为 Pipeline 固定版本输入 {#s3-pipeline-tenant}

WP2.3 实测基线 `3191acbe4`。A、B 使用测试身份，分别从本地 RustFS 的不同对象同步合成订单并发布 v1。B 的 Pipeline 先用本租户的 v1 构建成功（运行 `84b9e08d-4870-452c-896a-3cf2755d6fd6`），随后仅将输入切换到 A 的数据集、`main`、v1 和对应的已提交事务。配置保存返回 HTTP 200。运行 `e51768de-f0c3-4c1f-bcf2-934800855017` 在输入节点报 `batched_dataset_404: dataset not found`，投影和输出节点均被取消。

拒绝前后，B 的输出清单均只有一个版本、一个事务文件。两侧独立只读账号分别按原事务下载，各自的文件 ID、字节和 SHA-256 均与拒绝前一致。

| 回读对象 | 事务 ID | 文件 ID | 订单号 | SHA-256 |
| --- | --- | --- | --- | --- |
| A 的 S3 同步输入 v1 | `e0591bd5-d852-485b-8bdd-82c519f4fef6` | `9a0875dc-93b5-48cb-9a9d-b44daf39342a` | `9007`、`9011` | `ca57ad4e413d8ce0626e70651f600485f481049746cc0f17e5675b7c9d4fa04e` |
| B 的最后成功输出 | `1347b78c-851b-4bae-8b2d-c97045c18d87` | `38aa66cf-1f33-45f5-8b22-4906619c02c5` | `0007`、`0011` | `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054` |

**版本与事务错配（实测基线 `d8e428322`）。** 首次绑定 v1 构建成功。覆盖同一 RustFS 对象并重跑同步后，独立只读账号按 v2 事务下载，确认订单 `0007` 为 1742 分。随后保留同一数据集、`main` 和声明版本 v1，仅将绑定事务改为 v2。运行 `5fe7b3fa-898c-4687-9391-e9bb92b496f1` 在输入节点报 `batched_scan_binding_invalid`，错误列出 v1 实读事务 `f0e5f350-4a88-46ec-ba57-4f1d9b59ec2b` 和绑定的 v2 事务 `3e94c23d-3e7b-48b3-b840-69724818e0ae`。投影与输出节点均被取消。

拒绝前后，输出清单均只有一个版本、一个事务文件。只读账号按原输出事务 `bc03a247-3974-476f-99b5-0096e9328368` 下载，两次文件 ID 均为 `e7f559a1-fe00-432c-bfbf-5ee9a75ac2a2`，字节相同，SHA-256 均为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`。订单 `0007` 仍为 1255 分，`0011` 仍为 0 分。

### REST 订单来源作为 Pipeline 固定版本输入 {#rest-pipeline-pin}

实测提交 `ad1a51824`（#151 分支提交；合并提交 `9f9757ded` 的差异仅含文档）。在本地 Docker 环境，同一个 REST 同步任务从合成 HTTP 订单源发布 v1，更换已保存的 Bearer 凭据后发布 v2。独立只读账号确认 v2 的新金额后，才创建绑定 `main`、v1 和首次发布事务的 Pipeline。

| 核对位置 | 事务 ID | 订单 `0007` 的金额 |
| --- | --- | --- |
| 只读账号按输入 v2 事务下载 | `1dbfba35-2d53-43aa-9900-d25265c660a7` | 1742 分 |
| 构建输入节点实读 v1，与首次同步回执一致 | `b1564f28-ebc7-404d-96f0-da01154fd62c` | 1255 分 |
| 只读账号按本次构建的输出事务下载 | `de71bbc0-8378-46d5-bb8e-fb5dc6bf38a9` | 1255 分 |

运行 `cb37e5a2-d822-46f4-9316-ce126a7b1a19` 成功，输出事务的元数据指向该次运行。下载文件 `61eebc4f-9234-457d-bb65-77249b95dd5d` 中的订单号保留为 `0007` 和 `0011`，后者金额为 0 分。输出文件 SHA-256 为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`。

**版本与事务错配（`b6f2f4741`）。** 本轮先用正确的 v1 绑定构建成功。独立只读账号按 v2 事务下载，确认订单 `0007` 为 1742 分。随后保留同一数据集、`main` 和声明版本 v1，仅将绑定事务改为 v2。运行 `1852dc4e-7614-4ccc-878c-6cd640561a2e` 在输入节点报 `batched_scan_binding_invalid`，错误中列出 v1 实读事务 `72783933-ce0c-4235-b600-5d89b99b6964` 和绑定的 v2 事务 `89b21136-0e0a-4705-9b89-aa4e2df545ff`。投影与输出节点均被取消。

拒绝前后，输出清单均只有 v1 和一个事务文件。只读账号按上次成功输出事务 `1a89f388-c7de-4a29-8498-2cadf29b9c00` 下载，文件 ID 均为 `d40a1169-93b6-4da0-a453-aaed75d9c4af`，字节相同，SHA-256 均为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`。订单 `0007` 仍为 1255 分，`0011` 仍为 0 分。

**跨租户输入拒绝（实测基线 `6bebfc1ef`）。** A、B 分别通过 REST 同步发布不同订单的 v1。B 的 Pipeline 先用本租户输入构建成功（运行 `589cb528-fdc4-45fa-8e87-d5040a4c0244`），随后仅将输入切换到 A 的数据集、`main`、v1 和对应的已提交事务。配置保存返回 HTTP 200。构建运行 `e8e28381-bf51-4017-9ff1-1a7f56dc853a` 在输入节点报 `batched_dataset_404: dataset not found`，投影和输出节点均被取消。

拒绝前后，B 的输出清单均只有一个版本、一个事务文件。两侧独立只读账号分别按原事务下载，各自的文件 ID、字节和 SHA-256 均与拒绝前一致。

| 回读对象 | 事务 ID | 文件 ID | 订单号 | SHA-256 |
| --- | --- | --- | --- | --- |
| A 的 REST 输入 v1 | `1623638d-08c6-4659-b725-aa01c7553583` | `69b0cdb1-a707-4664-ae21-8160f4880254` | `9007`、`9011` | `ca57ad4e413d8ce0626e70651f600485f481049746cc0f17e5675b7c9d4fa04e` |
| B 的最后成功输出 | `3c121278-7741-48f1-87c3-7f8492dedc86` | `f2e8a912-2e42-4e38-8eb8-86604056cbd0` | `0007`、`0011` | `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054` |

### 普通文件上传：CSV 事务发布、回执重试、租户隔离与坏行修正（2026-12-04） {#csv-transactional}

在普通上传页选择 `orders.csv`、CSV 格式和 `Transactional`。前三次独立运行使用相同的两行订单、真实浏览器和本地 Docker 网关、Dataset 服务及 PostgreSQL。身份启动与用户资料接口使用测试桩。

| 场景与代码基线 | 页面动作与服务端结果 | 独立只读账号按 v1 事务下载 |
| --- | --- | --- |
| 正常发布 · `d7249701b` 加 [#141](https://github.com/zhusihan-python/OpenFoundry/pull/141) 候选改动（交付提交 `b6d39fb4d`） | 页面创建数据集后调用一次 `outputs:commit`，收到 `COMMITTED` 回执后进入详情页，版本列表只有 v1。 | 事务 `9b64d7a7-4a9c-4d1f-91e6-524fa7dac402`，文件 `5b923854-f04b-4747-8b9d-935072b98c49`。 |
| 同页重试 · #141 合并基线 `d6495e608` | 首次提交返回 HTTP 201，浏览器测试将交给页面的回执替换为空 JSON。页面提示未确认提交，停留在原表单。保持文件及表单不变再次点击，两次提交复用同一数据集和同一幂等键 `web-upload:363dccfe-be34-4601-8c98-a962f00058b0`。重试返回 HTTP 200 和首次事务 ID，随后进入详情页。 | 实查 1 个数据集、1 个版本、1 笔已提交事务、1 个事务文件。事务 `71af5819-5cf8-4187-a8f8-d9ab70457908`，文件 `08b198af-f080-4d2f-8f67-45dc70e734fd`。 |
| 跨租户读取 · #142 合并基线 `1d937a20e` | 租户 A 从页面发布 v1。租户 B 的只读账号使用 A 的已知 ID，经同一网关查询版本、列出该事务的文件、直接下载文件，三处均返回 HTTP 404（`dataset not found`），均无 `Location` 响应头。 | B 尝试读取前后，A 的独立只读账号均按原事务 `a8132df2-69ca-43b1-9a05-694fa57f3639` 下载文件 `2d09d71d-7597-47fc-b2f0-63c17005ddb7`，两次文件 ID、内容和 SHA-256 一致。 |

前三次运行的下载均与各自上传的 60 字节原件逐字节相同，SHA-256 均为 `2210ece3fdd277b04912fcfe90a35ae74e9947e098b87c33dcdbc612bdd4730e`。订单号保留为 `0007` 和 `0011`，对应金额为 1255 和 0 分。

**引号未闭合时的提交与修正。** 两次运行均在提交时报告实际物理行号并停留在 `/datasets/upload`。浏览器记录的创建数据集和 `outputs:commit` 请求各为 0 次。

| 验收基线 | 损坏文件与页面结果 | 合法文件的只读回读 |
| --- | --- | --- |
| `d4a4005e9` 加 [#144](https://github.com/zhusihan-python/OpenFoundry/pull/144) 候选改动（交付提交 `2f308ae7e`） | 61 字节订单文件的第二笔订单缺少结束引号，页面提示第 3 行错误。 | 对照样本成功发布，按事务 `f8563d1d-5399-4c46-8762-eaa5961ce2c1` 下载的 60 字节与合法原件一致。 |
| #144 合并基线 `34c18bd53` | 合法前缀长 272,029 字节，超过 256 KiB 预览范围。页面正常预览 25 行、3 列，提交时提示第 16,002 行缺少结束引号。 | 在同一表单换入仅补一个结束引号的同名文件，发布唯一 v1。按事务 `3da0ed4e-8053-45cc-9e51-038e674fc082` 下载文件 `26a604e1-a875-48f1-9185-f7b2025e72ed`，272,045 字节与修正文件逐字节相同，SHA-256 与回执一致，为 `0eba769174098512c10d9c6cc3f32b2ffc89e664ab472033753473b9dfeef29d`。 |

#### CSV 作为 Pipeline 固定版本输入（2026-12-05） {#csv-pipeline-pin}

前两轮独立联调均使用 OpenFoundry `b693aac4c`。普通上传页发布 60 字节订单 CSV 后，将实际数据集、`main`、v1 和发布事务绑定到 Pipeline 输入节点，投影订单号和金额。这两轮构建均成功。下表按运行列出输入节点回执中的事务，以及独立只读账号按输出事务下载的文件。

| 场景 | 输入节点绑定或读取的事务 | Pipeline 运行 ID | 输出版本与事务 | 下载文件 ID |
| --- | --- | --- | --- | --- |
| 第一轮 · 输入为 v1 | `3d1d0124-e6b0-46cb-8d7b-39f59b534388` | `ae23437d-5ecf-4b77-98fc-992ca9323a56` | v1 · `5f9718a3-82e3-4c49-903b-1528f4257871` | `3c983ea9-1c99-4081-962f-27d8116e3160` |
| 第二轮 · 输入为 v1 | `018c3e97-aee7-44ee-97de-3af17b4d08de` | `591383d4-9b1a-4826-bc8b-0c9325e64501` | v1 · `0279510c-a0e6-4d1f-9a90-4d3f5d7e7c86` | `2defeb11-6ab9-46ca-9c8c-af06e0130574` |
| 第二轮 · 输入升至 v2 后重跑 | `018c3e97-aee7-44ee-97de-3af17b4d08de` | `addf5e30-f5c9-408b-9e9c-00e87f80e086` | v2 · `38316378-a6b9-4fa0-be52-0e394c5c92b5` | `dbf099cc-bc33-402c-b7c2-548e337d6b05` |
| 第三轮 · `84dcd8f68` · 声明 v1，绑定 v2 事务 | v1 实读 `06347288-88fb-4334-b132-97d43631f29f`，与绑定的 `632544ca-665c-4afa-b07c-e0225a784328` 错配 | `310888bb-bb8a-4079-85f3-6dca0cffb295`（失败） | 新增 0 个版本；原 v1 事务 `6889b0c5-6476-4423-8b30-f3d048ba7853` | 新增 0 个事务文件；原文件 `6097ba21-0037-4092-87d5-b77db5b445fc` |
| 第四轮 · `fc0a0c93e` · B 的 Pipeline 绑定 A 的 CSV v1 | A 的已提交事务 `cee6054d-448a-4864-a081-1818171b8917`，读取被拒 | `4058cdcd-b6ca-4315-aa03-9eaa84a761d1`（失败） | B 仍仅有 v1，事务 `8bb066f0-ee74-45b7-b7c8-a9d4fbe1da8e` | B 仍仅有原文件 `1b8d66de-62a8-4d7c-99ad-39b11af768a2` |

第二轮在同一输入数据集发布 v2，仅将订单 `0007` 从 1255 分改为 1742 分。只读账号读到 v2 的新金额；重跑前后 `main` 的最新事务均为 `baea5658-b297-4c4e-8851-43a413539ccb`。同一 Pipeline 的配置保持不变。新输出事务元数据中的 `transaction_rid` 为 `pipeline-run:addf5e30-f5c9-408b-9e9c-00e87f80e086:output`，与重跑的输出节点回执一致。

两轮的 v1 输入下载均与原 CSV 逐字节一致。三次按输出事务下载的 NDJSON 均保留字符串订单号 `0007`、`0011`，对应整数金额为 1255、0 分，文件 SHA-256 均为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`。联调使用本地 Docker 数据服务和构建服务，身份启动与用户资料接口使用测试桩。

第三轮先以正确的 `main + v1 + v1 事务` 构建成功。在同一数据集发布 v2 后，仅将原 Pipeline 的绑定事务改为 v2 事务。输入节点报 `batched_scan_binding_invalid`，错误中列出上表的实读事务和绑定事务；投影与输出节点均被取消。独立只读账号在拒绝前后按原输出事务下载，文件 ID 和字节相同，SHA-256 均为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`。订单 `0007` 仍为 1255 分，`0011` 仍为 0 分。

第四轮在隔离 Docker 环境中使用合成订单和两个测试租户，认证引导与用户资料使用桩。两位用户分别从普通上传页发布 CSV v1。B 的 Pipeline 先读取本租户的 v1，运行 `d66d2f2d-ffbf-4b14-80bd-81cea8b5f31f` 成功。随后仅把输入改为 A 的数据集、`main`、v1 和该版本的正确事务。配置保存返回 HTTP 200；构建在输入节点报 `batched_dataset_404: dataset not found`，投影和输出节点均被取消。

拒绝前后，B 的输出版本和事务文件清单完全相同。B 的只读账号按原事务下载的字节一致，SHA-256 均为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`，两笔订单仍是本租户的 `0007`（1255 分）和 `0011`（0 分）。A 的只读账号也能按原事务下载源 CSV，两次文件 ID 均为 `ee25b261-66b6-46cc-8c08-dfd31da5d0c1`，字节一致，SHA-256 均为 `2314a4c7f982750a208d33e3e7be97c613835dd3f6c24664dc89127b1568cb4c`。

### 普通文件上传：NDJSON 作为 Pipeline 固定版本输入（2026-12-05） {#ndjson-pipeline-pin}

两轮分别在 `a53d36cc7` 的隔离 Docker 环境中执行。每轮均从普通上传页以 `Transactional` 发布两行合成订单，取得唯一 v1，并将 Pipeline 绑定到该数据集的 `main`、v1 和上传回执中的事务。浏览器、网关、Dataset 和 Pipeline 服务参与实测，身份引导和用户资料使用测试桩。

| 场景 | 输入节点实读的 v1 事务 | 成功运行 ID | 只读账号下载所用的输出事务 |
| --- | --- | --- | --- |
| 第一轮 · 首次构建 | `441ad8e5-61e1-4f42-9c83-3276286e691a` | `1078b671-872c-4222-a936-dd12a7bec4d0` | `7a72d6f3-0470-482d-92eb-e302b4d2a934` |
| 第二轮 · 升版后重跑 | `068649ae-c19d-4ce5-8a1e-3bcf1c21bce8` | `52a7a804-ffdd-4c19-b839-c467055cc835` | `faade3c5-2063-4ff1-aa88-a378ac7f37ed` |

第二轮首次构建成功后，通过 `outputs:commit` 在同一输入数据集发布 v2，只将订单 `0007` 从 1255 分改为 1742 分。独立只读账号按 v2 事务 `abc3ae6a-0302-4ffe-86e0-d4b33faa28c6` 下载并确认了新金额。重跑前后输入分支的最新事务都是 v2，Pipeline 配置保持不变。新输出事务的元数据指向表中的重跑 ID。

两轮表中输出均由独立只读账号按对应事务下载。两笔订单分别为 `0007`（1255 分）和 `0011`（0 分），金额均为整数，文件 SHA-256 均为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`。

**第三轮 · 版本与事务错配（`3a9818347`）。** 同一 Pipeline 先用正确的 v1 绑定构建成功。独立只读账号确认同一输入数据集的 v2 中订单 `0007` 为 1742 分后，仅把绑定事务改为 v2，保留 `main` 和声明版本 v1。运行 `a3706784-79f5-424b-b49b-edb422361439` 在输入节点报 `batched_scan_binding_invalid`，错误列出 v1 实读事务 `7dbd5605-c65e-4c5f-9c36-28ef5234f991` 和绑定的 v2 事务 `14dfa1f4-9587-4514-9deb-fe1292d80fbf`。投影和输出节点均被取消。

拒绝前后，输出清单均只有 v1 和一个事务文件。只读账号按上次成功输出事务 `07f2e980-1f30-405c-806a-6fb6f6e41aa0` 下载，文件 ID 均为 `3fc39560-87c2-47b1-a921-fc0c5caf2345`，字节完全一致，SHA-256 均为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`。订单 `0007` 仍为 1255 分，`0011` 仍为 0 分。

**第四轮 · 跨租户固定输入（`850ddfc45`）。** 两个租户分别从普通上传页发布 NDJSON v1。B 的 Pipeline 先成功处理本租户订单（运行 `71d8b48e-75ec-4b0f-8f46-27df20654586`），随后仅将输入改为 A 的数据集、`main`、v1 和该版本的已提交事务。配置保存返回 HTTP 200；构建运行 `931dae54-fe72-4801-baad-8caad4671af4` 在输入节点报 `batched_dataset_404: dataset not found`，投影与输出节点均被取消。

拒绝前后，B 的输出清单均为一个版本、一个事务文件。两租户的独立只读账号分别按下表事务下载，两次读取的文件 ID、字节和 SHA-256 各自一致。

| 只读回读对象 | 事务 ID | 文件 ID | 订单号 | SHA-256 |
| --- | --- | --- | --- | --- |
| A 的 v1 原件 | `ca91c339-7493-40ca-95ba-68b29bd99e1c` | `98e5bc99-82ca-4ab0-8449-90d205ab77d2` | `9007`、`9011` | `ca57ad4e413d8ce0626e70651f600485f481049746cc0f17e5675b7c9d4fa04e` |
| B 的最后成功输出 | `cf784e0d-ff27-44b6-af12-52a64de2a6c2` | `fb63552e-4244-407a-93b0-fae6effba5e4` | `0007`、`0011` | `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054` |

### WP2.7 领星商品来源映射（2026-12-03）

本轮按源码追踪一个资源 `lingxing_raw.product`。业务仓 `UNILUME-AI/unilume` 核对版本为 `c6684d0bb1bcb09d248e79ec693c2d1b195d4740`，OpenFoundry 为 `6cc683471`。历史专题分支 `codex/wp2-7-commerce-mapping` 的 `5bb48324d` 已登记原业务系统存在取数实现；本次补上具体入口、批次标识和两侧文件的差异。生产部署版本及真实跨仓交付仍待核实。

| 环节 | 代码归属与可观察产物 | 源码依据 |
| --- | --- | --- |
| 谁调用领星 | 业务仓的 Temporal 工作流逐资源调用同步活动。商品分支调用 SDK 的 `productList()`，分页读 `/erp/sc/routing/data/local_inventory/productList`。Worker 装配活动；回放开关可将请求切到合成响应。 | [工作流](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/sync/src/workflows/lingxing-sync.ts)、[活动](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/sync/src/lingxing/sync.ts#L311)、[分页客户端](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/lingxing/src/client.ts#L299)、[回放选择](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/sync/src/lingxing/replay.ts#L186) |
| 谁生成批次、谁写文件 | Temporal 提供工作流执行的 `runId`，同一次运行可处理多个资源。商品活动在租户和数据集范围内用它查重，创建自身的快照事务。非空商品行附加 `_as_of`，写入 `datasets/{tenantId}/{rid}/{transactionId}/rows.jsonl`，再提交文件清单与行数。零行则提交空清单。 | [写文件与提交事务](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/sync/src/lingxing/sync.ts#L78)、[来源信息与商品行](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/sync/src/lingxing/sync.ts#L174) |
| OpenFoundry 从何处接收 | WP2.8 验收脚本生成 UUID 作为 `source_batch`，将合成分页结果整理成四列 NDJSON，写入测试桶的 `products/{batch}.ndjson`。通用 S3 连接器从配置的桶和对象键读取，原始数据集的同步回执给出本端事务 ID。 | [生成测试批次](../../tools/smoke/data-integration-wp2-8/smoke.py#L206)、[写对象与启动同步](../../tools/smoke/data-integration-wp2-8/smoke.py#L148)、[S3 读取实现](../../services/connector-management-service/internal/runtime/s3_snapshot.go) |
| 如何发布商品快照 | 验收脚本按同步回执取回原始文件，校验来源、行数及 SHA-256，再调用商品数据集的 `outputs:commit`。交付键由本端原始数据集 ID 和 `source_batch` 构成，回执给出商品数据集事务。 | [校验与提交](../../tools/smoke/data-integration-wp2-8/smoke.py#L177)、[四列投影与交付键](../../tools/smoke/data-integration-wp2-8/products.py#L32) |

#### 领星商品快照交接契约（工程提案，待来源维护方确认）

适用范围为 `unilume` 已提交的 `lingxing_raw.product` 快照到 OpenFoundry 商品数据集。下表规定交付责任和验收条件。生产作业、跨租户授权配置与真实批次交付尚待核验。

| 责任方 | 交付内容 | 接收或重试条件 |
| --- | --- | --- |
| 业务仓领星同步维护方 | 在上游提交成功后，从对应租户的事务清单交付上游租户 ID、数据集 RID、事务 ID、行数、对象引用及原文件字节的 SHA-256。为接入方授予该租户、该对象的只读访问。现有清单已记对象键和行数，交付清单需补原文件摘要。 | OpenFoundry 通过预先授权的租户映射确定目标租户，核对事务状态、清单归属、实际行数和字节哈希。越权、文件缺失或校验不符时停止发布。 |
| OpenFoundry 数据与接入组 | 在交付适配环节读取原始 JSONL，按现有商品规则投影为 `id`、`sku`、`product_name`、`cg_price`。保留 SKU 前导零、采购成本的十进制精度及原文件行序，按现有 NDJSON 序列化规则生成发布字节。 | 分别记录原文件与四列产物的行数和 SHA-256。逐行投影，重复商品 ID 或非法字段阻止整批发布。对账按 SKU 核对条数和成本；同 SKU 多行保留，避免用字典覆盖。 |
| OpenFoundry 数据与接入组 | 从上游清单派生稳定的 `source_batch`，将上游三元组与本端原始数据集、商品数据集、版本及事务回执关联。Temporal `runId` 作为追踪字段。 | 重试沿用首次的目标数据集、本端原始数据集 ID、投影字节和 schema。按现有交付键重投相同请求应返回原事务；同批原文件摘要改变则在投影前拒绝，即使变化仅涉及未投影字段。 |

**批次映射规则。** 依次取上游清单中的租户 ID、数据集 RID、已提交事务 ID 的原始字符串。每项编码为 UTF-8，在字节前写入四字节无符号大端长度，串联三项后计算 SHA-256，以 64 位小写十六进制作为 `source_batch`。保留原始大小写，使用上游持久化标识。记录三元组、批次号与首次接收的原文件摘要，重试据此对照。同一内容来自另一笔上游事务时形成新批次。现有发布键仍为 `lingxing-product:{本端原始数据集ID}:{source_batch}`。[现有发布请求](../../tools/smoke/data-integration-wp2-8/products.py#L86)

映射对照样例：输入三项依次为 `tenant-A`、`dataset-1`、`txn-1`，预期 `source_batch` 为 `29b70111fba9b2290ceb40aedba46d98eaf6226caf03eb90c169b9bac840d628`。该规则用于未来跨仓交付；历史 mock 批次沿用其原标识和回执。

**待确认与验收。** 来源维护方需确认能否按上述租户范围提供已提交清单、摘要和只读文件入口。随后可用合成清单联测正常交付、同批重投、同批改内容拒绝和跨租户拒绝；真实批次对账继续等待获授权的脱敏导出。零行快照沿用当前暂停发布行为，覆盖既有商品版本需产品另行确认。[商品投影与空快照处理](../../tools/smoke/data-integration-wp2-8/products.py#L32)

**合成交接验收通过（候选 `05699aafc`）。** 执行 `bash tools/smoke/data-integration-wp2-3/run.sh lingxing-manifest`。两行商品首次发布返回 201；同一清单重投返回 200 和原事务。修改未投影字段并重发带新摘要的同批清单后，测试接收器在投影前以已保存的原文件摘要拒绝。租户 B 读取 A 的清单时由对象存储返回 403。A 的接收和商品数据集各保留一个版本，B 的商品数据集保持零版本；只读下载的原事务文件 ID、字节及 SHA-256 相同。上游清单、租户授权配对和接收编排由夹具提供；对象存储、S3 同步及 Dataset 提交与回读为真实服务。[分场景证据](evidence/di-02/lingxing-manifest.json) · [可复跑入口](../../tools/smoke/data-integration-wp2-8/manifest_smoke.py)

### WP2.7 noon 订单行来源映射（2026-12-03）

核对范围为业务仓 `UNILUME-AI/unilume@c6684d0` 的销售看板资源 `order_live`，到 OpenFoundry `40cbc2361` 的 AE 单店订单快照。业务仓另有 `order` 权威导出资源，通过 `item_ref` 与看板对账；本次沿用 WP2.8 已接入的看板样本。[两种资源的声明](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packs/noon/pack.ts#L863)

| 环节 | 归属、数据与边界 | 入口 |
| --- | --- | --- |
| 订单取数 | 业务仓将 `order_live` 声明为 REST 看板快照，配置每 15 分钟触发，查询从快照日前 60 天至快照日。同步读取器调用 SDK，按项目、国家、日期窗口和页码获取 `total / hits`，每件商品一行。此处是代码声明的计划，生产调度待核实。 | [资源声明](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packs/noon/pack.ts#L983) · [同步读取器](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/sync/src/connector/backoffice-live.ts#L246) · [SDK 请求](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/noon/src/backoffice.ts#L86) |
| 已提交批次与归属 | 登记器按租户和 `sync_runs.id` 读取成功运行及归档，向 `noon_rows.order_live` 提交 **append** 事务。已提交运行在同一租户、同一数据集内按 `provenance.runId` 去重。行带 `_store_id / _marketplace / _as_of`；事务保留来源键和运行上下文。非空文件为 `datasets/{tenantId}/{rid}/{transactionId}/rows.jsonl`，清单登记行数。这个 append 表示逐次保存取数结果，不能据此把行认作自上次以来的变更。 | [读取与查重](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/sync/src/pipeline/raw-datasets.ts#L48) · [行上下文、文件与事务](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/sync/src/pipeline/raw-datasets.ts#L81) |
| 订单行与金额 | 上游映射 `item_nr → item_ref`、`order_nr → order_ref`、`offer_price → unit_price`、`currency_code → currency`，币种按 ISO 4217 校验。商品报价单价与 GMV、基础价需分列理解。上游订单管道按 `(_store_id, item_ref)` 去重；对象写入另有租户加 facet 标识的查询，两者服务不同入口。 | [字段声明](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packs/noon/pack.ts#L996) · [金额和币种](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packs/noon/pack.ts#L1052) · [管道行键](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/sync/pipelines/noon/noon_order_live.json#L2491) · [对象写入](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/sync/src/mapping/order-item.ts#L30) |
| OpenFoundry 接收与重投 | 现有验收将本地构造的两批增量写到 S3 对象 `noon-order-live/exports/order-lines.ndjson`。连接器提交原始数据集事务后，交付脚本按该事务下载，用指定父版本和本批行合成完整快照。单店夹具按 `item_nr` 覆盖行，限定 AE/AED、固定店铺，并从行号推导订单号。发布键为 `noon:{本端原始数据集ID}:{本端原始事务ID}`；重投须保留该事务和父版本。上游已提交事务到此对象或本端批次的生产交接仍待定位。 | [对象与列](../../tools/smoke/data-integration-wp2-8/noon/smoke.py#L19) · [行合成](../../tools/smoke/data-integration-wp2-8/noon/smoke.py#L29) · [同步、回读与发布](../../tools/smoke/data-integration-wp2-8/noon/smoke.py#L174) |

**逐行对照。** 本地回放首行 `NRPL0001-1` 经现有投影得到订单号 `NRPL0001`、单价 `49`、币种 `AED`。验收脚本构造后续批次，使同一行变为 `49.25 AED`。该回放未提供独立的 `order_nr`，且同一行初始的报价、基础价与 GMV 相等；字段来源应按映射代码核对。[样本首行](../../tools/smoke/data-integration-wp2-8/noon/replay.ndjson#L1) · [后续批次构造](../../tools/smoke/data-integration-wp2-8/noon/smoke.py#L198)

**进入交接验收前需确认。** 来源维护方与接入组需约定按租户授权读取哪个已提交事务、如何绑定店铺及市场，以及窗口快照内订单缺席、迟到或乱序时如何更新目标版本。建议先用同一租户两家店的相同 `item_nr` 做隔离样本，让 `offer_price` 与 `base_price / gmv_lcy` 取不同值，并让真实形状的 `order_nr` 独立于行号；据此确认业务键和金额映射后再设计重投。真实抽取批次及生产授权继续待核验。

**双店合成验收（服务代码 `40cbc2361`）。** 同一租户两家 AE 店铺都使用 `NRPL0001-1`。单价来源通过：A 店报价为 49.25 AED，仅改变基础价和 GMV，两个版本的 Pipeline 下载仍为 49.25；B 店报价为 79.75 时，下载金额为 79.75。店铺归属失败：分批交付 B 后只剩一行，店铺仍为 A，覆盖了 A 的现行价格；两店同批交付则在 `materialize` 报重复行，零新增订单快照。v1 的原事务文件仍可按原哈希下载。测试使用本地 RustFS、真实 S3 同步、Dataset 和固定版本 Pipeline，店铺标识来自合成输入；结论适用于现有单店验收投影。[输入、事务与下载记录](evidence/di-02/noon-two-stores.json)

**双店行键修复复验（`98f780a2b`）。** 同租户快照以来源店铺与订单行号为键，输出保留来源店铺。两家店同号 `NRPL0001-1` 分批交付 A、B，另在独立空数据集同批交付 B、A。只读账号从两次固定版本 Pipeline 下载的六列产物逐字节相同，各有两行：`RPL01-NAE / 49.25 AED` 和 `RPL02-NAE / 79.75 AED`。此前只含 A 的版本仍可按原文件哈希回读。[双店复验证据](evidence/di-02/noon-store-key.json)

### WP2.7 Amazon 经紫鸟月结 Transaction View 来源映射（2026-12-03）

核对版本为业务仓 `UNILUME-AI/unilume@c6684d0`、OpenFoundry `a613bc4c3`。本次追踪 `transaction_view` CSV，从桌面按月取件，到 Core 登记与读取原件，再到 WP2.8 模拟交付。范围限于该报表类型。

| 环节 | 归属和可核对的产物 | 代码入口 |
| --- | --- | --- |
| 谁取哪份报表 | 桌面月计划按紫鸟店铺、站点、月份和报表类型建任务。`transaction_view` 使用 Amazon Payments 的 `SELLER_TRANSACTION_DATE_RANGE` CSV。上传使用绑定后的业务店铺 ID；绑定优先取紫鸟店铺与站点组合，兼容旧店铺绑定。 | [月计划](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/desktop/packs/ziniao-bridge/src/monthly-plan.ts#L265) · [店铺绑定](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/desktop/packs/ziniao-bridge/src/plan-stores.ts#L131) · [取件配方](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/desktop/packs/ziniao-bridge/src/amazon-reports.ts#L528) |
| 谁校验、上传和登记 | 桌面检查交易表头、月份与金额等规则，记录店铺、站点、月份、覆盖区间。先取得临时上传地址并 PUT 原始字节，再以 `uploadId`、字节数和 SHA-256 向 Core 登记，得到持久的 `fileId`。Core 从登录身份确定租户，按公司和业务店铺校验站点。 | [CSV 校验](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/desktop/packs/ziniao-bridge/src/report-check.ts#L153) · [桌面登记](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/desktop/packs/ziniao-bridge/src/report-upload.ts#L155) · [Core 校验与去重](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/core/src/report-files/report-files.service.ts#L113) |
| 如何定位原件 | 已入云的文件在上游数据集 `amazon_report.transaction_view` 产生 append 事务，来源信息保留 `reportFileId`、店铺、站点和月份。可按公司、店铺、月份及报表类型列登记记录，再以 `GET /api/report-files/{fileId}/download?companyId=…` 下载。Core 校验租户和公司级 export/view 权限；只有本机登记时云端读原件返回 404。登记阶段清单的行数占位为 0，不能据此认定无交易。 | [上游事务](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/core/src/report-files/report-files.service.ts#L75) · [登记列表](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/core/src/report-files/report-files.controller.ts#L236) · [原件下载](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/core/src/report-files/report-files.controller.ts#L87) |
| OpenFoundry 在哪里接手 | WP2.8 夹具把登记、回执及原始 CSV 的 base64 装入一行 NDJSON，按对象键交给 S3 连接器。接收脚本按已提交的原始事务读出，核对店铺、站点、报表类型、月份、覆盖期、长度与哈希，再将原 CSV 提交为单文件快照。本端 Dataset 文件 ID、事务 ID 和上游 `fileId` 分别留存。 | [接收校验](../../tools/smoke/data-integration-wp2-8/amazon/reports.py#L94) · [提交原件](../../tools/smoke/data-integration-wp2-8/amazon/reports.py#L234) · [回读关联](../../tools/smoke/data-integration-wp2-8/amazon/smoke.py#L144) |

| 同店同月再次取件 | 业务仓 Core | OpenFoundry 现有验收 |
| --- | --- | --- |
| 同一份原件重投 | 以租户、公司、店铺、报表类型、子类型、月份和 SHA-256 查重；命中则返回已有登记。站点由店铺校验。 | 相同登记、文件 ID 和字节重投，返回首次事务回执，无新增版本。[重投用例](../../tools/smoke/data-integration-wp2-8/amazon/smoke.py#L170) |
| 字节改变，或同月另有一份文件 | 新哈希可形成另一条登记和另一笔 append。仅凭同月与不同 `fileId` 无法判定哪份修订了哪份。 | 新 `fileId` 可发布独立版本；沿用旧 `fileId` 却更改字节会发生键冲突（既有用例为 409）。目前来源方没有明确的修订标识或被替代文件 ID。交接按独立文件保留同月各份原件及版本，逐份按原事务回读。替代关系标为未知，登记时间和版本顺序仅用于追踪。[登记唯一键](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/core/src/report-files/report-files.service.ts#L235) · [发布键](../../tools/smoke/data-integration-wp2-8/amazon/reports.py#L234) |
| 无数据月份 | 若该次取回的交易 CSV 全部只有表头，桌面走 `/api/report-files/no-data`。Core 校验月份、店铺、站点及适用性，写审计事件；成功后桌面给出 `reported` 回执。 | 仅将已确认无数据写入状态数据集，保留历史报表。失败、跳过、没有文件或仅有检查时间都不足以确认无数据。[桌面分流](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/desktop/packs/ziniao-bridge/src/report-upload.ts#L131) · [Core 事件](https://github.com/UNILUME-AI/unilume/blob/c6684d0bb1bcb09d248e79ec693c2d1b195d4740/packages/core/src/report-files/report-files.controller.ts#L190) · [状态发布](../../tools/smoke/data-integration-wp2-8/amazon/reports.py#L247) |

**交接缺口。** Core 已有原件下载入口。本轮未定位从该入口按获授权的公司和租户读取登记及原件、再投递至 OpenFoundry 的生产作业。首批交接需约定调用身份、公司及店铺映射和可云端下载的文件范围。真实报表、各站点列布局和跨仓授权仍待实测。此次仅核对固定版本源码及 OpenFoundry 文件契约单测。

#### Core 原件下载到 OpenFoundry 发布 v1（2026-12-04）

通过。Core `c6684d0bb` 使用 PostgreSQL 18、测试身份和内存原件桶。OpenFoundry `12072542b` 使用本地 Docker 的 S3 Connector、RustFS 和 Dataset 服务。验收驱动将 Core 下载的原件及登记、回执封装为 NDJSON，交给连接器。[2026-09 合成 CSV](../../tools/smoke/data-integration-wp2-8/amazon/fixtures/transaction_view-2026-09.csv)

| 验收动作 | 实测结果 |
| --- | --- |
| 按所属公司和 Core 登记返回的 `fileId` 下载，再发布 | HTTP 200。Core 文件 `bd900a2e-5a10-4ec6-8f12-45fde8be5079` 写入发布事务的来源元数据。报表数据集 `922ac0b2-0e52-4ac3-aae7-ca3d9674cd19` 发布 v1。 |
| 独立只读身份按 v1 事务下载 | 事务 `33e57ab6-e9a0-476b-84f0-79acd110bf4e` 关联文件 `37a2ad0d-d1f7-45f4-96f8-f20743c3ea10`。读回的 CSV 与 Core 原件、仓内样本逐字节一致，共 1282 字节，SHA-256 为 `f8aadfc4ef82939a8e544635e0004e216463a7de1c678ea330e522e6478dc508`，与登记值一致。 |
| 保持账号、租户和 `fileId`，仅改用同租户另一家已建公司的 `companyId` | Core 返回 HTTP 404。拒绝前后，接收数据集与报表数据集各有一个版本、一个文件，两组事务 ID 和文件 ID 均相同。 |
| 拒绝后再次按原事务下载 | 同一只读身份取回同一文件 ID，字节、长度与 SHA-256 均与首次下载一致。 |

本次验收覆盖测试驱动的跨系统交付。生产作业、真实商户批次对账及修订文件的替代关系仍待确认。

#### 同店次月无交易确认与上月报表回读（2026-12-04）

通过。OpenFoundry `55eaff493`、Core `c6684d0bb`。测试驱动先发布 9 月合成 CSV，再向 Core 确认同店 10 月无交易。使用本地 Docker 服务、测试身份和 Core 内存原件桶。

| 只读账号核对的时间点 | 实测结果 |
| --- | --- |
| 10 月确认前 | 状态数据集为 0 个版本、0 个文件。9 月报表已有可下载的 v1。 |
| Core 接受确认后 | `POST /api/report-files/no-data` 返回 HTTP 200、`requirementCode=AMZ-01`。按状态事务 `3ccd9678-293f-41ab-9232-d00feffffbde` 回读，店铺 `5e2f0d8a-6b1c-4e3f-9a7d-2c4b6e8f0a12`、站点 `amazon-us`、月份 `2026-10`、报表类型 `transaction_view` 均匹配，确认码保留为 `AMZ-01`。[既有 smoke 用例](../../tools/smoke/data-integration-wp2-8/amazon/smoke.py#L213) 使用合成确认码 `transaction_view`。 |
| 状态发布后再次下载 9 月 v1 | 报表数据集仍为 1 个版本、1 个文件。按原事务 `18a4de08-f123-49b1-816f-76db3feb49a3` 取得同一文件 `6c85a85a-29d5-484e-944b-fc8e7eec4084`。前后下载均与合成原件逐字节一致，共 1282 字节，SHA-256 为 `f8aadfc4ef82939a8e544635e0004e216463a7de1c678ea330e522e6478dc508`。 |

#### 同店次月无交易申报因站点错配被拒（2026-12-04）

通过。OpenFoundry `45886b08e`、Core `c6684d0bb`。使用本地 Docker、合成 9 月报表、测试身份及 Core 内存原件桶。对同一 `amazon-us` 店铺，桌面上报函数将 10 月 `transaction_view` 的申报站点改为 `amazon-ca`。

| 环节 | 实测结果 |
| --- | --- |
| Core 与桌面回执 | `POST /api/report-files/no-data` 返回 HTTP 400，错误码 `invalid_request`，原因为“站点与店铺不符”。桌面 `reportNoData` 返回 `failed`，备注保留 HTTP 400。 |
| 接收与状态发布 | 测试驱动将原申报与失败回执一同交付。接收事务 `3d11e019-caa4-4caa-b207-8228bec5ec3e` 留存该信封，发布校验因站点错配拒绝。只读账号在申报前后查询状态数据集，均为 0 个版本、0 个文件，10 月仍待确认。 |
| 回读 9 月 v1 | 报表仍为 1 个版本、1 个文件。拒绝前后按事务 `72c61d8d-5a3b-4694-91be-f15519668331` 下载，文件 ID 均为 `913373d7-3372-4c8b-a961-81ef67fb85e9`。两次下载均与合成原件逐字节一致，共 1282 字节，SHA-256 为 `f8aadfc4ef82939a8e544635e0004e216463a7de1c678ea330e522e6478dc508`。 |

“待确认”依据只读 API 的查询结果判定。页面文案未验收。

#### 站点错配后在同一批次修正重试（2026-12-04）

通过。OpenFoundry `41771334c`、Core `c6684d0bb`。在同一本地 Docker 环境中，对同一店铺的 2026 年 10 月 `transaction_view` 连续调用桌面 `reportNoData`。两次使用同一测试身份和同一组数据集，Core 原件桶使用内存夹具。

| 同批申报 | Core 与桌面回执 | 下游只读 API 回读 |
| --- | --- | --- |
| 首次填 `amazon-ca` | Core 返回 HTTP 400「站点与店铺不符」，桌面记为 `failed`。 | 状态数据集为 0 个版本、0 个文件。 |
| 修正为 `amazon-us` 后重试 | Core 返回 HTTP 200 和 `AMZ-01`，桌面记为 `reported`。 | 状态数据集仅有 1 个版本、1 个文件。按事务 `b5f22f5c-84ba-444a-9b50-5b2505d5dd16` 回读，店铺、站点、月份、报表类型及检查时间均匹配重试请求，确认码与 Core 回执一致。 |

拒绝前、拒绝后及修正成功后，只读账号三次按 9 月报表 v1 原事务 `f2a145a3-fd72-43d4-98c5-8f5b0987b9dc` 下载，文件 ID 均为 `603c802e-bfbe-44f7-a65d-62b756a5ea11`。三次下载均与合成 CSV 逐字节一致，共 1282 字节，SHA-256 为 `f8aadfc4ef82939a8e544635e0004e216463a7de1c678ea330e522e6478dc508`。

**普通上传证据。** [#128](https://github.com/zhusihan-python/OpenFoundry/pull/128) 的候选和 [#129](https://github.com/zhusihan-python/OpenFoundry/pull/129) 的候选分别验证发布与坏行拒绝。`ed1342fbb` 的隔离记录使用同一网关和两个测试租户。用独立只读身份按原事务重新列出文件，再取列表中的下载文件 ID。登记的两个 119 字节下载均与[合成订单原文件](evidence/di-02/orders.jsonl)逐字节相同。在仓库根目录执行 `shasum -a 256 docs/architecture/evidence/di-02/orders.jsonl` 可与 JSON 中的两次哈希对照。各批次的事务和文件 ID 仅在本次运行内关联。

**S3 补验环境。** Chromium 普通向导、RustFS 对象源、真实网关、连接器、数据集服务与 PostgreSQL；两组织身份由本地夹具签发。第一次同步与失败重同步使用同一来源、对象键、同步任务和目标数据集。三个电商来源的真实对账仍等待各自获授权的源批次。

### 历史基线与分批验收记录

**已有实现与证据**：
- A：连接目录与租户——Source/Sync/凭据的租户守卫（[handlers.go:212](../../services/connector-management-service/internal/handlers/handlers.go) tenantFromClaims、`:225` canReadSource、`:237` canWriteSource；P1.2/P1 验收链）；凭据加密与平台身份分离（[credentials.go:45](../../services/connector-management-service/internal/domain/credentials.go)；快照授权解析 `handlers.go:2354`）。
- A：REST——**唯一进入本轮 Source/Sync 快照发布执行链的源类型**（`handlers.go:2035-2036` 明确仅支持 rest_api；此限定不外推其他链路）：P1.3 真实分页同步→Dataset→下载、P2.4 定时、P2.5 断点、P2.6 幂等全部验收（入口见「来源」）。
- A：文件上传——DVS `POST /datasets/{rid}/upload`（[server.go:167](../../services/dataset-versioning-service/internal/server/server.go)）：CSV/NDJSON（P0 基线，验收记录见计划历史章节）与 Excel 导入（P3.1）。
- C：S3 源——[s3/adapter.go:5](../../services/connector-management-service/internal/adapters/s3/adapter.go) 自述不读对象 payload、`:168` StreamArrow 未实现、`:174` 仅返回 ingest descriptor。
- C：MySQL——[mysql/adapter.go:14](../../services/connector-management-service/internal/adapters/mysql/adapter.go) 标注 driver gap（走 HTTP bridge 无 native driver），`:107`/`:113` Arrow/IngestSpec 未实现。
- C/D：PostgreSQL——专用 adapter 未定位；存在 JDBC 泛型目录（`internal/adapters/jdbc/`）与 Debezium PG CDC 线索（见 DI-01 CDC 证据）。实际缺口=可执行服务端源读取的发布接线，盘点后定复用或新建。
- C：adapter 接线面——[main.go:106](../../services/connector-management-service/cmd/connector-management-service/main.go) 仅 `MustRegister("kafka", …)`；其余 adapter 源码均未在主服务注册，「源码存在≠可用连接器」。PG16 平台库迁移测试不等于 PostgreSQL 源连接器能力。
- D：电商三个（紫鸟/noon/领星）——本仓 services/libs/apps/docs 有限检索未定位专用实现，标「待映射/证据核实」，不推定跨仓没有。
- **2026-11-26 登记（WP2.8 下游验收对照；分支 `codex/wp28-downstream-acceptance`，基线 `39e1622ad`；GLM 编制执行，人工复核待定）**。对照原清单逐条核实三个来源，每源一行，列「当前下游证据 / 独立验收入口 / 缺口」，并区分 mock 与真实对账。**本次只实跑领星**；noon 与 Amazon 仅按各自 README 与 smoke/preview 脚本做**静态核实、未重跑**，其证据是各自 README 记载的历史验收口径——不降级为未核实，也不记作本次实跑，本次不对其重新评级。上条对三个连接器**源端实现**的「D」不变（本仓未定位三家的 API 连接器实现），T7（WP2.7）与 WP2.8「未知」状态不变，DI-02 验收条款不因此勾选。noon 行另记 2026-11-26 对两个 Pipeline 输入拒绝的补充实跑（分支 `codex/noon-input-refusals`），不属于该轮，同样不勾选验收条款、不重新评级。Amazon 行同样另记 2026-11-27 的补充实跑（分支 `codex/amazon-input-refusals`）。

| 来源 | 本次核实方式 | 当前下游证据（mock / 真实） | 独立验收入口 | 缺口 |
| --- | --- | --- | --- | --- |
| noon | **静态核实**：依据 [noon/README.md](../../tools/smoke/data-integration-wp2-8/noon/README.md) 与 `noon/smoke.py`、`noon/preview.py`；**2026-11-26 补充实跑**（分支 `codex/noon-input-refusals`，基线 `33d9b0c53`；GLM 编制执行，人工复核待定）：干净检出上 `run.sh noon` exit 0，只覆盖下述两个 Pipeline 输入拒绝，其余仍是静态核实、未重跑 | **固定版本**：订单行 v1→v2→v1，单管道 `noon-line-prices`，pin 含 branch/version/transaction_id/`expected_schema_hash`（smoke.py:290、:296、:123）。**拒绝/差异**：schema 读取配错事务 409、他哈希 412、他组织 403/404、回执无 schema 的版本 422（:254、:260、:263、:468）；同 key 改内容 409 且无新版本（:270）；第二批不可用不留下游版本（:218）；schema 闸门——v3 把 `unit_price` 改为 DOUBLE 后同一管道在输入节点被拒、零发布（:498、:552）；**Pipeline 输入拒绝（2026-11-26 补充实跑）**：正向 v1/v2/v1 之后各用独立 Pipeline 运行两次，均停在输入节点——v1+v2 事务：输入节点错误含 `batched_dataset_409_dataset_schema_transaction_mismatch`（:430）；同一用户在他组织以其自有 Pipeline（租户为他组织、owner 相同）、自建输出数据集、与第二次成功运行相同的 pin 运行：Dataset 服务 403/404，其输出数据集零版本（:446、:453）；两次均后继节点取消、零提交，输出与订单行版本不变；每次前后原租户只读账号映射最后成功输出 v3 的事务与文件并下载，字节与 SHA256 三次一致（:414、:435、:459）；预览：他组织比较 404、只读方发布 403（preview.py:335、:343）。**mock**：回放文件 5 条合成命中，批次拆分与改价为本地场景（README:10–11、:19）。**真实**：S3 Connector、Dataset、Pipeline、PG16、rustfs 与真实 edge gateway（README:19、:102）。 | `python3 -B -m unittest discover -s tools/smoke/data-integration-wp2-8/noon -v`；`bash tools/smoke/data-integration-wp2-3/run.sh noon`；预览另需 `pnpm install --frozen-lockfile`、ego-browser 与 web 依赖，再 `run.sh noon-preview`（README:6–7、:98–99）。报告 `noon-report.json`（`batches`、`schema.reads`、`pipeline.builds`、`pipeline.refusals`、`schema_gate`）与 `preview-report.json`。离线测试 19+15 项：2026-11-26 补充实跑时执行，34 项通过（此前为静态计数、未执行）。 | **尚缺真实批次**：「Live noon extraction and production scheduling are outside its scope.」（README:32）——需真实 noon 账号与真实抽取对账；管道级配错事务与跨组织输入拒绝已于 2026-11-26 补充实跑（人工复核待定；他组织的 Pipeline 只验证了被拒，未用其自身数据跑通正向运行；口径见 [noon/README.md](../../tools/smoke/data-integration-wp2-8/noon/README.md)「Refused inputs of the Pipeline」）；`noon-preview` 未重跑。 |
| Amazon（经紫鸟） | **静态核实**：依据 [amazon/README.md](../../tools/smoke/data-integration-wp2-8/amazon/README.md) 与 `amazon/smoke.py`、`preview.py`、`transactions.py`、`reports.py`；**2026-11-27 补充实跑**（分支 `codex/amazon-input-refusals`，基线 `4994f7699`；GLM 编制执行，人工复核待定）：干净检出上 `run.sh amazon` exit 0，只覆盖下述两个 Pipeline 输入拒绝，其余仍是静态核实、未重跑 | **固定版本**：报表 v2→v3→v2，发布输出 v1/v2/v3（smoke.py:365、:477–479）；pin 含 branch/version/transaction_id/`expected_schema_hash`/`expected_schema`（:281–285）。**拒绝/差异**：交接阶段文件长度、SHA256、覆盖期、未确认上传、无数据月状态不符即拒且零发布（:184–204；reports.py:111–133）；同 fileId 改文件 409 且无变化（:177）；声明长度与字节不符 400（:207）；schema 读取他哈希 412（:332、:716）；他组织读数据集/事务/下载 403/404（:253–259）；取不到信封则 Connector `failed`、不确认月份（:234）；第 4 次运行绑定 v4 因 `total` STRING≠DOUBLE 在输入节点被拒、零提交（:746–757）；**Pipeline 输入拒绝（2026-11-27 补充实跑）**：正向 v2/v3/v2 之后、schema 闸门之前各用独立 Pipeline 运行两次，均停在输入节点——报表 v2 配 v3 事务：输入节点错误含 `batched_dataset_409_dataset_schema_transaction_mismatch`（:654）；同一用户在他组织以其自有 Pipeline（租户为他组织、owner 相同）、自建输出数据集、与第二次成功运行相同的 pin 运行：Dataset 服务 403/404，其输出数据集零版本（:671、:678）；两次均后继节点取消、零提交，输出与报表版本不变；每次拒绝前后原租户只读账号按最后成功输出 v3→事务→文件实际下载，字节与 SHA-256 四次一致，版本、分支头、两个数据集的租户与原 Pipeline 的租户/owner/pin 均不变（:635、:643）；行对账逐行逐值命名差异（transactions.py:95–113）。**mock**：CSV、登记与回执均为模拟输入，「Nothing here contacts Amazon or ziniao and no account is read.」（README:11–12）。**真实**：Connector、Dataset、Pipeline、PG16、rustfs 与 gateway。 | `python3 -B -m unittest discover -s tools/smoke/data-integration-wp2-8/amazon -v`；`bash tools/smoke/data-integration-wp2-3/run.sh amazon`；预览另需 `pnpm install --frozen-lockfile`、ego-browser、web 依赖，再 `run.sh amazon-preview`（README:6–7、:207–208）。报告 `amazon-report.json`（`files`、`pipeline.builds`、`pipeline.history`、`pipeline.refusals`、`schema_gate`）与 `preview-report.json`。离线测试 11+33+45 项：2026-11-27 补充实跑时执行，89 项通过（此前为静态计数、未执行）。 | **尚缺真实批次**：「Pending from the source side: a real Transaction View file and its column layout, the core endpoints `/api/report-files` and `/api/report-files/no-data`, …」（README:90–93）——需真实 Transaction View 文件、列布局与端点对账；管道级配错事务与跨租户输入拒绝已于 2026-11-27 补充实跑（人工复核待定；他组织的 Pipeline 只验证了被拒，未用其自身数据跑通正向运行；口径见 [amazon/README.md](../../tools/smoke/data-integration-wp2-8/amazon/README.md)「Refused inputs of the Pipeline」）；除这两个拒绝外其余检查本次未重跑，`amazon-preview` 未重跑。 |
| 领星 | **实跑**：最终提交的干净检出上 `run.sh lingxing` exit 0，66 项检查全过 | 下游一段 **A（限定）**，不构成验收标准 1 的真实源口径。**固定版本**：产品 v1/v2；成本 Pipeline 按 v1/v2/v1 三次运行发布输出 v1/v2/v3，pin 含 branch/version/transaction_id/`expected_schema_hash`。**输入契约（本轮新增）**：产品快照带正式 schema 发布——`cg_price`/`id`/`product_name`/`sku`，SKU 与成本为 STRING，内容哈希 `90fc93dc…`；只读方按版本+事务读取版本化 schema 并校验哈希，v1 在 v2 为头时答复不变；输出 `0007`、`0.00` 保持字符串。**拒绝/差异**：同 key 改内容 409；schema 读取配错事务 409、他哈希 412、同一用户在他组织 404；Pipeline 配错事务（Dataset 服务 409）与跨租户（404）两次运行均在输入节点被拒、零发布；历史幂等边界——契约前的旧批次以历史请求重放回原回执，同 key 带契约的请求 409 `IDEMPOTENCY_KEY_CONFLICT` 且零新版本，其版本的 schema 读取 422；页失败与源删除不留半成品。**mock**：`product/list` 分页响应本地合成（[smoke.py](../../tools/smoke/data-integration-wp2-8/smoke.py) 的 `pages()`），无真实账号、凭据或导出。**真实**：对象存储 RustFS 1.0.6、Connector（S3 源、范围受限临时凭据）、Dataset Versioning（PG16）、Pipeline 均为真实容器，以独立 oracle 对账（期望行值、输出字节 SHA256、schema 字段与内容哈希）。口径见 [WP2.8 README](../../tools/smoke/data-integration-wp2-8/README.md)。 | 候选提交的干净检出上 `python3 -m unittest discover -s tools/smoke/data-integration-wp2-8`（29 项离线）与 `bash tools/smoke/data-integration-wp2-3/run.sh lingxing`（入口 [run.sh](../../tools/smoke/data-integration-wp2-3/run.sh)；需 Docker Compose、Python 3、OpenSSL、curl）。证据目录打印在首行；核对 `product-report.json` 的 `checks`、`schema`、`legacy`、`pipeline.builds[].input_schema_hash`、`pipeline.refusals`。归档 `tools/smoke/data-integration-wp2-8/results/2026-11-26-lingxing/`（本机、非 Git 跟踪）。 | 真实领星对账未做：源端为 mock，需真实获批的领星导出核对字段映射与 source ownership；契约前发布的历史版本不可绑定契约（422），须按契约重新发布为新版本；Pipeline 保存图时不校验输入数据集归属，他组织的图可保存、运行期才拒绝（观察，待裁决，未改）；空快照发布待业务确认；noon 式浏览器检查不在本轮。 |
- B：出站 Webhook——[registrations.go:806](../../services/connector-management-service/internal/handlers/registrations.go) 真实 `client.Do`（当前每次调用仅一次请求、无自动重试循环）+ 历史 + 429 限流，单测覆盖（handlers_test.go:2000/2147，均在 `TestConnectionWebhookAndIcebergHandlers` 内）。**跨租户授权缺口（优先修复）**：`:737` 用非租户 `GetConnection` 按 ID 读取，缺资源租户前置校验；`:746` 的 owner、admin、权限（`connections:write`/`webhooks:invoke`）三条放行路径因此都不受租户约束——别家组织持有上述角色或权限的用户可调用本组织 Webhook，同一用户切换到另一组织后仍可凭 owner 身份调用。调用方须通过 JWT 认证，不是匿名无条件调用。不满足 P1 已验收链的租户标准，未纳入租户验收。**2026-11-17 注记（WP2.1，当前未提交工作树）**：InvokeWebhook/ListWebhookHistory（含两个 URL 别名）已改为 `GetConnectionForTenant` 租户内读取，跨租户统一 404 且经真实 HTTP+PG16 验收证明零出站/零历史副作用，同租户授权语义不变；工程验收见[安全验收报告](data-integration-s1-security-acceptance.md)。
- B：凭据密钥——[credentials.go:28-42](../../services/connector-management-service/internal/domain/credentials.go)：设置 `CREDENTIAL_ENCRYPTION_KEY` 时用独立 32 字节密钥；未设置时从 JWT secret 派生。当前代码允许派生，不强制独立配置（以上为基线 `424921bd` 状态）。**2026-11-17 注记（WP2.2，当前未提交工作树）**：生产/未知/`shared`/`staging` 等环境已改为缺独立 key 启动即拒（fail-closed，先于数据库连接），仅显式 dev/test 保留兼容 fallback，错误不回显密钥材料；工程验收见[安全验收报告](data-integration-s1-security-acceptance.md)。
- 后续（不在本期）：agent worker、Listeners 全家、Exports、OIDC。Email listeners 另有知识库注记：已有专属邮箱收单证（F091 故事 4），理顺时先与接入组核现有实现。

**缺口**：S3/PostgreSQL/MySQL 从「源码/线索」到真实源→发布端到端（复用现有 adapter 或补新实现由执行契约确定）；电商三个实现位置映射（T7，属 T0 跨仓复用判断的一部分）；Webhook 资源租户校验修复（不等 T6 归属裁决；**已完成并工程验收，未提交**——WP2.1）；生产环境强制独立凭据密钥（**已完成并工程验收，未提交**——WP2.2）；虚拟表假行问题（随连接器补齐一并处理或明确后续）。

**前置依赖/协作边界**：出站 Webhook 是「动作类型的副作用」通道，与本体构建 Action types（Side effects 细点 P1）、用例开发 Automate 协作（T6）；连接安全与安全与治理组协作；电商连接器可能涉及桌面端取件（紫鸟），与用例开发组边界待映射。

**验收标准（将来，未勾选）**：
1. 每个本期连接器（REST/文件/S3/PostgreSQL/MySQL/紫鸟/noon/领星）各有一条真实源→Dataset 发布→下载端到端验收（口径同 REST 现有链：真实字节、行数、hash、租户隔离、失败不发布半成品），矩阵登记证据路径。
2. 三个电商连接器完成实现位置映射表（在哪个仓/哪个服务/缺口清单），或确认需新建。
3. 出站 Webhook：`registrations.go:737` 改为按调用方租户读取资源后，三条放行路径各有跨组织拒绝的真实 HTTP 验收（含 owner 切换组织、他组织 admin、他组织持 `connections:write`/`webhooks:invoke`）；超时/失败/历史/限流行为有回归（自动重试如要做，先另定副作用幂等合同）。（该款验收标准已由 WP2.1 工程验收证据满足——见[安全验收报告](data-integration-s1-security-acceptance.md)：29/29 真实 HTTP+PG16 场景含全部所列拒绝路径；条款勾选随 DI-02 整项验收进行。）
4. 连接器凭据永不进入日志/公开 JSON（沿用 P1.2 已验收口径对新连接器逐个复验）；生产验收门槛：必须配置独立的 `CREDENTIAL_ENCRYPTION_KEY`，不以 JWT secret 派生密钥上线；门控方式实施时定，须有用例证明缺失时被拦下。（门控已由 WP2.2 实施并工程验收：缺失/空白/非法/非 32 字节/等于 JWT 派生值在 prod 及未知环境启动即拒，含先于 DB 连接的运行时顺序用例；见[安全验收报告](data-integration-s1-security-acceptance.md)。）
5. adapter 注册表与「本期连接器清单」一致：未注册/未完成的 adapter 在目录中不显示为可用类型。

## DI-03 Building pipelines（管道=研发代码）★

**优先级/阶段**：P0 / 阶段 1（规模 M，12-03~12-04，「补齐」，依赖 DI-01；12 细点）。做法与 Palantir 不同（d769，产品 11-13 定）：管道由研发写成代码、走评审、随版本发布；画布编辑不做。

**本期范围**：功能细点两个，优先级不同——Scheduling（管道定时）跟上级为 **P0**；Pipelines on unstructured data（对 CSV、JSON 文件推断结构；不扩成 PDF/图片 Media sets）单独标 **P2**（`data-integration::Building pipelines>>Pipelines on unstructured data`，`裁剪汇总.md:318`），**不作为 DI-03 的 P0 收尾门槛**。CSV 解析配置由 DI-08 负责持久化，本项消费同一份配置，不另建参数模型；JSON 结构推断（嵌套展开、类型推断）由本项负责。Incremental 后续、Streaming 后续；Pipeline security 官方标签为**后续**（其中移除安全标记类 11-07 判不做：我们没有标记体系）——本期不扩该特性，但**既有租户隔离与鉴权是本模块全部任务的验收底线**，不因「后续」放松；Getting started/Best practices 为研发参考说明文档。

**已有实现与证据**：
- B：管道 IR——[pipeline_ir.go](../../services/pipeline-build-service/internal/models/pipeline_ir.go)（pipeline_ir.v1，含测试）。
- A：定义与构建链——JobSpec canonical 定义、DryRun、发布映射、Build/Job 生命周期（P1.5 验收 9/9、26 项 PG）。
- A：执行——REST→Dataset→FASTER 轻量管道→下载主链验收（P1 最终）；执行体 [lightweight_runtime.go](../../services/pipeline-build-service/internal/handler/lightweight_runtime.go)。
- B：管道调度——[data_integration.go:199](../../services/pipeline-build-service/internal/handler/data_integration.go) RunDueScheduledPipelines、[repository.go:995](../../services/pipeline-build-service/internal/postgres/repository.go) ListDuePipelines/`:1020` `UpdatePipelineNextRun`、单测 data_integration_test.go:133（cron 重算 next run）。仅源码+单测，未做真实周期验收，不能用 P2.4 同步链的调度验收替代。该 run-due 路径在 [nextrun.go:4](../../services/pipeline-build-service/internal/domain/schedule/nextrun.go) 自称 legacy scheduler，入口是 HTTP `POST /pipelines/_scheduler/run-due`（[server.go:162](../../services/pipeline-build-service/internal/server/server.go)），无周期触发方。
- C：平台调度机制（ADR-0037）——[libs/event-scheduler](../../libs/event-scheduler/doc.go) 与 `cmd/schedules-tick` 有源码与单测：K8s CronJob 每分钟跑一次 tick，`SELECT … FOR UPDATE SKIP LOCKED` 认领到期定义并向 Kafka 发事件。该库当前唯一导入方是其自带 CLI（[cmd/schedules-tick/main.go:28](../../libs/event-scheduler/cmd/schedules-tick/main.go) 导入 event-scheduler、`:74` 实例化 Scheduler；另库内单测），自带 CLI 不等于业务接线。接线差距：无业务服务接入该库；`infra/helm` 下没有 schedules-tick 的 CronJob 部署模板（仅 `of-data-engine/templates/services.yaml` 注释与 `of-platform/README.md` 提及）；pipeline-build-service 无该事件的消费方。机制选择与批准门槛见 T8；**接线差距已由 WP3.1 评估成文（2026-11-17 工程评估完成）**：[T8 评估报告](data-integration-wp3-1-t8-scheduling-assessment.md)（登记时点快照：该报告基线 `f4c6194c`；机制未获批、本项调度验收条款不因此勾选）。
- C：变换执行面——lightweight_runtime.go:558 stack switch 无聚合/窗口；`:727` runJoin 无反连接（详见 DI-06）。
- C：CSV/JSON 推断——DVS CSV reader [file_rows.go:367-455](../../services/dataset-versioning-service/internal/handlers/file_rows.go) 固定首行表头/逗号 tab/BOM，非参数全集（CSV 参数化归 DI-08）；管道侧 dataset_input_real_dvs_test.go:16 读的是已导入 NDJSON，不是 raw 文件推断。
- 待对齐 T2（以 T0 为前提）：路线图与源规划按 PipelineDef/TypeScript/DuckDB 描述（「管道写成代码（PipelineDef）已有」），本仓实际是 Go `pipeline_ir.v1` + local-table runtime；不自行换引擎/改语言，「研发写代码→IR」的交付契约需架构组与数据与接入组共同裁定。

#### T2 研发定义交付的本地验收（2026-12-07）

在 OpenFoundry `35806248e` 上，使用 Docker 中的 Pipeline、Dataset 和 Connector 服务及合成订单，验证了独立调用方按指定提交构建、按事务下载和从运行详情反查提交。定义提交来自单独的临时 Git 仓库。正式交付契约仍待裁定。

| 核对项 | 操作与实测结果 |
| --- | --- |
| 定义与绑定 | 临时提交 `b5aa4cb6e63aad1ff7788d7c6002d8f2444415f6` 中的 `orders.json` 只选取 `order_id`、`amount_cents`。另一调用身份在独立克隆中运行同一提交的提交脚本，另行传入输入和输出数据集、分支、版本及输入事务。源 v2 已存在，实际绑定 `main` 的 v1。 |
| 构建与回读 | 运行 `452fcc34-3dbc-47ce-914b-4273ba68d895` 成功。输出节点的标识与数据集事务回执的 `metadata.transaction_rid` 一致。只读账号按已提交的输出 v1 事务 `f3b7d0c4-1d57-4ee9-8a38-0372837e4158` 找到唯一文件 `578c06bb-4a23-4529-a572-1ccfba900dea`，下载返回 HTTP 200。两行订单 `0007`、`0011` 的金额分别为 1255、0 分，源 v2 的 `0007` 为 1742 分。下载的 77 字节与基准产物逐字节一致，SHA-256 为 `70c343adc6b2829ea08bc1794ae2bb2f33f007aef89306704960f77b67da7054`。 |
| 反查定义 | 只读账号通过 `GET /api/v1/pipelines/{pipeline_id}/runs/{run_id}` 取得调用方传入的 `execution_context.definition`，其中包含仓库、提交、路径和文件摘要。第三个克隆按该提交读取 `orders.json`，重算 SHA-256 为 `6f5b2c5c53fcf67d05018dc30912d6ba06d6b0a9ea73024179bea56cfe8b6d8f`，与运行记录一致。未传 `context` 的对照运行只记录默认手动触发信息。 |

本次未验证服务端核验 Git 来源或评审状态。下方第 3 项维持未勾选。

**正式交付采用受控 CI，PR 继续人工评审、人工合并。** 人工合并到 `develop` 后，CI 读取此次合并对应的确切提交，使用该提交中的定义发起正式构建，并在运行记录中登记仓库、提交、定义路径和文件摘要。运行时信任获准的 CI 身份，本阶段不要求运行时向 Git 平台复核评审状态。

**实施与验收仍待完成。** #173 验证了调用方登记来源和按事务下载，尚未证明普通账号无法发起正式构建。下一批用同一订单定义和正式输出目标核对两种身份：普通账号被拒且不产生正式输出；受控 CI 按实际合并提交构建成功，只读账号按输出事务下载并反查同一提交。保留普通开发运行的现有用途。

**调度分项已闭合**：本模块 T8 已选 ADR-0037 CronJob→Kafka，WP3.2 工程实现与真实隔离 V1–V8 验收完成（[验收报告](data-integration-wp3-2-acceptance.md)），非生产部署、DI-03 不整体关闭。**剩余缺口**：代码交付契约落地（T2）；P2（批次 D，排在 C2 的 CSV 持久化配置交付之后，不阻塞本项 P0 收尾）：JSON 结构推断（嵌套展开策略、类型推断），CSV 通过 DI-08 的持久化配置接入。

**前置依赖/协作边界**：开工门槛是 DI-01 中 Dataset 的身份、版本、Schema、输入/输出发布和权限契约冻结（**已由 S1 工程契约 v1 满足，2026-11-17 冻结**，见[契约文档](data-integration-s1-dataset-contract.md)；不必等 Core 其余细点）；调度实现另以 T8 为前置；契约裁定涉及架构组；调度长期授权与 ADR-0025/ADR-0037 边界（现 P2.4 arm 身份重启/过期需重授权——不等于长期后台身份或统一 Automate）。

**验收标准（将来，未勾选）**：
1. 管道调度（按 T8 裁定的机制）：**至少两个自动到期周期**触发→Build→产物发布可核对（不以人工重复调用 run-due 冒充周期调度）；重启后按计划恢复；并发触发去重；身份失效可观察；失败不破坏旧产物（口径对照 P2.4/P2.5 已验收语义，但以管道自身链路执行）。
2. （P2，批次 D，排在 C2 的 CSV 持久化配置交付之后，不阻塞本项 P0 收尾）结构推断：CSV 使用 DI-08 同一份持久化解析配置，预览与执行结果一致；JSON 嵌套展开与类型推断有明确行为与单测；推断结果进 schema 可查。
3. 代码交付契约按 T2 裁决落地后：一条「研发代码→评审→IR→Build→产物」示范链路验收。
4. 不做画布编辑的边界保持：本项验收不新增任何画布编辑功能；租户/鉴权底线全项适用。

## DI-04 Maintaining pipelines（数据期望与健康检查）

**优先级/阶段**：P1 / 阶段 1（规模 S，01-25，「补齐」，依赖 DI-03；5 细点）。PL-26 更正：数据期望与健康检查照官方。

**本期范围**：Recommended health checks 与 Define data expectations 两个功能细点；其余三细点为说明文档。**类型口径待对齐（T3）**：产品 PL-26 写「6 类」，但官方 `health-checks/checks-reference/en.md:16-45` 按 Status/Time/Size/Content/Schema 五类列多种 check，data expectations 是独立定义；本需求的功能细点原文 `maintaining-pipelines/recommended-health-checks/en.md` 正文推荐 Schedule status、Schedule duration、Schema、Time since last updated、Data freshness、Sync status、Sync freshness 7 种（另提 Job status 作替代），文末汇总表为 5 列（Schema/TSLU/Data Freshness/Sync Freshness/Sync Status），也对不上 6——不发明 6 个名称，映射表与可观测性组共同确定。

**已有实现与证据**：
- B：[runners.go:297](../../services/pipeline-build-service/internal/domain/runners/runners.go) 健康检查枚举（当前仅 4 个）；`:457-476` evaluateCheck 只依据 `params.expect_passed`，不基于真实数据求值。
- B：runners_test.go:305 TestHealthCheckJobRunnerPostsQualityResult 仅证明上报形态。
- C：telemetry-governance 的 generic CRUD 不构成求值语义。
- D（他组声明待对接）：数据停更按店通知（G-09，可观测性 Data Health，路线图「已有/理顺」标签），本仓未核对。

**缺口**：类型映射；真实数据求值（行数/schema/空值/新鲜度等按官方 check 语义）；期望失败对构建的阻断语义。

**前置依赖/协作边界**：与可观测性组共用检查类型与通知口径；本项可先用 build 输入/输出合同落地，不等 DI-07 完整血缘应用链。

**验收标准（将来，未勾选）**：
1. 与可观测性组共同落「官方 check 类型 ↔ 本仓枚举 ↔ 通知渠道」映射表，经产品确认后实施。
2. 每类已落地 check 有基于真实数据的求值单测+一次真实构建集成验收。
3. 数据期望：input/pre 与 output/post 两个挂点、WARN/ABORT 两级处置、ABORT 后坏输出不可见（不发布）、结果绑定 build/version 可查，均有真实回归。
4. 现有 4 枚举与上报形态迁移不破坏（旧测试保持通过）。

## DI-05 Pipeline Builder Expressions（表达式库）★

**优先级/阶段**：P1 / 阶段 1（规模 M，02-01~02-02，「补齐」，依赖 DI-03）。官方 338 细点；本期按现有清单做，不做 338 全量（d769）。

**本期范围**：表达式库照现有清单核对+补缺，给研发写管道代码时调用；配置台不做表达式编辑。细点以官方全集为参照系，本期交付边界=冻结后的产品清单。

**已有实现与证据**：
- B：标量签名目录——`ScalarSignatureFor`（[catalog.go:75](../../libs/pipeline-expression/catalog.go)）。
- B：求值子集——[eval.go:462](../../libs/pipeline-expression/eval.go) evalCall 的 switch 仅覆盖部分函数（静态核对如 abs/lower/upper 等）；未知函数明确报错（保持该行为）。
- B：包内已有 haversine/type_inference 等单测（`haversine_test.go`、`type_inference_test.go`）。
- 关键事实：**签名目录 ≠ 可执行**——静态比对 `ScalarSignatureFor` 的 case 标签与 `evalCall` 的分支：声明 20 个函数名，其中 14 个有执行分支；ceil、floor、round、to_date、to_timestamp、geom_within 6 个**有签名，但 `evalCall` 无对应执行分支**（round/to_date/to_timestamp/geom_within 亦见于 [type_inference_test.go:327-356](../../libs/pipeline-expression/type_inference_test.go) 的类型推断测试，不是执行面）。这只是静态覆盖数字，不代表 14 个的语义已核对（null、类型、边界未逐项验证）。（group_by/window/pivot 属 TransformSignature，归 DI-06。）

**缺口**：「现有清单」成文化并与代码对表；签名/推导/求值三层一致性核对与补缺。

**前置依赖/协作边界**：依赖 DI-03 契约（表达式如何被研发代码调用）；旧 P3.2 类型规则（decimal/日期/时区/空值/标识符）归入本项与 DI-06/DI-08 的解析需要项（见计划批次映射）。

**验收标准（将来，未勾选）**：
1. 冻结产品表达式清单，逐项落五列核对：签名 / 类型推导 / 实际求值 / 测试 / 别名映射；补缺项列清单。
2. 每个清单内表达式：预览与正式执行对同样本输出一致；覆盖 null、类型错误、数值与日期边界用例（不以一个单测通过算完成）。
3. 目录声明但不可执行的项在 UI/API 不显示为可用；未知函数明确错误行为保持（回归用例）。
4. 不新增配置台表达式编辑入口。

## DI-06 Pipeline Builder Transforms（变换）

**优先级/阶段**：P1 / 阶段 1（规模 S，02-05，「补齐」，依赖 DI-03）。官方 89 细点；本期=现有变换核对 + 补 3 项（11-07 判）。

**本期范围与进展**：11 月 7 日的产品资料给出既有 25 项的总数。11 月 23 日用户保留输出映射并授权执行 01–24。24 项均已完成功能验收。第 25 项 UDF 待取得原名单条目或明确的管道原生执行用例后再定。另列的按条件聚合、窗口聚合和反连接已有轻量路径验收。[逐项清单与受测提交](data-integration-wp6-1-transform-inventory.md)

**运行边界**：静态 Python 用已保存管道和 sidecar 验证，LLM 节点用本地模型验证。动态 UDF 的表达式和 Python 执行边界见 WP6.4；分布式 Spark 路径仍待集群验收。[UDF 目录与执行边界](data-integration-wp6-4-udf-catalog-boundary.md) · [Spark 入口](https://github.com/zhusihan-python/OpenFoundry/blob/ace69f182470403bd7d2ef57a74251afe143eaae/services/pipeline-build-service/internal/handler/distributed_runtime.go)

**前置依赖/协作边界**：依赖 DI-03（执行 runtime 与契约）与 DI-05（聚合/窗口中的表达式语义）。

**原定验收标准**：
1. 25→静态 24+UDF 逐项映射表落盘（每项标注：同义/别名/缺失/重复/仅目录），经产品确认后作为验收清单基准；planned 项明确「本期补齐或移出目录」处置。
2. 3 个新建变换各有一条定义→Build→产物逐值比对的端到端验收，**同一样本的预览与正式执行输出逐值一致**，边界含：null 参与聚合、重复 key、反连接零匹配、窗口排序边界。
3. 动态 UDF 与静态目录的边界（何者可声明何者可执行）成文。

## DI-07 Data Lineage（数据血缘）

**优先级/阶段**：P1 / 阶段 2（规模 M，02-22，「新建」，依赖 DI-03；7 细点）。数据集到管道到对象到应用，改动前看影响面。

**本期范围**：全链血缘图谱与影响面；Understand and manage datasets 细点集中「血缘图里看预览、构建时间线、过期数据集」为 P2 子项；Understand permissions 后续（有标记体系后）。

**已有实现与证据**：
- B：服务——`services/lineage-service`：[server.go:88](../../services/lineage-service/internal/server/server.go) 触发血缘构建路由、handlers.go:117 起 handler 集。
- B：持久层——同一 main 接 PG（pgxpool，[main.go:78-117](../../services/lineage-service/cmd/lineage-service/main.go)），`lineage_nodes`/`lineage_relations` 有建表迁移与索引（[generalized_lineage.sql](../../services/lineage-service/internal/repo/migrations/20260425190000_generalized_lineage.sql)）——图谱数据有 PG 读写路径，**不得表述为整体不持久**；缺的是生产事件接线与全链重启验收。
- C：runtime read-model store 默认内存（main.go:68 runtime mode；`internal/lineagestore/` memory/cassandra 两种实现）。
- C：模型——[lineage.go:221](../../services/lineage-service/internal/models/lineage.go) NodeKind 仅 dataset/pipeline/workflow，**无 ontology/app 节点**，全链未成立。
- C：过滤——[filter.go:20](../../services/lineage-service/internal/lineage/filter.go) FilterGraphForClaims 是分类过滤；组织/项目隔离**未验收**，不因存在过滤代码视为已通过。
- B：前端——[LineagePage.tsx:444](../../apps/web/src/routes/lineage/LineagePage.tsx) 血缘图/影响面页面。
- A：发布侧写入——DVS 发布事务原子写血缘（publish.go:208；P1 链内血缘校验已验收）。

**缺口**：Ontology/App 节点与跨组资源/事件合同；生产事件接线；全链重启验收；branch/history；组织/项目隔离验收；「图里看预览/构建时间线/过期数据集」P2 子项。

**前置依赖/协作边界**：对象侧节点依赖本体构建 Indexing（同步入口记录数据集→对象映射）；应用节点依赖对象应用端；分支语义依赖全局分支（BR-01..26）；**不把延期的 Kafka/Iceberg 作为强制前置**。接口合同在批次 B/C 提前对齐，Ontology/App 全链在批次 E。

**验收标准（将来，未勾选）**：
1. 跨组 resource/event 合同（四类节点的事件来源与字段）评审通过并落 ADR 或接口文档。
2. 四类节点全链图端到端：一次真实数据变更后图上路径正确；影响面计算返回受影响下游清单。
3. PG 持久路径接入生产事件流；重启后全链图不丢（真实重启验收）。
4. 组织/项目隔离有跨租户拒绝的真实验收（对齐 P1 租户口径）。
5. branch/history 各有回归；P2 子项按产品节奏单独验收，不阻塞主链。

## DI-08 Dataset Preview（数据集预览与 Time Travel）

**优先级/阶段**：P1 / 阶段 1（规模 S，01-14~01-15，「补齐」，依赖 DI-01；4 细点：Overview、CSV parsing、Time Travel、FAQ）。

**本期范围**：看数据集内容、按版本回看；CSV 解析。官方 `time-travel/en.md:18` 能力面（单版本 data+schema、range diff、key matching、schema diff、query 随时间移动、bisect、retention）**未被产品裁剪——保留为整体目标，分批验收**，不默认不做。官方把 Time Travel 标为 [Beta]（`time-travel/en.md:12`），Beta 本身不构成延期授权。**CSV 解析配置由本项负责持久化**（按数据集版本存，预览与执行共用），DI-03 的结构推断与 DI-11 的文件输入消费同一份配置。

**基础预览与 SQL 扩展分开定义验收和关闭条件（T9 产品裁决）**：
- 基础预览：单版本 data+schema 回看、range diff、key matching、schema diff、bisect、retention 下的可读边界、CSV 解析。不依赖 SQL，可在本项 P1 窗口关闭。
- SQL 扩展：「Follow a SQL query through time」（Refine query 后随版本移动，`time-travel/en.md:50-54`）依赖 DI-09（阶段 4，P2）。产品在 T9 中定：随 DI-09 一起关闭，或保留在本项、作为本项的关闭门槛。裁决前本项不宣告整体完成。

**2026-12-03 分批验收。** 两次独立运行均使用 `34a1f719d`、本地 Docker 服务、测试租户和同一组两行订单；每批各自发布 v1 和 v2，事务 ID 在各自批次内核对。

- **WP8.1 页面历史预览通过。** Chromium 在详情页依次选择 [v2](evidence/di-08/step-1-v2.png)、[v1](evidence/di-08/step-2-v1.png)、[再次选择 v2](evidence/di-08/step-3-v2.png)。订单 `0007` 的金额依次为 1742、1255、1742，对照订单 `A-2` 始终为 820。每次选择的事务和两行页面值都与对应的只读下载一致。身份引导和用户资料使用本地桩，预览和下载经过真实服务。[页面取证](evidence/di-08/wp81-page.json) · [v1 下载](evidence/di-08/orders-v1.csv) · [v2 下载](evidence/di-08/orders-v2.csv)
- **WP8.2 固定版本 CSV 分隔符通过。** v2 成为最新版本后，按原事务读取的 v1 配置仍为分号，v2 为逗号。按版本调用预览和行扫描，两个入口都保留订单号前导零，且将带引号的 `east;west` 或 `east,west` 读为一个字段。每版下载与其发布输入逐字节相同。[配置、列序、行值和 SHA-256](evidence/di-08/wp82-delimiters.json)

**历史盘点时的实现与证据**：
- C：预览参数——[views_schema_preview.go:423](../../services/dataset-versioning-service/internal/handlers/views_schema_preview.go) previewQuery 仅 limit/offset/format，无 version/ts 入参。
- B：Time Travel 原语——GetViewAt（views_schema_preview.go:116 + [parity.go:1266](../../services/dataset-versioning-service/internal/repo/parity.go) ts/txnID 取视图）已实现但未接到预览 API。
- C：前端——[DatasetDetailPage.tsx:687](../../apps/web/src/routes/datasets/DatasetDetailPage.tsx) 版本列表（VersionsTable），列表≠按版本回看。
- C：CSV——[file_rows.go:367-455](../../services/dataset-versioning-service/internal/handlers/file_rows.go) 固定首行/逗号 tab/BOM；官方 csv-parsing 细点的参数全集未覆盖。
- A：版本绑定下载（P1 smoke「版本绑定下载」场景）；A：Excel 导入数据集的 /preview、/schema、/files/rows 三端一致（P3.1 验收）。

**历史盘点列出的缺口（本轮覆盖范围见上）**：预览 API 的 version/ts 参数映射；CSV 解析配置的持久化与参数化；基础预览能力（diff/key matching/schema diff/bisect/retention）的分批清单；SQL 扩展的归属（T9）。

**前置依赖/协作边界**：SQL 扩展依赖 DI-09；diff/retention 涉及版本保留策略（架构组）；CSV 配置的消费方为 DI-03（P2 结构推断）与 DI-11。

**跨期依赖**：批次 C 交付基础预览与 CSV 持久化配置；SQL 扩展按 T9 裁决处理——若随 DI-09 关闭，则本项在基础预览全部验收后即可关闭；若保留在本项，则本项在批次 F 随 DI-09 补验收后才关闭。两种情况都不把整个 DI-09 提前，也不形成环。

**验收标准（将来，未勾选）**：
1. `?branch=…&version=…/ts=…` 预览与该版本真实字节逐值一致（含 GetViewAt 语义复用）；版本列表点击进入历史预览。
2. CSV 参数（分隔符/表头行/编码/BOM）可配并有默认值，配置按数据集版本持久化，**预览、DI-03 推断与正式执行读同一份配置**；各参数有单测。
3. 基础预览能力落分批表（本批/后续），经产品确认；range diff、key matching、schema diff、bisect、retention 各自定义可判定样本或映射（如 retention=按保留策略的历史版本读取与过期不可读）；已裁剪项写明决定编号。
4. SQL 扩展：按 T9 裁决，在 DI-09 或本项下有 Refine query 随版本移动的端到端验收；关闭条件写入矩阵。

## DI-09 SQL in Foundry（SQL 查数据集与本体）

**优先级/阶段**：P2 / 阶段 4（规模 L，05-14~05-21，「新建」，依赖 DI-01；14 细点）。d775 进本期；Ontology SQL 官方 11-12 正式上线，属于自由分析。

**本期范围**：**SQL 查数据集与本体，双侧均为整项目标，14 细点全部保留为参照**（Overview、SQL Studio、worksheets、Marketplace、console、permissions、Ontology SQL functions、dialect、outputs、Furnace、Ontology SQL、examples、Arrow Flight SQL、Compute usage）。实施顺序 Dataset 首批、对象随后；**只有新的产品裁剪记录才能删减双侧任一保留能力**，本文不代决。

**已有实现与证据**：
- B：[flightsql/server.go:481](../../services/sql-bi-gateway-service/internal/flightsql/server.go) 是**真 Arrow FlightSQL gRPC** 服务（不是 TCP 壳——旧 README 说法过期）；[delegate.go:19](../../services/sql-bi-gateway-service/internal/flightsql/delegate.go) 远程 delegate 查询为真实实现；round_trip_test.go:25 SELECT 1 往返测试。
- C：**本地**查询引擎——[query-engine/context.go:118](../../libs/query-engine/context.go) ExecuteSQL 仅支持 literal SELECT，RegisterBatch/RegisterParquet 均 unsupported——真实数据集注册不成立（此限定不涉及远程 delegate）。
- C：saved query——handler/handlers.go:108 附近 owner=nil/stub。
- 设计存量（不等于上线）：ADR-0009（DataFusion+FlightSQL 内查询织构）、ADR-0014（退役 Trino、FlightSQL only）、ADR-0029（为 Iceberg 分析重新引入 Trino）。

**缺口**：数据集（Parquet/Arrow 批）注册进本地引擎；Ontology SQL；权限；worksheet/console 前端与保存执行；配额与计量；saved query 持久化与租户。

**前置依赖/协作边界**：引擎选型受 ADR-0009/0014/0029 约束（架构组）；Ontology SQL 与本体构建/查询侧协作；DI-08 的 SQL 相关预览在本项补验收。

**验收标准（将来，未勾选）**：
1. 标准 FlightSQL 客户端（含至少一种官方 SDK/CLI）对真实数据集 SELECT 返回逐值正确结果：覆盖过滤、关联、聚合，多类型列、null 处理、绑定数据集版本。
2. Ontology 侧整项目标保留：对象查询最小链路（过滤/关联/聚合）或产品裁剪记录，二者必有其一才能关闭对应细点。
3. worksheet/console：保存后重开可执行同样查询；权限按项目/角色（跨组织拒绝）；配额与取消可观察、审计可查。
4. 14 细点逐项对应「范围+验收/明确裁剪记录」；不以 SELECT 1 往返或 SQL 文本能保存代替查询能力验收。

## DI-10 Pipeline Builder（画布只读）★

**优先级/阶段**：P2 / 阶段 1（规模 S，02-19，「理顺」；14 细点）。d769：配置台画布只留着看（节点图、节点预览、构建详情），编辑不再加；撤销重做/复制粘贴/自动布局等后放。

**本期范围**：收敛为只读查看：Overview/Core concepts/Navigation/Tips 为说明；Functions Index、Input datasets、Transforms、Pipeline outputs 四功能细点「已有理顺」；Pipeline management、Schedules、Data expectations、Marketplace 等画布编辑细点按 d769 后续/不做；Branches 细点不做（管道分支归全局分支，11-07 判）。

**已有实现与证据**：
- C：[PipelineCanvas.tsx:87](../../apps/web/src/lib/components/pipeline/PipelineCanvas.tsx) 默认 `readOnly = false`；`:150` selectNode 与 readOnly 耦合——直接改默认值会连带禁用节点选择。
- C：[PipelineEditPage.tsx:807](../../apps/web/src/routes/pipelines/PipelineEditPage.tsx) 编辑页仍渲染画布且保留节点/Join/Union 修改、TransformStackEditor/JoinEditor、JSON/Save 等编辑入口。
- D：Functions Index/Input datasets/Transforms/Pipeline outputs 四细点路线图判「已有」，本轮未逐页核验完成度（批次 D 先核对再收敛）。

**缺口**：readonly 策略落地（保留节点选择/节点预览/构建详情，普通用户无编辑模式）；与研发代码发布路径的关系保持。

**前置依赖/协作边界**：只读收敛以批次 B2 研发代码发布路径已可用为前提；不删除研发发布 API；UI 负责人对界面收敛方案确认。

**验收标准（将来，未勾选）**：
1. 普通配置台用户进入画布**无编辑入口，且网络层无相关 mutation 请求**（可抓包核对）；编辑能力可门控保留仅用于研发发布链路，不给普通用户留可编辑模式。
2. 节点图、节点预览、构建历史/详情在只读模式全部可用（含节点选择）。
3. 不做撤销重做/复制粘贴/自动布局（出现即违规）；现有代码发布 API 保持可用（回归证明）。
4. 四个「已有」功能细点核对表落盘（页面存在/内容与官方概念对齐）。

## DI-11 Microsoft Excel（Transforms Excel Parser）

**优先级/阶段**：P2 / 阶段 1（规模 S，02-08~02-16，「补齐」，依赖 DI-01；1 细点：Transforms Excel Parser）。

**本期范围**：解析 Excel（管道变换），卖家报表大多是 Excel 或 CSV。**与 P3.1 已交付的普通上传导入是两回事**。官方格式面覆盖 xls/xlt/xltm/xltx/xlsx/xlsm（xlsb 不支持）及 `transforms-excel-parser/en.md:18-30` 的文件数据集输入、多 sheet/多输出、非表格抽取、errorDataframe、跨文件 schema——**均未被产品裁剪，保留为整体目标差距**；分批交付需产品明确清单（T5），禁止单方面把整需求缩为单 sheet/单格式。P3.1 的单 xlsx、≤1000 数据行、单 worksheet 是**已验收子能力的限制，不自动成为整需求的永久边界**。语言运行时按本仓代码管道契约，不引 Java/Spark 依赖。

**已有实现与证据**：
- A：普通上传导入——DVS [xlsximp/parser.go](../../services/dataset-versioning-service/internal/xlsximp/parser.go)（纯标准库有界 OOXML 解析，parser_test.go），多 sheet 中文工作簿真实 excelize 验收（P3.1；验收记录见计划历史章节，commit `664165f3` 为代码定位）。
- E：管道变换——raw workbook 作为管道输入的解析变换在本仓无实现（`424921bd` 盘点）。盘点范围与方法：本仓 services/libs/apps 与 infra 部署配置的静态检索（源码入口与目录核对），不外推外部部署或其他仓。盘点事实：管道输入路径读的是已导入 NDJSON（dataset_input_real_dvs_test.go:16），未定位 raw workbook 解析入口；Excel 相关字样在本仓并非零命中——DI-02 的 [adapters/excel/](../../services/connector-management-service/internal/adapters/excel) 源码、DVS xlsximp 及各自测试均有引用，但均不是管道变换实现。
- C：连接器侧 [adapters/excel/](../../services/connector-management-service/internal/adapters/excel) 源码目录存在、未注册接线（同 DI-02 接线面）。

**缺口**：raw workbook 管道输入链路；多格式/多 sheet/多输出/错误输出的分批范围裁定。

**前置依赖/协作边界**：依赖 DI-03 契约与 DI-06 变换框架；P3.1 OOXML 解析器可复用性由实现时评估（不预设）。

**验收标准（将来，未勾选）**：
1. 管道直接以 .xlsx 数据集为输入完成解析→变换→发布端到端验收（与上传导入路径并存且可区分）。
2. T5 裁决后分批清单逐批验收：官方格式集（xls/xlt/xltm/xltx/xlsx/xlsm）、多 sheet、错误行/errorDataframe、非表格抽取、跨文件 schema 至少各有「本批做/后续」的明确记录。
3. 大文件/损坏文件的拒绝行为明确（沿用 P3.1 有界口径）。

## DI-12 S3-compatible API for Foundry datasets

**优先级/阶段**：本期做·**优先级未定**（路线图暂按 P2 排，05-10~05-11）/ 阶段 4（规模 M，「新建」，依赖 DI-01；官方单页）。外部系统按 S3 协议读写数据集，有对接需求时。

**本期范围**：对外 S3 兼容端点。官方 `foundry-s3-api/en.md:18`：协议动作子集、RID/bucket 映射、path/key、branch/committed 事务、自动事务、凭据、multipart。**三件事严格区分**：S3 作为源连接器（DI-02）、内部对象存储/presign、对外 S3 兼容 API（本项）——前两者不能替代本项验收。普通 Dataset 的 S3 API **不依赖 Iceberg 上线**。

**已有实现与证据**：
- E：本仓无对外 Dataset S3 协议端点（`424921bd` 全仓盘点）。盘点范围与方法：本仓 services/libs/apps 与 infra 部署配置的静态检索（List/Head/Get/Put/Delete/SigV4/STS 等 S3 协议处理与验收记录），未定位对外端点实现；不外推外部部署或其他仓。与相邻能力严格区分：S3 源 adapter（DI-02，源码未接线）、内部对象存储/presign、ADR-0041 Iceberg catalog（现存设计待接线）都不等于、也不能替代本项的对外协议端点。
- 设计存量：ADR-0041 Iceberg catalog（S3 相邻能力）待接线，不等于本项、也非其前置。

**缺口**：盘点范围内无实现，需新建——动作子集、认证 profile（SigV4/STS）、RID/bucket 映射、branch/committed 事务语义、multipart 的范围决定待 T4。

**前置依赖/协作边界**：优先级待产品定（T4）；认证与安全组（凭据/签名/STS）、edge-gateway 暴露面协作；与 DI-01 Iceberg 细点裁决联动但不互为前置。

**验收标准（将来，未勾选）**：
1. 批次 A 裁定优先级与认证 profile 后：官方支持动作逐项映射并验收 List/Head/Get/Put/Delete 及 multipart（对应原文的支持子集，无需全 AWS API）；首批交付 List/Get/Put **不是全部目标**，其余动作在整项关闭前补齐或有裁剪记录。用标准 AWS SDK/CLI 验收（不用内部 presign 或 curl 仿造替代）。
2. RID/path/branch 语义：branch/committed 读取已提交视图、历史 txn 只读、写产生新事务，与 DVS 语义一致的真实回归；自动事务失败不提交。
3. 凭据/签名（SigV4/STS profile）与租户拒绝各有真实用例。

---

## 旧 P4 逐项映射（不以 T1/T2 笼统承接）

旧路线图 P4 相关能力按交付对象拆分；以下是盘点和重估清单，不是已完成声明。每项必须在实施前补齐责任人、真实证据和容量基准：

| P4 能力 | 本仓映射与当前边界 | 主要缺口 | 验收批次与可判定验收（或延期记录） |
| --- | --- | --- | --- |
| 对象存储配置与授权 | Dataset/DVS 版本、文件索引、发布事务（P1 A）；本地 backing 存储配置存在；Iceberg catalog 为相邻设计存量（ADR-0041 待接线） | 普通 Dataset、对象存储与 Iceberg 的存储边界、保留/回收语义、对象存储配置模型与按租户授权、容量指标 | C/F，随 DI-01/DI-09/DI-12 裁决；可判定验收=配置化对象存储上真实读写/下载与跨租户拒绝回归 |
| 分批读写 | DI-03 轻量 runtime 与 DVS **小样本文件读取**已验收（P1 口径）；DatasetRowSource 正式实现是一次 GET+JSON Decode、limit≤1000（[dataset_input_loader.go:18-20](../../services/pipeline-build-service/internal/handler/dataset_input_loader.go)、`:70-126`），不代表连续分批读取；当前轻量输出按整文件编码上传，**正式分批读写尚未验收——不能只做读，也不能把源码存在或一次读取称作分批能力已验收** | 批次格式、谓词/分页、版本绑定、并发读取、分批写与大文件基线 | B2/C/F；可判定验收=固定样本正式分批读+分批写逐值正确、内存有界 |
| 产物 manifest 提交 | 发布侧文件索引随发布事务原子写入（publish.go:208，P1 A）；Marketplace 数据集产品 manifest 是另一物，**不等于管道产物 manifest** | 输入/输出 manifest 的字段、版本绑定、校验、回滚及跨服务责任未统一 | B2/C；可判定验收=Build 产物 manifest 随发布提交、失败不留半成品 manifest |
| 固定输入快照 | P1.5 已验收 canonical JobSpec 绑定、输出事务/锁与多输出失败补偿（主计划 196/206/219–220）；**固定版本 runtime 未验收**：dataset_input_runtime_test.go:138–147 现显式拒绝 pinned version（`dataset_input_version_not_supported`），不能称固定输入 runtime 已完成 | 快照身份、不可变性、重试/重启、失败保旧和跨租户授权语义 | B2/C；可判定验收=同一固定输入两次构建产物逐值一致（可重现） |
| schema/逻辑版本关联 | canonical JobSpec 与定义版本绑定已验收（P1.5）；schema 与逻辑版本的关联合同未冻结 | schema 演进与逻辑版本联动、兼容性规则 | B2 契约冻结/C；可判定验收=版本关联可查、不兼容变更可检出 |
| 真实数据查询引擎 | DI-09 本地引擎仅 literal SELECT（C）；FlightSQL 服务与远程 delegate 真实（B） | 真实数据集注册、Ontology 侧、权限、配额 | F（DI-09）；可判定验收=标准 FlightSQL 客户端逐值正确（DI-09 验收 1） |
| 统一多输出发布 | P1.5 多输出失败补偿已验收（第二输出失败/拿锁失败/持久化失败，主计划 206/219–220）；**完整多输出原子发布（全部输出要么可见要么不可见）未验收**；raw Excel 管道变换未接线（E，DI-11） | 输出命名、原子可见性、部分失败/errorDataframe、manifest 关联和配额 | C/D（DI-06/DI-11）；可判定验收=多输出全部成功才可见、任一失败全部不可见 |
| 容量基准 | 当前仅有小样本/单链路验收（P1/P2/P3.1），不能外推大批量能力 | 文件大小、行数、列数、并发、吞吐、延迟、重启恢复和资源上限的可重复基准 | B2 冻结指标，C/F 实测；**初始基准=首档十万行多文件全量正确**（664165f3 文末：十万行只是初始建议基准，客户规模/延迟目标到手后记录并重新定标；正确性、内存有界、失败不暴露半成品门槛不因重新定标取消） |

上述 P4 项目分别落到 Dataset/连接器/管道/SQL/Excel/S3 的责任边界；主计划 P4 行的历史验收门槛（首档十万行多文件基准全量正确、输入固定可重现、内存有界、失败不暴露半成品、容量记录可复查）继续约束对应行；任何一项若决定后挪，必须记录产品裁剪或延期决定，不以“已有源码”替代验收。

## 跨期依赖与分阶段验收（防环、防提前宣告）

- DI-08 ↔ DI-09：Time Travel 的 query 随版本移动需要 SQL。批次 C 交付基础预览与 CSV 持久化配置；SQL 扩展按 T9 两种关闭方案处理——随 DI-09 关闭，则 DI-08 在基础预览全部验收后即可关闭；保留为 DI-08 门槛，则批次 F 随 DI-09 补验收后才关闭。两种情况都不把整个 DI-09 提前、不形成环。
- DI-07：接口合同批次 B/C 提前对齐；Ontology/App 全链放批次 E。
- DI-04：先用 build 输入/输出合同落地，不等完整血缘应用链。
- DI-10：只读收敛以批次 B2 研发代码发布可用为前提；保留节点选择/预览。
- **批次 B 并行门槛**：B2 先冻结 Dataset 身份、版本、Schema、输入/输出发布和权限契约——**已由 S1 工程契约 v1 满足（2026-11-17 冻结）**；B2 不等待 DI-01 的全部 Core 细点完成。Webhook 授权修复与安全门槛已于 2026-11-17 完成并通过工程验收（WP2.1/2.2，未提交工作树，见[安全验收报告](data-integration-s1-security-acceptance.md)）；连接器补差仍待做；T8 只阻塞 B2 的管道调度实现，不阻塞无关连接器或安全修复。
- **旧 P4 映射**：旧 P4 不笼统归入 T1/T2；逐项映射到对象存储配置与授权、分批读写、manifest 提交、固定输入快照、schema/逻辑版本关联、真实数据查询引擎、统一多输出发布和容量基准，并为每项指定当前证据、缺口、责任人和后续验收批次（见「旧 P4 逐项映射」表）。
- 以上均为分阶段验收，整体目标不变、不隐式删减。

## 待对齐项（不擅自决策；T0 重估完成是批次 B 正式业务实现与正式排期的前置，T1–T9 仍只阻塞各自受影响工作、不构成批次 B 的整体前置）

| # | 事项 | Owner | 影响需求 | 未决期间可推进 |
| --- | --- | --- | --- | --- |
| T0 | 交付库重估（交付库已定为 OpenFoundry@`424921bd`）：**工程重估与复核完成（2026-11-17）**——[T0 重估报告](data-integration-openfoundry-t0-reestimate.md)按本仓已有证据、缺口、规模、依赖和排期假设完成 12 项复核（bottom-up 工作包，已知必做合计 314–555 工程人日，替代情景/未知量单列；跨仓复用仍须补源码位置/责任人/接口，不因未找到实现默认分仓交付）。编制 GLM-5.3、工程确认 Codex（12 项实际 review 及算术/范围/依赖复核通过；用户已明确委托）。原「负责人确认记录」如实细化为：用户授权编制与委托 review、GLM 编制、Codex 逐项工程确认记录均已形成；Allen（源路线图负责人）尚未逐项确认人日/日期——属正式跨组/日期承诺另行确认，不伪写批准。完成的是工程估算，非产品/架构裁决；源路线图估算/日期不转成本仓承诺 | 产品 + 项目负责人 + 数据与接入组 | DI-01..DI-12、全部批次规模/日期 | T0 工程门槛已满足；后续实施仍受 T1–T9 各自约束（各只约束其受影响实施）；路线图日期只作目标日期；T0 完成后用户已另行授权推进 S1 契约冻结与 WP2.1/2.2 安全修复（均已工程验收，见报告）；业务实现仍按批次计划另行授权，不因上述完成自动开启 |
| T1 | Core 细点继承冲突：Media sets/Iceberg 有独立「后续」条目；Virtual tables/Views 无独立条目、属路线图「建议后挪」；Marketplace 产品中的虚拟表另有「随虚拟表一起后续」注记——与「细点默认跟上级 P0」的关系需裁决 | 产品 + 路线图（数据与接入组复核） | DI-01、DI-02、DI-12 | Datasets/Builds/Schedules/Branching/CDC 细节、Views 元数据现状核对；先做 Marketplace 注记与虚拟表来源映射 |
| T2 | 管道代码交付契约：源规划 PipelineDef/TS/DuckDB vs 本仓 Go pipeline_ir.v1/local-table（不自行换引擎/改语言） | 架构组 + 数据与接入组 | DI-03/05/06/11 | 调度真实周期验收、表达式/变换执行核对（不依赖契约终稿） |
| T3 | 健康检查类型映射：PL-26「6 类」vs 官方 checks-reference 五类 + expectations 独立；同时核对 `maintaining-pipelines/recommended-health-checks/en.md` 的推荐项与汇总表 | 数据与接入组 × 可观测性组 | DI-04、DI-01 | input/pre+output/post 合同、求值框架 |
| T4 | S3 兼容 API 优先级（路线图暂按 P2） | 产品 | DI-12 | 动作子集与认证 profile 草案、全仓盘点 |
| T5 | 已选 A：单 XLSX 链路、多 sheet/多输出及错误隔离、格式扩展、抽取与跨文件 schema、全量容量验收。[决策记录](data-integration-wp11-1-excel-parser-t5.md) | 产品（数据与接入组起草） | DI-11 | 首批为 raw XLSX 管道输入；客户样本与实施验收待补 |
| T6 | 出站 Webhook 归属（Data Connection 细点 vs Action 副作用）与租户修法 | 数据与接入组 × 本体构建/用例开发 | DI-02 | registrations.go:737/:746 租户修复（**已完成并工程验收，未提交**——WP2.1；T6 归属裁决本身仍待决） |
| T7 | 电商连接器（紫鸟/noon/领星）实现位置映射 | 数据与接入组（Allen） | DI-02 | 通用连接器补差不依赖此项 |
| T8 | 本模块已选 ADR-0037 CronJob→Kafka，WP3.2 工程实现与真实隔离验收完成；四方案及批准门槛历史见 [WP3.1 评估](data-integration-wp3-1-t8-scheduling-assessment.md) | 架构组 + 数据与接入组 + 平台运行时 | DI-01、DI-03 | 本模块调度 gate 已满足，见[验收报告](data-integration-wp3-2-acceptance.md)与[决策记录](data-integration-t8-scheduling-decision.md)；生产前置仍按[部署 profile](data-integration-wp3-2-deployment-profile.md)，不整体关闭 DI-03/B2、不改变其他 T 项 |
| T9 | DI-08 基础预览与 SQL 扩展的产品关闭条件：基础预览可在 P1 关闭；Follow a SQL query through time 要么随 DI-09 关闭，要么保留为 DI-08 关闭门槛；Time Travel 的 Beta 标记不构成延期授权 | 产品 + 数据与接入组 | DI-08、DI-09 | 基础预览、CSV 持久化配置和非 SQL 验收可继续；DI-09 SQL 主链不提前

## 跨模块协作边界

- **本体 Indexing（对象侧同步入口）**：DI-01 数据集概念的消费方；DI-07 对象节点的数据来源；对外叫法照官方、内部实现走自研同步入口。
- **对象应用端（Workshop/Object Views/Object Explorer）**：DI-07 应用节点；DI-09 Ontology SQL 的查询对象。
- **可观测性（Data Health G-09、Health checks 平台）**：DI-04 类型映射与通知渠道；DI-01 健康检查概念。
- **全局分支（BR-01..26，开发者工具链）**：DI-01 Branching 与管道分支归属（画布 Branches 细点不做）；DI-07 分支血缘。
- **安全与治理（Concepts：项目/角色/标记）**：各 DI 资源的项目/角色权限统一模型；受限视图后续联动 DI-01 Views。
- **Action 出站调用（本体构建 Side effects、用例开发 Automate）**：DI-02 Webhooks 是其通道之一（T6）。

## 证据入口清单（不扫描 results 大目录，只引以下入口）

- P1 最终：[tools/smoke/business-platform-p1/results/2026-11-13-build-http/summary.md](../../tools/smoke/business-platform-p1/results/2026-11-13-build-http/summary.md)
- P2 最终：[tools/smoke/business-platform-p2-6/results/w9/final-seal-attempt1/FINAL-BRIEF.md](../../tools/smoke/business-platform-p2-6/results/w9/final-seal-attempt1/FINAL-BRIEF.md)（及同目录 seal/terminal）
- P3.1：本文档「来源」节 + [business-platform-implementation-plan.md](business-platform-implementation-plan.md) P3.1 章节（commit `664165f3` 为代码定位）
- WP2.8 下游（noon / Amazon / 领星，源端均为 mock）：入口命令与口径见 [WP2.8 README](../../tools/smoke/data-integration-wp2-8/README.md)、[noon/README.md](../../tools/smoke/data-integration-wp2-8/noon/README.md)、[amazon/README.md](../../tools/smoke/data-integration-wp2-8/amazon/README.md)，登记见 DI-02 节 2026-11-26 表（三源各一行；noon 与 Amazon 在该轮仅静态核实、未重跑；noon 与 Amazon 的 Pipeline 输入拒绝另有 2026-11-26、2026-11-27 补充实跑，见其行）；领星归档 `tools/smoke/data-integration-wp2-8/results/2026-11-26-lingxing/`（本机工作树文件、非 Git 跟踪）。
- 各 DI 节内 file:line 定位（2026-11-16 静态复核；后续代码演进请随验收更新）。
- 存放说明：P1/P2 的 results 归档为本机工作树文件、非 Git 跟踪（fresh clone 不自带，获取位置即上述本机路径）；源码/测试/fixture/验收工具脚本在 Git 内。
