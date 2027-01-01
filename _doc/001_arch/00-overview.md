# 001_arch · z-etl 架构总览

> 落点：需求 008「数据集成（z-dms + z-etl）」的 z-etl 侧 M1 骨架（TASK-20261012-013）。

## 1. 一句话

z-etl 是一个**单机线程池起步**的 ETL 引擎：把「作业描述（JSON/yml）」翻译成
**reader → transform 链 → writer** 的执行流水线，管住「全量首跑 → 自动切增量」两段模式、
**幂等重跑**与**搬运后双口径对账**。

## 2. 分层

```
┌──────────────────────────────────────────────────────────────┐
│ z-etl-web（管控面）                                            │
│   REST: 登记 / 触发 / 看水位 / 看履历                          │
│   EtlModuleDataSource: z.base.db.etl.* + @MapperScan → 本域    │
└───────────────────────────┬──────────────────────────────────┘
                            │
┌───────────────────────────▼──────────────────────────────────┐
│ z-etl-core（引擎）                                              │
│                                                               │
│   job/       JobDescriptor + Parser(JSON/yml) + Validator      │
│   spi/       DataSourceProvider（z-dms 的接入点）              │
│   reader/    JdbcRowReader：分页游标 + 水位过滤 + SQL 下推       │
│   transform/ TransformChain → 字段映射 → 行级表达式 → 脚本沙箱 → 类型归一 │
│   writer/    JdbcUpsertWriter：批量 upsert + 幂等键             │
│   checkpoint/水位存储（落库 etl_job_checkpoint）               │
│   reconcile/ Reconciler：行数 + 校验和双口径                    │
│   engine/    EtlEngine（编排）+ JobRepository（落库）+ EtlSchema│
└──────────────────────────────────────────────────────────────┘
```

## 3. 数据流

```
z-dms DataSourceDef ──(DataSourceProvider)──► 源库
                                                │
                    JdbcRowReader（分页 + 水位过滤 + SQL 下推：过滤/列裁剪/聚合）
                                                │  Map<列,值>
                    字段映射（改名 + 落库类型）
                                                │  Map<目标列,值>
                    行级表达式（z-util-expr-zlang ZLANG / GROOVY 沙箱）
                    脚本沙箱（z-script：GROOVY / ZLANG，超时 + 产出上限）
                    类型归一（链尾收口：类型 + 定点小数位 + 空值策略）
                                                │  Map<目标列,值>
                    JdbcUpsertWriter（按幂等键 upsert）
                                                │
                                                ▼
                                             目标库
```

跑完做**对账**（源/目标各扫一次：行数 + 幂等键多重集校验和），再落**水位**（首跑落全量水位 ⇒ 下次自动切增量）。

## 4. 引擎自身的三张表

| 表 | 用途 | 落点 |
|---|---|---|
| `etl_job_def` | 作业定义（描述 JSON + yml 两份文本） | 「可落库、可重跑」 |
| `etl_job_checkpoint` | 水位（列 / 类型 / 值 / 上次模式 / 时间） | 「首跑后自动切增量」「断点续传」 |
| `etl_job_run` | 运行履历（读/写行数、对账结果、水位前后值） | 观测与排障 |

DDL 见 `com.zifang.z.etl.core.engine.EtlSchema`（`CREATE TABLE IF NOT EXISTS`，幂等）。

> ⚠️ 这三张表属于**引擎自身的元数据库**（`z.base.db.etl.*`），与「被搬运的业务表」是两回事：
> 前者本仓自建自管；后者本仓**只读不建**。

## 5. 关键设计取舍

| 取舍 | 决定 | 理由 |
|---|---|---|
| 分页 vs 流式 | 分页游标（`LIMIT ? OFFSET ?`），每页物化 | 零件面（`DynamicQuery.list()`）没有流式口（notes §9.6.1 E3）；三方言同写法，不需要逐方言分叉 |
| 幂等 | 目标表幂等键列上**唯一约束** + upsert | 零件面只有 insert/update，无 upsert、无幂等键（notes §9.6.1 E7） |
| 类型归一 | 引擎层声明式规则（`type: LONG/STRING/BIGDECIMAL/...`） | JDBC 给原生类型、Excel 给全 String、内存 SQL 给浮点，三套语义必须各自落规则（notes §9.6.1 E1） |
| 金额 | 一律 `BIGDECIMAL` | 内存 SQL 是浮点语义，实测 `80.00*1.13=90.39999999999999`（notes §9.2.3） |
| 水位 | 引擎层自建（`etl_job_checkpoint`） | 五个零件面无位点概念；`maxRows` 是静默截断不是水位（notes §9.6.1 E2 / E5） |
| 对账 | 两侧整表扫，行数 + 键多重集校验和 | 与顺序无关的校验和能同时抓住漏行与重行 |
| 标识符 | 全过 `Identifiers.require()` 白名单 | 表名/列名只能拼进 SQL 文本，注入面在名字域（notes §9.1.1） |
| 行级表达式引擎 | `ZLANG`（z-util-expr-zlang）默认；`GROOVY` 走 **z-script 沙箱** | z-util-expr-groovy 的裸 `GroovyExecutor` 无沙箱（=RCE），不用；ZLANG 表达式算术走 double，金额用它会失真 |
| 脚本沙箱 | z-script `GroovySandbox`（默认）/ `ZLangSandbox`，**LUA 硬拒绝** | TASK-010 实测：LUA 无沙箱无超时、`os.execute` 可逃逸；Groovy/ZLANG 有策略白名单 + 墙钟超时 |
| SQL 下推 | 过滤 + 列裁剪 + 聚合（`GROUP BY` + 函数白名单） | 把计算推到源库；聚合表达式无法参数绑定 ⇒ 只放行「函数白名单 + 标识符白名单」的组合 |
| 调度 | 不自造 | 触发交 z-schedule（需求 008「不包含」） |

## 6. 已知边界（M1 口径）

- 增量目前只有「水位列 > 上次水位」这一种形态（LONG / TIMESTAMP），**断点续传的批内位点**属 TASK-20261012-014；
- transform 链已含四类算子（字段映射 / 行级表达式 / 脚本沙箱 / 类型归一），**SQL pushdown** 作用在取数阶段；
  **可视化转换编辑器**不做（卡面纪律，M4 可选项）；
- **LUA 不开放**（沙箱无超时、`os.execute` 实测能逃逸）⇒ 引擎层对 LUA 引擎**硬拒绝**（作业描述校验直接报错）；
- **沙箱无内存配额**（TASK-010 实测，z-script 侧零件缺口）⇒ 引擎侧兜一道「单步产出大小上限」，
  真正的 JVM 堆配额需 z-script 仓补（见任务卡「人工执行清单」）；
- ⚠️ **Groovy 沙箱有 JDK 版本边界**：z-script 用 Groovy 3.0.9，其 ASM 读不了高版本 class 文件 ——
  实测 **JDK 8 ✓ / JDK 17 ✓ / JDK 23 ✗**（脚本里引用 JDK 类时报
  `Unsupported class file major version 67`）⇒ 运行 z-etl（含脚本清洗步骤）的 JDK 需 ≤ 17，
  或升级 z-script 的 Groovy 版本；
- 不做分布式 master-worker，不做可视化编辑器。
- **CDC 口径（2026-12-30 更新）**：已支持 MySQL ROW binlog 增量源（`cdc.source`，`BinaryLogClient` 阻塞消费 + `__binlog__`/`__binlog_file__` 位点续传）与 JDBC 目标 `writeMode: cdc`（DELETE 按幂等键删除，INSERT/UPDATE 幂等 upsert，操作列 `__op` 不落目标表）；不做通用流式事件平台、不做 Debezium / 全量快照切换。

## 7. 数据流管道（Flink 式，第二种玩法）

在「线性 job」之上，z-etl 现在支持把整条处理过程声明成 **DAG**（`pipeline/` 声明模型 +
`runtime/` 流式执行内核 + `operator/` 算子集 + `optimize/` 计划优化器）：

- **声明**：`PipelineSpec`（JSON/yml），节点带命名空间类型串（Kestra 式：`jdbc.source` /
  `window.aggregate`），边连成 DAG；校验器管 id 唯一、源/汇形态、环检测（报成环节点）。
- **执行**（`PipelineExecutor`）：源拉一条 → 沿 DAG 推到底（单线程定序，结果可复现）；
  全局水位 = 各活跃源最小值；水位推进沿拓扑序传播并触发事件时间定时器；流结束水位推到最大
  ⇒ 全部窗口结算；反向拓扑序关算子（汇刷批）→ 存状态快照 → 落水位游标。
- **算子**：filter（旁路输出 rejectedTo 死信）/ map / script（z-script 沙箱，可整行替换）/
  field.mapping / type.normalize / union / aggregate（键控滚动）/ window.aggregate
  （tumbling/sliding/session/global + allowedLateness 迟到重发）/ dedup / join / 三种 sink。
- **状态**：`HeapStateBackend` 的键控状态（ValueState/ListState/MapState，`setCurrentKey` 口径
  对齐 Flink），跑完快照进 `PipelineStateStore`，下轮恢复。
- **优化**：`PlanOptimizer` 固定规则循环 —— 过滤下推（只推显式 `sql`，ZLANG/GROOVY 不翻译不猜）/
  相邻 map 合并 / 死节点摘除；`explain()` 出文本计划；**投影下推刻意不做**（列引用静态不可知）。
- **兼容**：旧 `JobDescriptor` 一行编译成等价线性管道（`PipelineSpec.fromJobDescriptor`），
  端到端落表与旧引擎逐字段一致（`PipelineEndToEndTest` 验收）。
- **安全边界不变**：LUA/JS 硬拒绝、标识符白名单、聚合函数白名单、脚本超时/产出上限；
  「不做运行时事件流（归 z-mq）」的分工也不变 —— 管道的「流式」指记录级推送执行，数据仍是存量批量。

验收：`PipelineEndToEndTest`（9 项）+ `PipelinePlannerTest`（10 项），本地 H2。
