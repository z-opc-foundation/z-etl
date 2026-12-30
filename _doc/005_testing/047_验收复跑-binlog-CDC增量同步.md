# 验收复跑 · MySQL binlog CDC 增量同步（2026-12-30）

> 边界：本地 H2 + **合成 zendesk `Event` 流**验证 binlog 消费/位点续传/CDC 落库语义；
> **未连真实 MySQL / 生产 RDS**，真实 `BinaryLogClient` 连接路径仅编译通过、未做 live 验证。
> 验证命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17) mvn -pl z-etl-core,z-etl-web -am test`（JDK 17）。

## 1. 落地内容

| 部件 | 落点 | 说明 |
|---|---|---|
| CDC 源 | `connector/BinlogCdcSource` + `OperatorType.CDC_SOURCE`（`cdc.source`） | MySQL ROW binlog（`WRITE_ROWS`/`UPDATE_ROWS`/`DELETE_ROWS` 及 `EXT_*`）；`TABLE_MAP` 取库表/列名；`ROTATE` 切换文件名；XID/QUERY/HEARTBEAT 忽略 |
| 操作列 | `options.opColumn`（默认 `__op`） | 值 `INSERT` / `UPDATE` / `DELETE`；UPDATE 取后镜像、DELETE 取前镜像；`options.columns` 投影不含的列丢弃 |
| 位点续传 | `__binlog__`（LONG，事件 `nextPosition`）+ `__binlog_file__`（文件名） | 续跑跳过同文件 `nextPosition <= 已存位点` 的事件；轮转到更晚文件名继续；位点不进业务行 |
| 端点 SPI | `spi/BinlogEndpoint` + `BinlogEndpointProvider` | 从 JDBC URL（`jdbc:mysql://` / `jdbc:mariadb://`）解析 host/port/schema；口令不出 `toString`/异常；`RegistryDataSourceProvider` 与 `MapDataSourceProvider` 均实现 |
| 授权/校验 | `JobDescriptorValidator` + `PipelineValidator` | 要求 `source.dataSourceRef`、`options.database`、至少一个 `table`/`tables`；库表/列/操作列过 `Identifiers` 白名单 |
| CDC 落库 | `JdbcUpsertWriter` + `UpsertDialect.deleteSql` + `writeMode: cdc` | DELETE 按 `idempotencyKey` 删；INSERT/UPDATE 走方言 upsert（MySQL/PG/H2/GENERIC 两段式）；操作列不落目标表 |
| 线性/DAG 打通 | `ConnectorFactory`（注入 `dataSourceRef`）、`PipelineSpec.fromJobDescriptor`、`EtlEngine` 页级位点推进、`PipelineExecutor` 末尾落位点 | `cdc.source` 经 `PipelineSpec` 可编译为 DAG 节点；线性作业自动推导 `watermark.column=__binlog__`、`tiebreakColumn=__binlog_file__` |

## 2. 配置示例（线性 job 描述）

```yaml
name: cdc-orders
mode: auto
source:
  type: cdc
  dataSourceRef: ds-mysql-src
  options:
    database: shop
    table: orders              # 或 tables: [orders, order_items]
    columns: [id, name, amount] # 可选投影
    opColumn: __op             # 可选，默认 __op
    idleTimeoutMs: 5000        # 无新事件即结束本轮（下一轮从位点续拉）
target:
  type: jdbc
  dataSourceRef: ds-h2-dst
  table: orders
  writeMode: cdc
idempotencyKey: [id]
```

## 3. 实测用例（全部通过）

| 用例 | 覆盖 | 结果 |
|---|---|---|
| `BinlogCdcSourceTest`（5 例） | URL 解析/口令不泄露；`ROTATE`+`TABLE_MAP`+WRITE/UPDATE/DELETE+XID 跳过；表过滤；列投影与自定义 `opColumn`；同文件位点跳过 + 轮转后继续；非法配置拒绝 | 5/5 |
| `BinlogCdcEndToEndTest`（3 例） | 线性 `EtlEngine` → H2 目标（INSERT/UPDATE/DELETE 真生效、`__op` 不入表、checkpoint `__binlog__=600`/`__binlog_file__=mysql-bin.000001`）；二次运行从位点续跑只应用新事件；`PipelineSpec` 编译 DAG + `PipelineExecutor` 落位点；不完整配置校验报错 | 3/3 |
| 全量回归 | `z-etl-core` 291 / `z-etl-web` 19 / `z-etl-spring-boot-starter` 1 | 0 失败 0 错误 |

## 4. 未做 / 边界

- 未连真实 MySQL 验证 `BinaryLogClient.connect()` 实流（需 MySQL 开启 `binlog_format=ROW` 且授予 REPLICATION 权限；本地无可用 MySQL 实例）。
- 仅支持 MySQL / MariaDB；`binlog_row_metadata=MINIMAL` 时 `TABLE_MAP` 无列名，按 `col1..colN` 兜底（生产建议 `FULL` 或在 `columns` 处理前确认列名元数据）。
- 不做全量快照 + 增量衔接（全量首跑请用 `jdbc` 源，CDC 只负责位点之后的增量）。
