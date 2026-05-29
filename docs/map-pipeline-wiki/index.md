# Map Pipeline 操作手册 Wiki

captured: 2026-05-21T17:28:44+08:00

权威来源： https://confluence.shopee.io/pages/viewpage.action?pageId=795446499

说明：当前第一版主要基于 Confluence 父页面“工程操作手册”的页面树；子页面正文还需要逐页采集，因此大多数页面为 `draft / confidence: low`。

## 快速入口

- 原始采集：raw/confluence/map-team/engineering-ops-handbook-page-tree.md
- Agent 规则：AGENTS.md
- 术语表：glossary.md
- 变更日志：log.md

## 页面索引

### 操作手册
- [pipeline3.0 - spx 坐标准确率统计](operations/pipeline3-spx-coordinate-accuracy-stats.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [pipeline3.0 - T+1 入库数据](operations/pipeline3-t-1-ingest.md) — source-captured / confidence: high / 已采集 Confluence 正文
- [pipeline3.0 - 各国家全量分发处理策略记录](operations/pipeline3-country-full-distribution-strategy.md) — source-captured / confidence: medium / 已采集 Confluence 策略记录
- [Pipeline3.0 - address_std数据入库（ad3修改）](operations/pipeline3-address-std-ingest-ad3modify.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline3.0 - vip数据入库](operations/pipeline3-vip-ingest.md) — source-captured / confidence: low / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline3.0-不入库数据进行标准化操作](operations/pipeline3-ingest-standardization.md) — source-captured / confidence: low / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline3.0 - 分拆/合并/下线/打标](operations/pipeline3-split-merge-offline-tagging.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline3.0 - 增量入库](operations/pipeline3-incrementalingest.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline3.0 - 挖掘数据入库操作手册](operations/pipeline3-mining-dataingest.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline3.0 - 数据发布记录](operations/pipeline3-release-log.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline3.0 - 数据重刷](operations/pipeline3-data-refresh.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline3.0-热度对外输出](operations/pipeline3-hotness.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline3.0-父子点数据操作规范](operations/pipeline3-parent-child-poi.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline3.0 白名单任务](operations/pipeline3-whitelist.md) — source-captured / confidence: low / 已采集 Confluence 正文；截图细节仍需人工确认
- [pipeline 3.0 - ES 注入](operations/pipeline3-es.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [pipeline 3.0 - 只聚不融使用说明](operations/pipeline3-cluster-only-no-merge.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline 3.0-全量表合并操作手册](operations/pipeline3-full-table-merge.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline 3.0 - 注入向量数据](operations/pipeline3-vector-injection.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [Pipeline-各国家数据入库截止时间](operations/pipeline-country-ingest-cutoff-time.md) — source-captured / confidence: low / 已采集 Confluence 正文；截图细节仍需人工确认

- [Pipeline3.0 - pp2index/index2pps 关系异常修复与重融](operations/pipeline3-pp-index-relationship-repair-refusion.md) — local-runbook / confidence: medium / 用户流程整理；真实表 schema、Hive->HBase 任务名和生产执行参数待人工确认

### 查询指南
- [Pipeline3.0 - ES 数据查询](query/pipeline3-es-data-query.md) — source-captured / confidence: medium / 已采集 Confluence 正文
- [Pipeline3.0 - Hbase/Hive数据同步](query/pipeline3-hbase-hivedata-sync.md) — source-captured / confidence: medium / 已采集 Confluence 正文
- [Pipeline3.0-POI与门址数据查询分析（es+kibana 使用手册）](query/pipeline3-poi-addressdata-query-es-kibana.md) — source-captured / confidence: medium / 已采集 Confluence 链接页与 Google Docs 正文；截图细节仍需人工确认
- [Pipeline3.0-TopN query ac中间结果获取操作](query/pipeline3-topn-query-ac.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认

### 平台 / 工具
- [pipeline3.0 - 【工具】召回&判重&落盘&后处理](tools/pipeline3-tool-recall-dedup-persist-postprocess.md) — source-captured / confidence: high / 已采集 Confluence 正文；末尾 SQL 细节需回原文确认
- [pipeline3.0 - 指标监控告警平台](tools/pipeline3-monitoring-alert.md) — source-captured / confidence: high / 已采集 Confluence 正文；截图细节仍需人工确认
- [pipeline3.0 - 运营平台使用](tools/pipeline3-ops-platform.md) — source-captured / confidence: high / 已采集 Confluence 正文；截图细节仍需人工确认
- [pipeline3.0 - 运营平台修改父子点数据具体字段](tools/pipeline3-ops-platformmodifyparent-child-poi-fields.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [pipeline3.0 - 运营平台支持批量更新数据](tools/pipeline3-ops-platform-batch-update.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [poi编辑平台](tools/poi-edit-platform.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认

### 国家专项流程
- [pipeline3.0 - BR std address 入库](countries/pipeline3-br-std-address-ingest.md) — source-captured / confidence: low / Confluence 正文很短，仅标题级说明
- [pipeline3.0 - BR 校验&修改&补充zipcode流程](countries/pipeline3-br-validate-modify-zipcode-flow.md) — source-captured / confidence: medium / 已采集 Confluence 正文
- [pipeline3.0 - VN 过滤PP（即pp黑名单）操作](countries/pipeline3-vn-filter-pp-pp-blacklist.md) — source-captured / confidence: high / 已采集 Confluence 正文
- [pipeline3.0 - 使用LLM进行SG数据生产](countries/pipeline3-sg-llm-production.md) — source-captured / confidence: medium / 已采集 Confluence 正文；内容较长需后续细化
- [pipeline 3.0 - BR zipcode 补充坐标](countries/pipeline3-br-zipcode-fill-coordinates.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [pipeline 3.0-ID-poi_name 隐私地址识别](countries/pipeline3-id-poi-name-privacy-address-detection.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [pipeline 3.0-VN内部源增量数据修改坐标](countries/pipeline3-vn-incremental-modify.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
- [pipeline-3.0 BR 补充坐标](countries/pipeline3-br-fill-coordinates.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认

### 故障排查
- [pipeline-3.0 脏数据处理文档](troubleshooting/pipeline3-dirty-data-handling.md) — source-captured / confidence: medium / 已采集 Confluence 正文；截图细节仍需人工确认
