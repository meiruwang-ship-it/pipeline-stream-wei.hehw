---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2307861644
title: Pipeline3.0 - 分拆/合并/下线/打标
captured: 2026-05-21T19:04:12+08:00
capture_method: Chrome authenticated direct-url copy-all
status: raw-capture
structured_page: operations/pipeline3-split-merge-offline-tagging.md
---

转至内容
转至导航栏
转至主菜单
转至动作菜单
转至快速搜索
已链接应用程序
Shopee Confluence
空间
人员
课程
日程表
创建
创建
搜索
帮助
0
[REDACTED_EMAIL] 的个人资料头像

Map Team
Map Team

页面
博文
课程
日程表
空间快捷链接
Platform Team
文件列表
页面树结构
新人指北
管理规范
经验沉淀
团队空间
4.1 Map PM
4.2 Map Tech
4.2.1 Place Service
4.2.2 Place Data
DB发布&项目管理
算法相关
POI工程相关
POI工程周报
POI工程项目管理
【POI工程】产品需求池
历史文件备份
各国数据质量优化记录
工程操作手册
pipeline3.0 - BR std address 入库
pipeline3.0 - BR 校验&修改&补充zipcode流程
pipeline3.0 - spx 坐标准确率统计
pipeline3.0 - T+1 入库数据
pipeline3.0 - VN 过滤PP（即pp黑名单）操作
pipeline3.0 - 【工具】召回&判重&落盘&后处理
pipeline3.0 - 使用LLM进行SG数据生产
pipeline3.0 - 各国家全量分发处理策略记录
pipeline3.0 - 指标监控告警平台
pipeline3.0 - 运营平台使用
pipeline3.0 - 运营平台修改父子点数据具体字段
pipeline3.0 - 运营平台支持批量更新数据
Pipeline3.0 - address_std数据入库（ad3修改）
Pipeline3.0 - ES 数据查询
Pipeline3.0 - Hbase/Hive数据同步
Pipeline3.0-POI与门址数据查询分析（es+kibana 使用手册）
Pipeline3.0-TopN query ac中间结果获取操作
Pipeline3.0 - vip数据入库
Pipeline3.0-不入库数据进行标准化操作
Pipeline3.0 - 分拆/合并/下线/打标
Pipeline3.0 - 增量入库
Pipeline3.0 - 挖掘数据入库操作手册
Pipeline3.0 - 数据发布记录
Pipeline3.0 - 数据重刷
Pipeline3.0-热度对外输出
Pipeline3.0-父子点数据操作规范
Pipeline3.0 白名单任务
pipeline 3.0 - BR zipcode 补充坐标
pipeline 3.0 - ES 注入
pipeline 3.0-ID-poi_name 隐私地址识别
pipeline 3.0-VN内部源增量数据修改坐标
pipeline 3.0 - 只聚不融使用说明
Pipeline 3.0-全量表合并操作手册
Pipeline 3.0 - 注入向量数据
pipeline-3.0 BR 补充坐标
pipeline-3.0 脏数据处理文档
Pipeline-各国家数据入库截止时间
poi编辑平台
VN admin 批量更新202507
历史文档
常规数据抓取使用文档
接收服务侧admin发布信息
数据爬取相关问题处理
数据表分发记录
葛俊旗交接
技术调研
服务bug修复&问题跟进
杂项
平台/工具使用
数据变更操作规范
数据治理
POI招聘JD
公共信息
POI数据-PM
早期文档
4.2.3 AOI
4.2.4 Meeting Minutes
4.3 Map QA
4.4Map&OPA&Games联合分享
休假值班
MAP业务知识库
Map API
Previous & Disposal
设置空间管理
 E编辑 F收藏 观看 S分享
页面… 工程操作手册
Skip to end of banner
Go to start of banner
Pipeline3.0 - 分拆/合并/下线/打标
Skip to end of metadata
由 Peng Li创建, 最后修改于2025-04-16
Go to start of metadata
分拆
pipeline支持将特定零件从特定成品上拆离，期间伴随着关系、母库的变更，按照业务场景诉求，目前支持四种场景下分拆：

零件解绑 > 重新自然流+反关系：拆离的零件与当前成品记录反关系，强制不与当前成品聚合在一起；
零件解绑 > 重新自然流（不写反关系）：拆离的零件与当前成品不记录反关系，有一定概率与当前成品聚合在一起；
零件解绑 > 流入指定簇：拆离的零件与当前成品不记录反关系，且当前零件强制绑定到特定成品
零件解绑 > 新增簇：拆离的零件与当前成品不记录反关系，且当前零件强制独立成簇
算法侧提供数据规格
Field

Type

Remark

备注
pp_id

string

零件id	
index_id

string

成品id	
fix_type

int

1, 零件解绑，重新自然流+反关系

2, 零件解绑，流入指定簇

3, 零件解绑，新增簇

4, 零件解绑，重新自然流（没有反关系）

1-4（分拆场景）：当一个簇下仅有一个pp，当前pp不能从从前簇下拆离；

split_info

object

若 fix_type 为 1, 则该字段不为空,

其为需要拆分的母库数据 index 和 ppid

Field

Type

Remark

index

string

被拆分的 index

ppid

string

被拆分的 ppid


split_specified_cluster_info

object

若 fix_type 为 2, 则该字段不为空

其为需要拆分的ppid、index，以及待绑定的other_index

Field

Type

Remark

index

string

被拆分的 index

ppid

string

被拆分的 ppid

other_index

string

强绑定的index


split_independent_cluster_info

object

若 fix_type 为 3, 则该字段不为空

其为需要拆分的ppid、index

Field

Type

Remark

index

string

被拆分的 index

ppid

string

被拆分的 ppid


split_no_reverse_info

object

若 fix_type 为 4, 则该字段不为空

其为需要拆分的ppid、index

Field

Type

Remark

index

string

被拆分的 index

ppid

string

被拆分的 ppid


详情可见场景说明&提供数据格式

数据推送前置条件
开启Access、Standard、Control(Fusion)、Aggregate Flink运行任务；

发数任务（模板）
触发发数任务前需保证接入、标准化、总控(融合)、聚合flink任务均已开启。





合并(目前已支持多成品merge，推荐使用此接口)
pipeline支持特定两个成品间的合并，比如index1合并到index2，index1会删除，其下的所有零件会重新挂接到index2下，并触发index2的重新融合，期间伴随着关系、母库的变更。

算法侧提供数据规格
Field

Type

Remark

备注
pp_id

string

零件id	
为空即可

index_id

string

成品id	与merge_info中的main_index保持一致
fix_type

int

0, 合并

0(合并场景)：不能出现自己和自己merge的数据；不能出现一个index_id既是main_index，又是other_index的场景，比如a合并到b，b合并到c
merge_info

object

若 fix_type 为 0, 则该字段不为空, 

其为需要合并在一块的母库数据的 index

Field

Type

Remark

main_index

string

被合并的母库数据

合并的目标

other_index

string 

需要合并进去的其他 index


详情可见场景说明&提供数据格式

数据推送前置条件
开启Access、Standard、Control(Fusion)、Aggregate Flink运行任务；

发数任务（模板）
触发发数任务前需保证接入、标准化、总控(融合)、聚合flink任务均已开启。



下线
pipeline支持将特定无效零件从成品中下线，并触发成品的重新融合，期间伴随着关系、母库的变更。

下线与回滚是两个操作，回归相关操作可见：data_mining 数据回滚操作

算法侧提供数据规格
Field

Type

Remark

pp_id

string

零件id
index_id

string

成品id
source	string	零件源名称
region	string	国家
数据推送前置条件
开启Access、Standard、Control(Fusion)、Aggregate Flink运行任务；

发数任务（模板）
触发发数任务前需保证总控(融合)flink任务已开启。





打标
Pipeline3.0 - 打标













赞成为第一个赞同者
无标签编辑标签
用户图标: 添加头像
写评论...
基于 Atlassian Confluence 7.13.7 技术构建 报告缺陷 Atlassian 新闻
Atlassian

## 截图 / OCR notes

以下行说明 Confluence 页面可能包含截图、界面图、按钮位置、红框或展开源码；当前 raw 主要来自 Chrome copy-all，未对截图做完整 OCR。结构化页面只使用已复制到文本中的信息，截图中的精确字段/按钮/SQL 细节保留 TODO(人工确认)。

- 页面
- 页面树结构
- 页面… 工程操作手册
