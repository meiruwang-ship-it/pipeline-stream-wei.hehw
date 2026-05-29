---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2835243164
title: pipeline3.0 - 【工具】召回&判重&落盘&后处理
captured: 2026-05-21T18:44:38+08:00
capture_method: Chrome authenticated page-tree keyboard-open copy-all
status: raw-capture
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
pipeline3.0 - 【工具】召回&判重&落盘&后处理
Skip to end of metadata
由 [REDACTED_EMAIL]创建, 最后修改于2025-09-18
Go to start of metadata
1. ES特定版本数据
任务
任务参数
2. 发送数据到pipeline
任务
任务参数
修改数据源
提交任务
check任务执行情况
获取落盘结果
3. 解析召回数据并统计相关指标
任务
任务参数
修改数据源
提交任务
check任务执行情况
最终数据获取
1. ES特定版本数据
任务
针对不同region，分别选择对应后缀的任务即可







任务参数
--region PH   需要注入数据的region

--grass_date 2025-05-12   需要注入数据的日期版本

--es_index_prefix offline_index_ph 需要注入es的index 前缀，尽量不要改



注意，创建的es_index 为 es_index_prefix + "_“ + grass_date， 例如对于上面的示例参数，实际index为

offline_index_ph_2025-05-12 



注入数据后，可以在该链接查看注入的index的信息

http://kibana.elk.data-infra.live-test.shopee.io/map-poi-es-prod-k8s/app/management/data/index_management/indices









如果需要在kibana上面看数据，需要建立kibana pattern，操作步骤如下



2. 发送数据到pipeline
任务


任务参数
--region BR   发送数据的region

--grass_date ${GRASS_DATE}   日期，占位符，主要用来在完成数据落盘后，作为数据筛选的条件，基本采用平台默认值即可

--es_index offline_index_br_2025-03-17 ES 的index，决定了在哪个版本的es index中对数据进行召回

--es_recall_num  50  ES的召回数量，基本50就可以。注意，实际召回数量可能小于50，取决于ES对每个请求的的匹配结果



修改数据源
重要，修改修改任务代码，配置具体的数据源

需要修改的如下：

使用已经准备的数据源hive表
将hive表内部字段，转换为pipeline需要的标准字段，主要字段为：
source_id, 唯一id，需要用户自己确保hive表内具有非重复的唯一id映射到该字段
id， 同source_id 即可
raw_address， 需要处理的地址信息
admin_division_1, admin_division_2， admin_division_3， admin_division_4， 需要处理数据的admin信息， 一般情况下，需要至少提供前两级admin信息，后两级可以为空
zipcode， 邮政编码，如果有，可以提供
latitude， longitude， 坐标信息， 注意，如果不能提供admin信息，则需要提供坐标信息，pipeline内部会进行通过rgc来补充admin信息
region， 需要大写， 例如BR、ID。。。








提交任务
将任务提交到dev环境运行

check任务执行情况
检查任务本身的执行情况




注意，在执行日志页面，会有一个version 信息，是用来查询trace以及最终结果的关键信息
sending version: algo_input_BR_20250722_1710
检查pipeline处理过程
trace kibana url:  link

获取落盘结果
在执行日志最后，会有具体落盘数据的统计信息

里面会给出具体的sql，其查询条件就是最终结果的筛选条件



3. 解析召回数据并统计相关指标
任务


任务参数


--region 与步骤二”获取落盘结果“日志中落盘数据的region保持一致

--version 与步骤二”获取落盘结果“日志中落盘数据的version保持一致

--grass_date 与步骤二”获取落盘结果“日志中落盘数据的grass_date保持一致

修改数据源
更改代码逻辑中如下部分，将数据源替换为自己抽取的样本数据，其中order_info_table为spx order信息，zone_info_table为spx zone信息；





提交任务
待步骤二任务执行完成后，将本任务提交到dev环境运行

check任务执行情况
检查任务本身的执行情况



最终数据获取
宽表数据获取：grass_date、region、version与任务输入参数保持一致；
select *
from dev_map_poi.dwd_aggregate_spx_recall_record_daily
where grass_date = '{grass_date}'
and region = '{region}'
and version = '{version}'
统计数据获取：
select *
from dev_map_poi.app_aggregate_spx_statics_record_daily
where grass_date = '{grass_date}'
and region = '{region}'
and version = '{version}'

赞成为第一个赞同者
无标签编辑标签
用户图标: 添加头像
写评论...
基于 Atlassian Confluence 7.13.7 技术构建 报告缺陷 Atlassian 新闻
Atlassian

## 截图 / OCR notes

以下行说明 Confluence 页面包含截图、界面图或展开源码区域；当前 raw 主要来自 Chrome copy-all，未对截图做完整 OCR。结构化页面只使用已复制到文本中的信息，截图中的精确字段/按钮/SQL 细节保留 TODO(人工确认)。

- 页面
- 页面树结构
- 页面… 工程操作手册
- 注意，在执行日志页面，会有一个version 信息，是用来查询trace以及最终结果的关键信息
