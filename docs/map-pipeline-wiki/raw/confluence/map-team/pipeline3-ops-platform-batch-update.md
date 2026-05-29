---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=3010082068
title: pipeline3.0 - 运营平台支持批量更新数据
captured: 2026-05-21T19:05:07+08:00
capture_method: Chrome authenticated direct-url copy-all
status: raw-capture
structured_page: tools/pipeline3-ops-platform-batch-update.md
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
pipeline3.0 - 运营平台支持批量更新数据
Skip to end of metadata
由 [REDACTED_EMAIL]创建, 最后修改于2026-01-14
Go to start of metadata
主要目标
处理流程
支持的修改内容
数据格式
数据表字段
数据管理
处理流程


主要目标
按照运营平台的数据更新流程，支持算法批量修正数据

处理流程
获取批量待修改数据
按照运营平台的处理流程处理数据
注意：这个功能会自动跳过人工审核不收
支持的修改内容
admin
pfmt与fmt （ner 切词，然后拼接）
直接覆盖fmt （直接使用提交的adress覆盖fmt）
short_name（如果是子点）
坐标
polygon




数据格式
{
  "index_id": "2dBRxd191duYKxLLKL",
  "region": "BR",
  "admin_division_1": "Bahia",
  "admin_division_2": "Mascote",
  "admin_division_3": "Pimenta",
  "admin_division_4": "",
  "address": "Juviniano De Moura, 35, Pimenta, Mascote-Bahia, 45870-000, Brasil",
  "use_addresss_as_fmt": "no",
  "short_name": "short name one",
  "latitude": -15.48482,
  "longitude": -39.40759,
  "polygon": ""
}


注意：提供数据时，除了要修改的字段，其他字段必须是从原有index上面继承原始值

polygon， short_name 在extra_info里面，如果extra_info里面不包括这个key，直接在对应的字段填写空字符串即可

数据表字段
data： json， 即上面数据格式的数据
region： ID/MY/TH.....
data_version:  日期，主要为了筛选、记录数据集合， %Y%m%d_%H%M%S （主要为了固定hive表，每次只需要按照此字段筛选数据即可）
数据管理
原始数据写入hive表
hive 表： map_poi.poi_platform_batch_update_raw_data
处理流程
读取外部提供的原始数据，符合约定数据格式的json数据
存储读取的json数据到map_poi.poi_platform_batch_update_raw_data
封装下发给access的json数据，并下发给access模块
注意，数据格式与运营平台要保持一致，并设置为可以跳过人工approve环境
标准化处理数据
运营平台接收标准化发送的需要转发的消息，下发给control
control & fusiong & distribute 模块处理数据
主要工作

开发读取原始数据并保存到hive表的逻辑，封装下发给pipeline的消息并发送给access。部署DI平台
标准化改造，支持跳过approve
运营平台改造，支持跳过approve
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
