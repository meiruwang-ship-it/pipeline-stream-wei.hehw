---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2532668721
title: pipeline3.0 - VN 过滤PP（即pp黑名单）操作
captured: 2026-05-21T18:44:32+08:00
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
pipeline3.0 - VN 过滤PP（即pp黑名单）操作
Skip to end of metadata
由 [REDACTED_EMAIL]创建, 最后修改于2024-11-14
Go to start of metadata
需求
实现方法
hbase 表
操作
操作历史
需求
原始需求文档：

VN-AD1数据过滤

主要目的：过滤掉一部分挖掘出来的pp，将至拦截掉。

要求提供的数据包含2个字段：

pp_id： 需要过滤的pp id
reason： 为什么要过滤掉该pp


实现方法
pipeline 流程

在std模块查询hbase 黑名单，如果在黑名单中，则直接拦截
操作

将pp id与过滤原因注入hbase 黑名单
将pp id对应的ods重新入库


hbase 表
MAP:map_poi__vn_pp_to_filter

操作
前提：

线上数据都是正常、未被污染的有效数据（如果不能保证，需要重新注入最新版本数据）
各模块flink任务都已更新至最新
操作：

更新hbase 黑名单
清空hbase
重新注入hbase，（数据源从需求文档中获取，并与数据提供方完成确认）
发送数据


操作历史
 2024.10.28 完成第一次数据过滤
提供待过滤pp数量为49w， /projects/regdev_geo/poi/vincent/vn/fix_error_ad1_bert_push_online
实际处理数据43W（parentchild, vip_mining, data_mining未处理）
2024.11.14 第二次
待过滤pp为48w， /projects/regdev_geo/poi/vincent/vn/fix_error_ad1_bert_push_online_v2
需要发送的数据为 8335：/projects/regdev_geo/poi/vincent/vn/fix_error_ad1_bert_push_online_v2_recall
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
