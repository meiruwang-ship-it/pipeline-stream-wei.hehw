---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=3103500408
title: pipeline3.0 - BR 校验&修改&补充zipcode流程
captured: 2026-05-21T18:42:44+08:00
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
pipeline3.0 - BR 校验&修改&补充zipcode流程
Skip to end of metadata
由 [REDACTED_EMAIL]创建, 最后修改于2026-02-27
Go to start of metadata
背景 & 处理流程
主要任务
1. 冷启动的一次性工作
2. BR zipcode更新 触发的工作
背景 & 处理流程
链接： 背景文档

主要任务


1. 冷启动的一次性工作
离线

生产离线使用的BR 官方zipcode列表
从服务侧官方抽取数据并转换，落盘hive
生产（ad1 ad2 + 坐标） --》 zipcode的映射数据，并注入hbase
需要注意，映射出的zipcode，必须在官方zipcode列表中
筛选需要调整的pp，找到其原始数据，重刷数据
无zipcode的pp
有zpcode， 但不在ad1 ad2 的官方zipcode列表中
pipeline

对于空zipcode， 使用ad1 ad2 + 坐标 获取zipcode
如果未找到zipcode， 退出
如果找到zipcode， 赋值zipcode， 更新pfmt 与fmt， 退出
对于有zipcode，检查zipcode 是否在ad1 ad2 对应的官方zipcode列表中
如果zipcode在官方列表中，推迟
如果zipcode不在官方列表中，即非官方zipcode
将zipcode置空
使用ad1 ad2 + 坐标 获取zipcode
如果未找到zipcode， 退出
如果找到zipcode， 赋值zipcode， 更新pfmt 与fmt， 退出
2. BR zipcode更新 触发的工作
服务

提供api，接收admin 服务那边传递的Br zipcode更新通知
触发离线任务，执行数据处理过程
传递给任务的参数包括
数据release 版本
region
执行环境
离线

 重新生产BR 官方zipcode列表
重新生产ad1 ad2  + 坐标 -》 zipcode 映射表，并注入hbase
重新筛选pp 并重刷数据
赞成为第一个赞同者
无标签编辑标签
评论
用户图标: [REDACTED_EMAIL]
[REDACTED_EMAIL] 发表：


回复删除赞2026-02-26
用户图标: 添加头像
写评论...
基于 Atlassian Confluence 7.13.7 技术构建 报告缺陷 Atlassian 新闻
Atlassian

## 截图 / OCR notes

以下行说明 Confluence 页面包含截图、界面图或展开源码区域；当前 raw 主要来自 Chrome copy-all，未对截图做完整 OCR。结构化页面只使用已复制到文本中的信息，截图中的精确字段/按钮/SQL 细节保留 TODO(人工确认)。

- 页面
- 页面树结构
- 页面… 工程操作手册
