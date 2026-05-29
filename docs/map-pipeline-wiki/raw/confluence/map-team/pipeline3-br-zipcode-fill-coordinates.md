---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2535435967
title: pipeline 3.0 - BR zipcode 补充坐标
captured: 2026-05-21T19:05:15+08:00
capture_method: Chrome authenticated direct-url copy-all
status: raw-capture
structured_page: countries/pipeline3-br-zipcode-fill-coordinates.md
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
pipeline 3.0 - BR zipcode 补充坐标
Skip to end of metadata
由 [REDACTED_EMAIL]创建, 最后修改于2024-11-27
Go to start of metadata
背景
实现方法
开发排期
任务位置
操作
操作历史
背景
BR 很多原始数据没有坐标，这些数据会被拦截
算法侧能够根据zipcode周期性挖掘坐标，给数据补充坐标，从而使这些补充了坐标的数据不被拦截
需要能够在刷br数据的时候，将这些挖掘数据生效，从而使一部分新添加坐标的数据生效

需求文档：BR 无坐标原始地址增加street匹配需求



实现方法
pipeline [REDACTED_EMAIL] 
支持按照ad1-3 + street 1 查找坐标
支持按照zipcode查找坐标
优先按照admin1-3 + street 1查找坐标，如果找不到，再按照zipcode查找坐标
使用找到的坐标作为pp的坐标，并调整置信度
任务1 [REDACTED_EMAIL] ，注入hbase， 目标是将挖掘出的zipcode→ 坐标 的全量映射数据注入到hbase，需要封装为一个DI任务，要支持如下功能
在任务中实现清空hbase操作
 需要调用大数据平台的api
需要能够保证在异步操作的情况下，hbase真正被清空
识别出算法侧zipcode数据的最新分区
将最新分区数据注入hbase
需要支持限速
需要支持hash，免得出现数据不均衡
将street→坐标数据 注入hbase 
说明：这是和zipcode不同的数据，也是由算法侧提供，目标也是相同的，但该数据不会周期性生产，之所以在这里做，是为了防止重复创建功能相似的hbase表 
任务2 Junqi Ge ， 筛选并发送数据，目标是计算zipcode→坐标数据  不同版本的diff，筛选出需要重新处理的ods数据
记录上一次数据生产时使用的 zipcode→ 坐标数据 的分区，能够识别当前最新分区
计算出2个分区的 diff 数据（diif数据为变更的zipcode分为三种情况 1.old表 new表都存在 存在更新 且更新坐标距离大于500m  2. old表不存在，new表存在 属于新增   3.old表存在 new表不存在 属于删除，需要将之前映射的坐标归零）
根据zipcode数据，筛出 zipcode有更新的pp，再查pp对应的ods数据 需要找出无坐标的ods数据
发送ods数据
任务关系
注入hbase 任务短期内手动触发，长期应对接到生产zipcode→坐标数据的任务
筛选并发送数据的任务 依赖注入hbase的任务触发
任务位置
完成开发部署后，在这里给出任务位置信息，并给大家配置权限，保证都能操作


开发排期
pipeline [REDACTED_EMAIL]  11.30

支持按照ad1-3 + street1 查找hbase
调整与zipcode补充坐标的顺序
注意两种情况下重置不同的置信度
任务1 [REDACTED_EMAIL]  11.30

任务2 Junqi Ge  11.30

任务位置


操作
每次跑br数据时，需要手动触发一下注入hbase的任务
执行完任务后，任务2 需要更新配置，记录本次对应的zipcode→ 坐标数据的最新分区
pipeline这边大家在跑br数据时，都需要关注这个事情 [REDACTED_EMAIL] Junqi Ge Peng Li 
操作历史
每次操作后，大家在这里记录一下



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
