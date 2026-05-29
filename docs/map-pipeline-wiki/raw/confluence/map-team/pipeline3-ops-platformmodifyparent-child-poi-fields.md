---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2998559918
title: pipeline3.0 - 运营平台修改父子点数据具体字段
captured: 2026-05-21T19:05:04+08:00
capture_method: Chrome authenticated direct-url copy-all
status: raw-capture
structured_page: tools/pipeline3-ops-platformmodifyparent-child-poi-fields.md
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
pipeline3.0 - 运营平台修改父子点数据具体字段
Skip to end of metadata
由 [REDACTED_EMAIL]创建, 最终由 Peng Li修改于 2025-12-02
Go to start of metadata


方案讨论
方案讨论


运营平台修改父子点 20251128



约定好的前提条件：

不允许重刷
如果父子点数据有问题，需要先下线
重入修改后的新的父子点数据


注意点

需改子点short_name时， 也需要修改父点extra_info里面的子点short_name信息


方案1

分两条线走：

针对父子点数据，依然保留父子点源， 修改pp，然后整个pp在标账化重新入hbase
针对非父子点数据，走正常的poi_platform源的修改数据路径，支持修改所有字段
这个方案要求的前提是：不允许重刷


方案2

新增一个比父子点、poi_platform更高级别的源



方案3

保证poi_platform的优先级最高

pipeline重改父子点的处理逻辑

pipeline 针对poi_platform 修改逻辑，重新升级，支持所有字段的修改





具体task

运营平台
查询index的api添加新的返回字段short_name， 允许非父子点时为空值
前端支持short_name输入框
编辑数据添加short_name字段，并将字段封装到msg下发给pipeline
access 
原始数据格式中添加short_name字段
 std
修改parentwithchild源pp （需要注意与原有相关逻辑的相关影响）
更新short_name
发送给control的消息类型为hot_fix_update
总控
hot_fix_update场景下，读取pp2index关系，获取pp对应的历史index
针对历史index与现有index对比，保证父子点聚合关系未发生变更；
针对聚合关系发生变更的父子点运营数据进行拦截。
融合 
查看融合关于父子点的处理逻辑
如若子点的short_name发生了修改
读取父点的index，对child_name等需要修改的字段进行修改
写入ES和Hbase




方案1 具体分工与排期

运营平台	jamestao	0.5	12.1
access & std

jamestao	1.5	12.3
control	lipeng	1	12.4
fusion	xipeng	1.5	
联调	all	1	




赞成为第一个赞同者
无标签编辑标签
评论
用户图标: [REDACTED_EMAIL]
Huajie Pan 发表：
建议走方案1。务必在12月份完成落地。

回复删除赞2025-11-28
用户图标: 添加头像
写评论...
基于 Atlassian Confluence 7.13.7 技术构建 报告缺陷 Atlassian 新闻
Atlassian

## 截图 / OCR notes

以下行说明 Confluence 页面可能包含截图、界面图、按钮位置、红框或展开源码；当前 raw 主要来自 Chrome copy-all，未对截图做完整 OCR。结构化页面只使用已复制到文本中的信息，截图中的精确字段/按钮/SQL 细节保留 TODO(人工确认)。

- 页面
- 页面树结构
- 页面… 工程操作手册
