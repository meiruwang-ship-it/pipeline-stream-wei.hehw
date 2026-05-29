---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2530428158
title: poi编辑平台
captured: 2026-05-21T19:05:11+08:00
capture_method: Chrome authenticated direct-url copy-all
status: raw-capture
structured_page: tools/poi-edit-platform.md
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
编辑平台-POI数据分析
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
poi编辑平台
Skip to end of metadata
由 [REDACTED_EMAIL]创建于2024-11-12
Go to start of metadata
背景
地址库建设
业务流程
基本思路
主要功能
系统架构
系统模块与功能
系统入口
使用说明
进展与规划
背景
行业lbs数据主要靠挖掘和运营，目前我们有挖掘能力，但运营能力是欠缺的。

主流大厂有庞大的运营团队和完善的运营平台，且运营数据能够实时生效。

对于shopee lbs数据，主要用户为内部线上业务，也需要具备这种端到端快速修复数据、减少异常数据的能力。

可以预见，业务方面会有快速运营数据的需求，所以需要我们展开运营平台的建设

地址库建设
完整组成







业务流程




基本思路
编辑平台作为独立数据源存在
编辑平台数据源具有最高优先级
一个成品数据，只准有一个编辑平台PP（预处理数据）数据

主要功能
对poi或者门址数据快速修正，例如修改数据地址、坐标
快速添加数据
下线数据，实现数据软删，使软删后的数据，能够持续吸附后续的增量零件数据
恢复数据，恢复通过编辑平台软删的数据


系统架构
系统框图



系统模块与功能
前台操作台
数据操作
查询数据
模糊搜索：能够根据用户输入地址文本，在选择的admin范围内搜索相似数据
精准搜索：能够根据用户输入的数据 id，返回对应数据
修改数据
修改文本：用户可以直接修改目标数据的地址文本，后台会自动对修改后的地址文本进行标准化，然后更新数据
修改坐标 ：用户可以直接修改坐标数据，也可以通过在地图挪动坐标方式进行更新。
任务管理
分region管理任务
自动更新状态
数据对比：能够给出数据更改前后的内容，便于验证本次数据更新是否符合预期
后台管理模块
API接口
任务相关api，包括查询、分页等功能
数据管理api：包括新增、更新、删除、恢复数据
与pipeline双向通信
下发任务给pipeline：将平台任务进行转换、封装，按照pipeline的消息格式发送给pipeline，pipeline接收消息后进行处理
从pipeline获取处理进度：实时接收pipeline发送到消息通道的处理进度信息，并更新任务状态
数据查询
模糊查询：根据用户输入，从ES中查询相似数据，返回最相似的Top 10数据
精确查询：根据用户输入的place id，在hbase中查询对应的数据
任务存储
存储任务基本信息
存储操作前后的数据信息
pipeline
数据标准化：对用户输入的文本信息进行标准化，使之符合数据规格
软删除：新增数据软删功能，形成数据黑洞，在下线数据同时，支持后续持续吸附异常数据
恢复数据：恢复数据
同步模块
实现实时同步数据到服务端
支持数据过滤，例如目前支持编辑平台数据实时同步到服务端
系统入口
test： https://portal.tool.qa.map.test.shopee.io/#/MapQAToolPlatform/POIData/list
使用说明
任务列表页面， 可以按照不同region展示任务详情信息

任务数据详情
可以点击任务的”数据详情“按钮，展示任务对应的数据，在操作前后的基本信息，例如：
修改数据，会展示poi数据在修改前后的对比，并给出用户的输入文本。例如下面的实例中，用户给poi数据添加了酒店名称，处理之后，这条数据文本中就出现了酒店名称

删除数据， 删除后，数据的状态发生了改变

数据管理页面

搜索数据
模糊搜索：选定region后，从下拉菜单中选择admin 1-3， 然后在文本框中输入关键字，即可进行模糊搜索，录入如下示例中，选择admin后，搜索hotel

精确搜索：选择region后，填写数据的id，即可进行精确搜索

修改数据
搜索到目标数据后，即可点击”编辑“按钮对数据进行修改

新增数据
如果没有搜索到相似数据，可以点击‘新增数据’按钮（只有先进行搜索后，才能看到‘新增数据’按钮，鼓励用户优先查询一下数据，看是否已有感兴趣的数据）

删除数据
搜索到数据后，点击对应数据的"删除"按钮，即可删除数据（注意数据的is_deleted字段，如果为false，才可以执行删除操作，否则会报错）

恢复数据
搜索到数据后，点击对应数据的”恢复“按钮，即可恢复数据（注意数据的is_deleted字段，如果为true，才可以执行删除操作，否则会报错）

进展与规划
日期	10.8-10.30	11.1 - 11.10	11.11 - 11.20	11.20 - 11.30	12.1 - 12.10	12.11 - 12.31
前端控制台	任务与数据操作页面	


审核功能页面	
编辑后台	基本功能 & API	对接pipeline & 联调	部署上线live环境	
后台逻辑支持审核功能	pipeline支持审核功能
pipeline	
流程开发：增/删/改/恢复	



分发模块	

数据发布（开发中）	


对外服务	


联调 & 数据对外生效	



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
- 任务列表页面， 可以按照不同region展示任务详情信息
- 可以点击任务的”数据详情“按钮，展示任务对应的数据，在操作前后的基本信息，例如：
- 数据管理页面
- 搜索到目标数据后，即可点击”编辑“按钮对数据进行修改
- 如果没有搜索到相似数据，可以点击‘新增数据’按钮（只有先进行搜索后，才能看到‘新增数据’按钮，鼓励用户优先查询一下数据，看是否已有感兴趣的数据）
- 搜索到数据后，点击对应数据的"删除"按钮，即可删除数据（注意数据的is_deleted字段，如果为false，才可以执行删除操作，否则会报错）
- 搜索到数据后，点击对应数据的”恢复“按钮，即可恢复数据（注意数据的is_deleted字段，如果为true，才可以执行删除操作，否则会报错）
- 前端控制台	任务与数据操作页面
- 审核功能页面
