---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=3157335343
title: pipeline3.0 - 使用LLM进行SG数据生产
captured: 2026-05-21T18:44:45+08:00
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
pipeline3.0 - 使用LLM进行SG数据生产
Skip to end of metadata
由 [REDACTED_EMAIL]创建, 最后修改于2026-04-13
Go to start of metadata


目标
基本思路
SG llm 数据成分分析
SG 当前状况
数据源 & 数据量
字段分布
基本流程
标准化
聚合
需要解决主要问题
本地运行
存在的问题
解决思路
代码质量验证
任务划分
资源准备 Yang Jamestao
数据发送到access Wei He
全流程新字段 Yang Jamestao
准入 
标准化 Xinpeng Zhang
总控
聚合 Yang Jamestao
融合 Xinpeng Zhang
后台API Wei He Yang Jamestao Xinpeng Zhang
数据落盘 Peng Li
目标
针对SG数据生产，使用LLM对数据进行标准化与相似度分析，实现新的数据生产流程



基本思路
针对输入的原始地址信息，使用LLM对地址进行标准化
对于标准化后的数据，使用规则对数据进行基本过滤
对于过滤后的数据，使用LLM进行相似度分析
对标准数据进行zipcode等进行验证、补充等


SG llm 数据成分分析
一个完整的新加坡地址通常包含以下几个部分（由下至上）：

门牌号（Block / House Number）
住宅楼或建筑物编号。
例如：Blk 123（公共住宅区 HDB 常用 “Blk”；私宅/办公楼则直接写号如 10）。
街道名（Street Name）
包括道路、街道、大道等信息。
例如：Ang Mo Kio Avenue 3、Orchard Road。
街道名首字母大写，带有大道（Avenue)、街（Street)、路（Road)、通道（Drive）等词。
楼层与单位号（Unit Number）
格式为 #XX-YY，前两位代表楼层，后两位代表单位。
例如：#12-05 表示 12层的第5个单位。
一般放在街道名后面。
建筑名称（Building / Condominium Name, 可选）
若为商业楼、商场、公寓等，需写上建筑名称。
例如：ION Orchard、The Cathay。
邮政编码（Singapore Postal Code）
新加坡的邮政编码为 6 位数字，是地址中非常重要的一部分。
例如：Singapore 238801。
国家（Country）
若是国际地址需写 Singapore。在本地使用时可省略。



SG 当前状况
数据源 & 数据量


count

source_name





9843652

user


2925815

google


1896778

google_crawler


370179

grab_crawler


124182

sg_official_zipcode


2

poi_platform




Pp 总量：15160608

Index 总量： 4764643



字段分布


grass_date

2026-02-10

占比-10

total_count

4,725,979

100

poi

1,042,601

22.06

house_number

0

0

room_number

3,906,064

82.65

floor_number

3,969,281

83.99

building_number

4,573,678

96.78

street1

4,667,365

98.76

street2

0

0

street3

0

0

street4

0

0

area_1

0

0

area_2

0

0

area_3

0

0

area_4

0

0

ad1

0

0

ad2

0

0

ad3

0

0

ad4

0

0

ad5

0

0

zipcode

4,436,200

93.87

formatted_address

4,725,979

100

partial_formatted_address

4,725,979

100

raw_address

4,725,979

100

lat_lng

4,725,979

100




基本流程
标准化
使用一批地址，提供给llm进行分析，列出llm能够找出的所有地址成分名称与说明
将这些成分名称、具体说明固化，作为固定的一个规则
使用llm对地址成分进行分析时，把得到规则作为prompt提供给llm
处理单条数据

预处理（去除两端空格等）
调用rgc等，获取官方admin，丰富输入
将上述结果进行组装，生成llm输入
使用组装后的llm输入作为key（key的策略可能有变化），查询Llm cache，如果命中缓存，则直接使用cache中的标准化结果。如果没有命中缓存，执行下一步
*RAG*
llm按照json格式给出地址成分分析结果
输入（具体规则待进一步确定，此处进作为一个示例）
一个完整的新加坡地址通常包含以下几个部分（由下至上）：

门牌号（Block / House Number）

住宅楼或建筑物编号。

例如：Blk 123（公共住宅区 HDB 常用 “Blk”；私宅/办公楼则直接写号如 10）。

街道名（Street Name）

包括道路、街道、大道等信息。

例如：Ang Mo Kio Avenue 3、Orchard Road。

街道名首字母大写，带有大道（Avenue)、街（Street)、路（Road)、通道（Drive）等词。

楼层与单位号（Unit Number）

格式为 #XX-YY，前两位代表楼层，后两位代表单位。

例如：#12-05 表示 12层的第5个单位。

一般放在街道名后面。

建筑名称（Building / Condominium Name, 可选）

若为商业楼、商场、公寓等，需写上建筑名称。

例如：ION Orchard、The Cathay。

邮政编码（Singapore Postal Code）

新加坡的邮政编码为 6 位数字，是地址中非常重要的一部分。

例如：Singapore 238801。

国家（Country）

若是国际地址需写 Singapore。在本地使用时可省略。

按照上面给出的说明，分析一下下面这个地址的成分

Highway International Private Limite, 13 Sungei Kadut Street 4, Singapore 729043

结果json
{

  "addressee": "Highway International Private Limited",

  "block_or_house_number": "13",

  "street_name": "Sungei Kadut Street 4",

  "unit_number": null,

  "building_name": null,

  "postal_code": "729043",

  "country": "Singapore",

  "area": "Sungei Kadut (Industrial Area)",

  "full_address": "Highway International Private Limited, 13 Sungei Kadut Street 4, Singapore 729043"

}

超时检查、检查输出字段合理性等，如果输出明显/较为明显的错误，需有重试/兜底策略（比如重试调用/手动标准化等），此处为重点
*如若使用RAG，需在此处更新向量库*
将llm给出的地址成分，按照映射规则，填充到原有schema的对应字段
HealthCheck、Zipcode检查/补充、Admin补充等逻辑实现
将处理后的数据持久化存储


聚合
前置工作：【融合】【DI es 注入任务】写入es的时候，要把llm返回的地址成分写入extra_info（llm_address_components， json）
使用pp的fmt address作为输入，从ES进行模糊召回。召回该index数据的extra_info中的llm_address_components
将召回的N条数据，使用过滤模块（http模块，api方式调用）
过滤模块返回可能相似的index列表（只剔除不相关，保留相关/无法确定）
相似度分析（http模块， api方式调用），获取llm的相似度分析结果
处理分析结果，如果能够得到相似index，则将pp绑定到该index。如果没有得到相似index，则将pp独立新增为一个index
将最终结果发生给总控


需要解决主要问题


本地运行
存在的问题
目前pipeline主要通过4个模块实现整体流程，模块之间通过kafka进行上下游交互，数据通过hbase进行存储

DI 平台对kafka和hbase做了网络隔离，即使test环境，local mac也无法通过办公网进行网络连接
rgc 目前对服务进行了升级，local 不能连接live环境。
每个模块都需要对数据做处理，数据本身不通过kafka交互，每个模块通过kafka的必要信息，从hbase中读写数据
解决思路
实现对关键组件的local mock功能，主要是
kafka
hbase
rgc
创建local mock运行框架，支持按照模块的处理顺序，实现数据的本地处理
代码质量验证
针对SG原有流程，准备多个数据源的原始数据与成品数据
针对这些元素数据，通过local mock框架，对数据做处理
将处理后得到的结果，与已有的成品数据进行比较，实现对生成代码、框架功能的验证
任务划分
资源准备 Yang Jamestao
Hbase： 复用已有的schema， 使用不带后缀的那一套hbase

ES： 准备独立的index 

Hive： 需要准备新的pp、index 表，以便于对新流程数据进行分析、统计等工作

数据发送到access Wei He
创建一套新的发数任务
在发送消息中添加新的字段，pipeline识别新字段后走新的流程
新字段名称与设定值（暂定）：pipeline_name：“llm_pipeline”
Region： SG_LLM
之所以使用这个新的region，是为了与SG的当前hbase进行隔离，使用SG_LLM会导致pipeline使用无region后缀的一套hbase表
全流程新字段 Yang Jamestao
所有模块都支持新的流程
pipeline_name：“llm_pipeline”
准入 
支持新字段 pipeline_name
下发消息增加：pipeline_name
标准化 Xinpeng Zhang
支持新字段 pipeline_name
新增算子：对原始数据进行检查
新增算子：调用api，对zipcode进行检查
新增算子：调用LLM， 对数据进行标准化
新增算子：调用api，对llm标准化后的数据进行检查
下发消息增加：pipeline_name
总控
支持新字段 pipeline_name
下发消息增加：pipeline_name
聚合 Yang Jamestao
支持新字段 pipeline_name
下发消息增加：pipeline_name
新增算子，调用es，召回数据
新增算子，调用api，对数据相似性进行初步打分过滤
新增算子，调用api，对数据相似性进行判别
新增算子，发送消息给总控
融合 Xinpeng Zhang
支持新字段 pipeline_name
下发消息增加：pipeline_name
新增算子，对数据进行融合，要保留llm_address_components
新增算子，对index数据按照新的字段写入es， 新的es
后台API Wei He Yang Jamestao Xinpeng Zhang
New api， 对原始数据进行检查
New api， 对zipcode进行检查
New api， 支持对index 数据进行过滤，减少让llm进行相似度分析的数据数量
New api， 对llm 标准化数据进行检查
数据落盘 Peng Li
无region后缀的一套prod hbase落盘数据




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
