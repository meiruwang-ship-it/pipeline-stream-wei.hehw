---
source: https://confluence.shopee.io/display/MAP/Pipeline3.0-%E7%88%B6%E5%AD%90%E7%82%B9%E6%95%B0%E6%8D%AE%E6%93%8D%E4%BD%9C%E8%A7%84%E8%8C%83
title: Pipeline3.0-父子点数据操作规范
captured: 2026-05-21T19:04:34+08:00
capture_method: Chrome authenticated direct-url copy-all
status: raw-capture
structured_page: operations/pipeline3-parent-child-poi.md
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
Pipeline3.0-父子点数据操作规范
Skip to end of metadata
由 Peng Li创建, 最后修改于2025-11-05
Go to start of metadata
父子点入库架构设计
设计文档

操作规范
入库
提供数据规格





latitude

double

维度（因父子点数据需要使用经纬度反填admin信息，所以数据提供方需保证经纬度信息可正确调用rgc服务并输出admin信息）

是

cls_id

string

聚簇id

是

node_tp

string（枚举值）

parent/child（同一簇内只可以有一个parent）

是

data_tp

string

数据标签，没有可忽略

否

index_id

string

暂为配置平台保留，没有可忽略

否

发数逻辑（模板）：https://datasuite.shopee.io/studio?project_code=map_poi&asset_id=6420000


离线关系数据生成并写入hdfs逻辑（模板）：https://datasuite.shopee.io/studio?project_code=map_poi&asset_id=8649222


多批次父子点数据入库注意事项：多批次父子点入库数据需保证父子簇完全隔离，如果父子簇存在重合，需将对应簇已入库的数据完全下线后重新入库；


下线
父子点下线遵从零件下线的原则，由零件下线触发成品重融，进而修改成品，而非直接修改成品；
提供数据规格
字段	类型	含义	生成模板（仅供参考）
pp_id	string	零件id	select t1.pp_id,index_id,cls_id,node_tp,source,region
from
(select ods_id,split(ods_id,'_')[1] as poiid,pp_id,index_id,source,region
from map_poi.dwd_pipeline_id_mapping_daily
where grass_date = '2025-04-10'
and region = 'ID'
and source = 'parentwithchild') t1
inner join
(select pp_id,extra_info['cls_id'] as cls_id,extra_info['node_tp'] as node_tp
from map_poi.app_pipeline_parse_map_poi__pp_layer_d
where grass_date='2025-04-10' and region = 'ID'
and common_info.source_name = 'parentwithchild'
) t2
on t1.pp_id = t2.pp_id
index_id	string	成品id
source	string	零件源名称
region	string	国家
cls_id	string	聚簇id
node_tp

string

需要下线父子点零件的node_tp，枚举值：parent/child（同一簇内只可以有一个parent）

发数逻辑（模板）：https://datasuite.shopee.io/studio?project_code=map_poi&asset_id=8743705


下线注意事项
若将某个父子簇内的所有子节点下线，对应簇内的父节点也需要下线；
若将某个父子簇内的父节点下线，对应簇内的所有子节点也需要下线；
下线逻辑整体需要先下线子节点，后下线父节点。
赞成为第一个赞同者
无标签编辑标签
评论
用户图标: [REDACTED_EMAIL]
Sha Liu 发表：
发现TH/MY地区有很多（）内的和 -开头的， 需要处理，例如：（Block 23）和 -Block 23，需要处理成 Block 23

​

先首尾去掉空格，去掉特殊符号后（如果数据在括号内，把首尾的括号都去掉；如果-开头，把开头的-去掉），再首尾去掉空格

回复删除赞2025-11-04
用户图标: 添加头像
写评论...
基于 Atlassian Confluence 7.13.7 技术构建 报告缺陷 Atlassian 新闻
Atlassian

## 截图 / OCR notes

以下行说明 Confluence 页面可能包含截图、界面图、按钮位置、红框或展开源码；当前 raw 主要来自 Chrome copy-all，未对截图做完整 OCR。结构化页面只使用已复制到文本中的信息，截图中的精确字段/按钮/SQL 细节保留 TODO(人工确认)。

- 页面
- 页面树结构
- 页面… 工程操作手册
