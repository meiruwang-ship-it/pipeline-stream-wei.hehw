---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2521548058
title: Pipeline3.0 - Hbase/Hive数据同步
captured: 2026-05-21T17:46:34+08:00
capture_method: Chrome authenticated copy-all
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
Pipeline3.0 - Hbase/Hive数据同步
Skip to end of metadata
由 Peng Li创建, 最后修改于2025-05-12
Go to start of metadata
主要功能
完成关系数据hive to hbase的数据重灌；
完成关系/零件库/母库数据hbase to hive版本生成。


Hive to Hbase
hbase清理：明确对应的国家，在RAM平台上选择对应的hbase表，点击“Truncate”按钮即可进行数据清理；
以清理ID国家MAP:map_poi__index_index_relationship_id为例：





版本重灌场景下各个国家需清理的hbase表记录如下：

ID	
MAP:map_poi__index_index_relationship_id
MAP:map_poi__index_pps_relationship_id
MAP:map_poi__ods_pp_mapping_id
MAP:map_poi__pp_indexs_reverse_relationship_id
MAP:map_poi__pp_index_relationship_id
MAP:map_poi__pp_layer_id
MAP:map_poi__index_id


MAP:map_poi__ods_id视情况处理
VN	MAP:map_poi__index_index_relationship_vn
MAP:map_poi__index_pps_relationship_vn
MAP:map_poi__ods_pp_mapping_vn
MAP:map_poi__pp_indexs_reverse_relationship_vn
MAP:map_poi__pp_index_relationship_vn
MAP:map_poi__pp_layer_vn
MAP:map_poi__index_vn
MAP:map_poi__ods_vn	MAP:map_poi__ods_vn视情况处理
BR	MAP:map_poi__index_index_relationship_br
MAP:map_poi__index_pps_relationship_br
MAP:map_poi__ods_pp_mapping_br
MAP:map_poi__pp_indexs_reverse_relationship_br
MAP:map_poi__pp_index_relationship_br
MAP:map_poi__pp_layer_br
MAP:map_poi__index_br

MAP:map_poi__ods_br视情况处理
TH	MAP:map_poi__index_index_relationship_th
MAP:map_poi__index_pps_relationship_th
MAP:map_poi__ods_pp_mapping_th
MAP:map_poi__pp_indexs_reverse_relationship_th
MAP:map_poi__pp_index_relationship_th
MAP:map_poi__pp_layer_th
MAP:map_poi__index_th

MAP:map_poi__ods_th视情况处理
MY	MAP:map_poi__index_index_relationship_my
MAP:map_poi__index_pps_relationship_my
MAP:map_poi__ods_pp_mapping_my
MAP:map_poi__pp_indexs_reverse_relationship_my
MAP:map_poi__pp_index_relationship_my
MAP:map_poi__pp_layer_my
MAP:map_poi__index_my

MAP:map_poi__ods_my视情况处理
TW	MAP:map_poi__index_index_relationship_tw
MAP:map_poi__index_pps_relationship_tw
MAP:map_poi__ods_pp_mapping_tw
MAP:map_poi__pp_indexs_reverse_relationship_tw
MAP:map_poi__pp_index_relationship_tw
MAP:map_poi__pp_layer_tw
MAP:map_poi__index_tw

MAP:map_poi__ods_tw视情况处理



PH	MAP:map_poi__index_index_relationship_ph
MAP:map_poi__index_pps_relationship_ph
MAP:map_poi__ods_pp_mapping_ph
MAP:map_poi__pp_indexs_reverse_relationship_ph
MAP:map_poi__pp_index_relationship_ph
MAP:map_poi__pp_layer_ph
MAP:map_poi__index_ph

MAP:map_poi__ods_ph视情况处理
未分region	
MAP:map_poi__index_index_relationship
MAP:map_poi__index_pps_relationship
MAP:map_poi__ods_pp_mapping
MAP:map_poi__pp_indexs_reverse_relationship
MAP:map_poi__pp_index_relationship
MAP:map_poi__pp_layer
MAP:map_poi__index



MAP:map_poi__ods视情况处理
hive to hbase：关系数据注入脚本已部署在平台上，点击对应的脚本，输入参数执行即可；


脚本参数说明：

a.  grass_date:参照版本记录表，输入对应版本的grass_date即可；

b. region:参照版本记录表，输入对应版本的region即可，如需将数据注入未分国家的hbase表（如：MAP:map_poi__index_pps_relationship），region参数输入为DEFAULT即可；

c. read_from_old_table: 代表是否需要从hbase分表之前的版本读入数据，输入枚举值：true/false，true代表从hbase分表之前的版本注入数据，false代表从hbase分表之后的版本注入数据，各个国家分表的起始记录可参照版本记录表；

d. RAM_USERNAME:ram平台上个人的用户名；

e. RAM_PASSWORD:[REDACTED]（原文为 RAM 平台个人用户密码字段说明，未保存实际密码）；





Hbase to Hive
不同国家的同步、解析、加工任务已部署在平台上，只需将datahub平台上输入对应的hbase表名（参考上面hbase表记录），将对应同步任务+离线加工任务unfreeze即可，第二天凌晨hbase数据将会自动触发同步。如需当天立即执行，需在将任务unfreeze后，点击对应任务的trigger按钮，该操作会立即吊起同步。

以同步ID国家MAP:map_poi__index_index_relationship_id为例：

同步任务：



离线加工任务：（注：TW未分表，使用的是不带有尾缀的解析任务）



注：第二天数据check无问题后，将对应的分区与改动信息记录到版本记录表中。



赞成为第一个赞同者
无标签编辑标签
用户图标: 添加头像
写评论...
基于 Atlassian Confluence 7.13.7 技术构建 报告缺陷 Atlassian 新闻
Atlassian

## 截图 / OCR notes

该 raw 是早期 query 页面采集结果；当前未做完整截图 OCR。若原 Confluence/Google Docs 页面包含截图、红框、按钮位置或展开源码，结构化页面中的精确 UI/字段细节仍需人工确认。
