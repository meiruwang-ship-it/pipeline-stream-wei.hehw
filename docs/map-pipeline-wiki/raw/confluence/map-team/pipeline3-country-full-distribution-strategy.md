---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2535434803
title: pipeline3.0 - 各国家全量分发处理策略记录
captured: 2026-05-21T18:44:51+08:00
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
pipeline3.0 - 各国家全量分发处理策略记录
Skip to end of metadata
由 Peng Li创建, 最后修改于2025-11-03
Go to start of metadata






ID	是	是	否	
是，新老id转换逻辑：

def regen_indexid(index_id: str):
if '$SEP$' in index_id:
return index_id.split('$SEP$')[1]
else:
return index_id

是	是	
PH	是	是	否	否	否	否	
MY	是	是，完整度为1的数据也进行拦截	是，限定逻辑：
(extra_info['data_mining_rgc_dedup'] is null or get_json_object(extra_info['data_mining_rgc_dedup'], '$.level') != '1')

否	是	否	
VN	是	是	
是，限定逻辑：

(region = 'VN' and extra_info['data_mining_vip_dedup_soft_delete'] is null and (extra_info['data_mining_admin_filter'] != 'delete' or extra_info['data_mining_admin_filter'] is null))
and admin_info.admin_division.admin_division_3.value = ''
and index_id not in (
'1aVN7ZnXwaiPr970kL',
'2cVNleqjarUj5D5mRN',
'3bVNnmpEGkiKqRPGm1',
'5bVNw3O14vSNyzLMDZ',
'6bVNkqXZNVhbJrJLkn',
'73VNylD2EKszXMyy12',
'73VNylD2EKszXMyy12',
'd8VNXm7X8jfQb9PRvB',
'e4VNQbxLjLHbz47zDQ',
'f8VNm9Z5ZauB94vqE3',
'f8VNm9Z5ZauB94vqE3',
'15VNv3GKaNhvjAWNm0',
'27VNw339GMhNyz221M',
'42VNwM8e3xt7OaL05K',
'6aVNLBZWX8hDe3V2Lv',
'6aVNLBZWX8hDe3V2Lv',
'70VNyyDRRQIWLwRjB6',
'73VNylD2EKszXMyy12',
'7aVNy5VyXAc8D2kZXB',
'a5VN697vNkSR3p2Xwj',
'c2VNROzJ4rIN07Xq8V',
'f8VNm9Z5ZauB94vqE3'
)

否	是	否	


TH	是	是	
是，限定逻辑：

not array_contains(map_keys(extra_info),'data_mining_gac_ignored')

否	是	否	
BR	是	是	
是，限定逻辑：

location_info.center.confidence > 5

否	否	否	
BR数据处理流程需处理zipcode补坐标事项（ [REDACTED_EMAIL] @ [REDACTED_EMAIL]
Peng Li ）

TW	是	是	否	否	否	否	
SG	是	是	
是，限定逻辑：

not array_contains(map_keys(extra_info),'data_mining_rgc_ignored')

否	否	否	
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
