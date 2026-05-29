---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2510707229
title: pipeline 3.0 - 只聚不融使用说明
captured: 2026-05-21T19:04:45+08:00
capture_method: Chrome authenticated direct-url copy-all
status: raw-capture
structured_page: operations/pipeline3-cluster-only-no-merge.md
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
pipeline 3.0 - 只聚不融使用说明
Skip to end of metadata
由 [REDACTED_EMAIL]创建, 最后修改于2026-05-07
Go to start of metadata
主要功能
数据准备
发送数据
查看trace
落盘数据到hive
最终结果
升级改动
TH 改动 20260506
主要功能
使用pipeline对地址进行标准化
使用pipeline对地址召回与判重打分，给出聚合结果
数据准备
需要按照如下字段提供数据

source_id： 必填， 需要保证唯一性

region: 必填，地区代码， ID、BR、VN、PH、TH、MY、TW

raw_address:  必填，原始地址

admin_division_1： 必填

admin_division_2： 必填

注：非官方admin可填入坐标数据使用rgc召回结果。

latitude：0.0

longitude：0.0

发送数据
使用如下notebook发送数据到pipeline

send_kafka_to_test_std_simple.ipynb

需要记录发生数据时的version，最后获取结果数据时可以作为筛选条件



查看trace


落盘数据到hive
任务位置：

任务参数：
需要填写grass_date与timestamp，
grass_date 就是当天的日期
timestamp 需要填写数据发生时间，尽量向过去偏移一点，保证所有数据都能够被解析
例如 --grass_date 2024-10-29 --timpstamp "2024-10-29 14:40:00"， 代表在2024-10-29 这天的14:40:00 之后发出了数据，将这个时间点之后的数据进行落盘、解析

保存并执行任务

等待任务执行成功


最终结果
表名：map_poi.app_pipeline_parse_std_extent_output_d
sql：
select *
from map_poi.app_pipeline_parse_std_extent_output_d
where grass_date = '2024-10-25'
and version = 'test_20241025-1117'
limit 5;
数据格式
这个表内就是标准的pp格式数据
中间数据
所有的中间数据都存放在pp的extra_info中，例如
ods_id: 即为输入数据的source_id
es召回数据， 字段：es_recall_data
udf判重结果：字段：udf_result
聚合结果：agg_error_code_set，bind_to_existed_index 代表绑到已有index， 其index id在字段extent_binded_index中；as_new_index，则代表没有绑定到已有index
针对br地区，提供了top10召回数据和top1 的udf打分数据，字段为：br_recall_info
样例数据：
pp
{
    "pp_id": "03BRnAJLEGTyMrmmoL",
    "is_deleted": false,
    "place_type": 1,
    "extra_info": {
        "admin_division_1": "São Paulo",
        "ner_result_json": "",
        "es_recall_num": "30",
        "es_index": "map_pipeline_index_br",
        "ods_id": "user_fe72256949f2a0210a6f47a49f529d6be82b484628b07c06f11c90a52c5add40",
        "admin_division_4": "",
        "admin_division_2": "Monte Alto",
        "admin_division_3": "Vila gadine",
        "raw_address": "7 de setembro, 397",
        "extent_only_need_std": "no",
        "br_query": "SearchRequest: POST /map_pipeline_index_br/_search?routing\u003dMonte+Alto\u0026typed_keys\u003dtrue {\"query\":{\"bool\":{\"filter\":[{\"term\":{\"address.admin_division_1\":{\"value\":\"São Paulo\"}}},{\"term\":{\"address.admin_division_2\":{\"value\":\"Monte Alto\"}}},{\"term\":{\"info.place_type\":{\"value\":1}}}],\"must\":[{\"match\":{\"address.partial_formatted_address\":{\"boost\":1.0,\"minimum_should_match\":\"60%\",\"query\":\"7 De Setembro, 397, Vila gadine\"}}},{\"match\":{\"address.house_number\":{\"boost\":2.5,\"query\":\"397\"}}}]}},\"size\":30}",
        "extent_binded_index": "75BR2GjlrvF2aKLpaj",
        "extent_from_module": "aggregate_module",
        "agg_has_error": "false",
        "trace_id": "user_fe72256949f2a0210a6f47a49f529d6be82b484628b07c06f11c90a52c5add40",
        "es_recall_data": "[{\"place_id\":\"75BR2GjlrvF2aKLpaj\",\"address\":{\"admin_division_1\":\"São Paulo\",\"admin_division_2\":\"Monte Alto\",\"admin_division_3\":\"\",\"street\":\"Rua 7 De Setembro\",\"street_name\":\"Rua 7 De Setembro\",\"street_number\":\"\",\"formatted_address\":\"Rua 7 De Setembro, 397, Monte Alto-São Paulo, 15910-000, Brasil\",\"partial_formatted_address\":\"Rua 7 De Setembro, 397\",\"floor_number\":\"\",\"extra_info\":\"{\\\"admin_division_1_confidence\\\": \\\"-1.0\\\", \\\"master_address_pp_source\\\": \\\"google\\\", \\\"admin_division_2_confidence\\\": \\\"-1.0\\\", \\\"admin_division_3_confidence\\\": \\\"-1.0\\\", \\\"master_address_pp_id\\\": \\\"deBRmxOLvrspe7K25D\\\", \\\"describe\\\": \\\"\\\", \\\"pp_ids\\\": \\\"33BR685J4OSp1QBOKG_spx_driver,deBRmxOLvrspe7K25D_google,58BRd1D8JKuLoO2jb6_google_crawler\\\", \\\"completeness_type\\\": \\\"5\\\", \\\"master_pp_id\\\": \\\"deBRmxOLvrspe7K25D\\\", \\\"raw_address\\\": \\\"R. 7 de Setembro, 397 - Vila Gadine, Monte Alto - SP, 15910-000, Brasil\\\", \\\"master_pp_source\\\": \\\"google\\\"}\",\"building_number\":\"\",\"house_number\":\"397\",\"poi_name\":\"\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-br-10618300001-5895659d58-xzptx\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"são paulo\\\",\\\"original_value\\\":\\\"São Paulo\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"monte alto\\\",\\\"original_value\\\":\\\"Monte Alto\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"397\\\",\\\"original_value\\\":\\\"397\\\",\\\"confidence\\\":0.95,\\\"start\\\":5,\\\"end\\\":6,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"rua 7 de setembro\\\",\\\"original_value\\\":\\\"rua 7 de setembro\\\",\\\"confidence\\\":0.9,\\\"start\\\":0,\\\"end\\\":4,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"rua 7 de setembro, 397, monte alto - são paulo, brazil\\\",\\\"rest_info\\\":[[\\\"vila\\\",6.0],[\\\"gadine\\\",7.0],[\\\"monte\\\",9.0],[\\\"alto\\\",10.0],[\\\"sp\\\",11.0],[\\\"15910-000\\\",13.0],[\\\"brasil\\\",15.0]]}}\"},\"info\":{\"place_id\":\"75BR2GjlrvF2aKLpaj\",\"source\":\"google\",\"place_type\":1},\"location\":{\"lat\":-21.2584355,\"lon\":-48.489022}}]",
        "udf_result": "{\"75BR2GjlrvF2aKLpaj\": {\"score\": 1.0, \"status_code\": 0, \"error_info\": null, \"single_cal_time_ms\": 1, \"time_cost_statistics\": 0, \"service_request\": \"no_request\", \"algo_version\": \"1.4.7\", \"algo_file\": \"/mnt/ssd/2/yarn/nm-local-dir/usercache/flink/appcache/application_1727330803232_102225/python-dist-e2302b78-a08c-4c24-87aa-52507a0c923d/python-files/site-packages_10.zip/site-packages_10/algo_deduplication/__init__.py\", \"file\": \"/mnt/ssd/2/yarn/nm-local-dir/usercache/flink/appcache/application_1727330803232_102225/python-dist-e2302b78-a08c-4c24-87aa-52507a0c923d/python-files/site-packages_10.zip/site-packages_10/shopee_poi_sim/shopee_poi_sim_udf.py\", \"total_single_time_ms\": 1, \"total_time_ms\": 1}}",
        "agg_error_code_set": "bind_to_existed_index",
        "br_recall_info": "[{\"place_id\":\"75BR2GjlrvF2aKLpaj\",\"fmt_address\":\"Rua 7 De Setembro, 397, Monte Alto-São Paulo, 15910-000, Brasil\",\"lat\":-21.2584355,\"lon\":-48.489022,\"es_score\":40.87886,\"udf_score\":0.0},{\"place_id\":\"\",\"fmt_address\":\"\",\"lat\":0.0,\"lon\":0.0,\"es_score\":0.0,\"udf_score\":0.0},{\"place_id\":\"\",\"fmt_address\":\"\",\"lat\":0.0,\"lon\":0.0,\"es_score\":0.0,\"udf_score\":0.0},{\"place_id\":\"\",\"fmt_address\":\"\",\"lat\":0.0,\"lon\":0.0,\"es_score\":0.0,\"udf_score\":0.0},{\"place_id\":\"\",\"fmt_address\":\"\",\"lat\":0.0,\"lon\":0.0,\"es_score\":0.0,\"udf_score\":0.0},{\"place_id\":\"\",\"fmt_address\":\"\",\"lat\":0.0,\"lon\":0.0,\"es_score\":0.0,\"udf_score\":0.0},{\"place_id\":\"\",\"fmt_address\":\"\",\"lat\":0.0,\"lon\":0.0,\"es_score\":0.0,\"udf_score\":0.0},{\"place_id\":\"\",\"fmt_address\":\"\",\"lat\":0.0,\"lon\":0.0,\"es_score\":0.0,\"udf_score\":0.0},{\"place_id\":\"\",\"fmt_address\":\"\",\"lat\":0.0,\"lon\":0.0,\"es_score\":0.0,\"udf_score\":0.0},{\"place_id\":\"\",\"fmt_address\":\"\",\"lat\":0.0,\"lon\":0.0,\"es_score\":0.0,\"udf_score\":0.0},{\"place_id\":\"75BR2GjlrvF2aKLpaj\",\"fmt_address\":\"Rua 7 De Setembro, 397, Monte Alto-São Paulo, 15910-000, Brasil\",\"lat\":-21.2584355,\"lon\":-48.489022,\"es_score\":40.87886,\"udf_score\":1.0}]"
    },
    "common_info": {
        "confidence": 0,
        "copyright": true,
        "source_name": "statistics",
        "source_version": "test_20241029-1148"
    },
    "poi_info": {
        "name_info": {
            "name": {
                "pt": ""
            },
            "alias_name": []
        },
        "category": {
            "value": "",
            "code": ""
        }
    },
    "address_info": {
        "formatted_address": {
            "pt": "7 De Setembro, 397, Vila gadine, Monte Alto-São Paulo, 15910-000, Brasil"
        },
        "partial_formatted_address": {
            "pt": "7 De Setembro, 397, Vila gadine"
        },
        "alias_formatted_address": [],
        "address_component": {
            "area_info": {},
            "street_info": {
                "street_1": {
                    "pt": {
                        "street_name": "7 De Setembro",
                        "lang_code": "pt",
                        "street_number": "",
                        "tag": "street",
                        "value": "7 De Setembro"
                    }
                }
            },
            "building_number": "",
            "house_number": "397",
            "floor_number": "",
            "room_number": "",
            "others": {}
        },
        "raw_address": [{
            "value": "7 de setembro, 397",
            "lang_code": "pt"
        }]
    },
    "admin_info": {
        "zipcode": ["15910-000"],
        "admin_division": {
            "region": "BR",
            "admin_division_1": {
                "value": "São Paulo"
            },
            "admin_division_2": {
                "value": "Monte Alto"
            },
            "admin_division_3": {
                "value": "Vila gadine"
            },
            "admin_division_4": {
                "value": ""
            },
            "admin_division_5": {
                "value": ""
            },
            "admin_division_6": {
                "value": ""
            },
            "admin_division_7": {
                "value": ""
            },
            "admin_division_8": {
                "value": ""
            }
        }
    },
    "location_info": {
        "center": {
            "confidence": 0,
            "lat": -21.2584355,
            "lon": -48.489022
        },
        "geometry": ""
    },
    "debug_info": {
        "trace_id": ["user_fe72256949f2a0210a6f47a49f529d6be82b484628b07c06f11c90a52c5add40"],
        "health_check": ["source error statistics"],
        "ctime": 1730182405603,
        "mtime": 1730182405603,
        "message_type": "statistics",
        "version": "test_20241029-1148"
    }
}


升级改动
TH 改动 20260506
背景



改动点

在做ner的时候，跳过一个原有的逻辑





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
