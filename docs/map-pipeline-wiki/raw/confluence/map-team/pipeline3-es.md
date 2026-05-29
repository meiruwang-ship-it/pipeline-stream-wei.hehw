---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2535446048
title: pipeline 3.0 - ES 注入
captured: 2026-05-21T19:04:42+08:00
capture_method: Chrome authenticated direct-url copy-all
status: raw-capture
structured_page: operations/pipeline3-es.md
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
pipeline 3.0 - ES 注入
Skip to end of metadata
由 [REDACTED_EMAIL]创建, 最后修改于2024-11-19
Go to start of metadata
操作步骤
创建index
创建并执行DI平台任务
创建kibana索引
参考资源
操作步骤
创建 es index， 这一步可以直接在kibana操作台上面执行
读取pp并注入es，具体实现方法参考下面的脚本
创建kibana index pattern （便于在kibana进行人工查询数据）


说明：如果没有登陆用户名和密码，找pipeline同学要即可

创建index
进入操作台页面
入口：http://kibana.elk.data-infra.live-test.shopee.io/map-poi-es-prod-k8s/app/management
进入devtool页面

整理mapping json，直接创建index即可

创建并执行DI平台任务
根据需求修改附件中的注入es脚本
将脚本上传的DI平台
创建DI平台手动任务
设置参数并启动任务 （注意 poi_stat.zip是一个公共包，直接使用即可，其他参数需要根据自己具体情况进行修改）

创建kibana索引
进入操作页面：
入口：http://kibana.elk.data-infra.live-test.shopee.io/map-poi-es-prod-k8s/app/management
进入Stack management

点击index pattern, 点击创建按钮

使用之前创建的es index 名称进行创建kibana index pattern 即可




参考资源
说明，下面的2个资料，可以直接用来注入某个特定region、特定版本的全量PP数据，并能够关联对应的index id
一个可以参考的mapping json
 参考mapping json
注入脚本
 参考脚本




赞成为第一个赞同者
无标签编辑标签
评论
用户图标: [REDACTED_EMAIL]
[REDACTED_EMAIL] 发表：
Other Resources：



Spark Properties:

--archives=hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/gjq_py36.tar.gz#environment \
--jars hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/jars/*\
--conf spark.pyspark.python=./environment/bin/python \
--conf spark.executor.instances=400 \
--conf spark.executor.cores=1 \
--conf spark.executor.memory=6g \
--conf spark.dynamicAllocation.enabled=true \
--conf spark.dynamicAllocation.initialExecutors=500 \
--conf spark.dynamicAllocation.minExecutors=400 \
--conf spark.dynamicAllocation.maxExecutors=600\
--conf spark.default.parallelism=600\
--py-files=poi_stat.zip



回复删除赞2024-11-19
用户图标: 添加头像
写评论...
基于 Atlassian Confluence 7.13.7 技术构建 报告缺陷 Atlassian 新闻
Atlassian

## 截图 / OCR notes

以下行说明 Confluence 页面可能包含截图、界面图、按钮位置、红框或展开源码；当前 raw 主要来自 Chrome copy-all，未对截图做完整 OCR。结构化页面只使用已复制到文本中的信息，截图中的精确字段/按钮/SQL 细节保留 TODO(人工确认)。

- 页面
- 页面树结构
- 页面… 工程操作手册
- 进入操作台页面
- 进入devtool页面
- 进入操作页面：
- 点击index pattern, 点击创建按钮
