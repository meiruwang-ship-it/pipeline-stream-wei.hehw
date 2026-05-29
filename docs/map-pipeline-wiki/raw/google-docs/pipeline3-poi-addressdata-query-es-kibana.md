---
source: https://docs.google.com/document/d/1wvlUKJOqHHA2qD56t5XAL3wF9u59iVU9_PSe6ldMRcs/edit?usp=sharing
title: POI与门址数据查询分析（es+kibana 使用手册）
captured: 2026-05-21T18:11:35+08:00
capture_method: Chrome authenticated Google Docs export as txt
status: raw-capture
parent_confluence: https://confluence.shopee.io/pages/viewpage.action?pageId=2306378469
notes: Exported plain text contains document text only; embedded screenshots/images are not OCRed.
---

POI与门址数据查询分析（es+kibana 使用手册）
查询分析常见的几种数据
A：PP数据
PP数据对应着早期pipeline的零件数据，主要成分包含原始地址串和经过切词等标准化之后的format addr，在对应的pp数据建好索引后，可以直接在kibana上文本搜索。es一般会以文本相关性排序输出。
  

B：母库数据（对外一般是指分发给检索的分发库数据，pipeline内部还存在一个全量的母库数据，区别于分发库，主要是完整度过滤等限制）
母库数据的主要成分是 多个PP聚簇后经过融合选取儿构成的各类字段。
  

如上图：左侧下方是母库的所有字段，右侧是具体数据，红框中的箭头可以点开，查看具体数据的字段值
  

  

核心几个字段说明
placeid ：母库的index id
master_address_pp_id：母库数据融合选择地址的时候，使用的地址文本对应的pp id
master_pp_id： 母库数据融合的时候，选择的坐标源的pp id


C：关系库
关系库主要是 pp 和index的正向关系，方向关系等，一般在数据查询分析的时候关注的pp到index 的关系。查询方式主要有两种
1：直接上DI数据平台查询hive表
  

此方式查询稍慢，要等几十秒


2：由数据侧直接将pp到index 的关系灌入es，直接在es上查询 id
通过把关系库中pp和index直接灌入es，可以很快速的实现pp index 的正反关系查询。


  



几种常见的数据查询
A：通过地址文本查询index id
文本包括 原始地址文本或者fmt 地址文本，通过ES的搜索框可以直接输入文本查询。常见操作如下
step1：选择你要查询的es索引，一般研发会按照数据版本日期命名
  

step2： 直接在查询框输入文本
  

B：通过地址文本查询pp id以及对应的pp数据具体绑定到哪一条index上。
step1：选择 pp索引，查询对应的 ppid，查询地址可以是fmt地址也可以是原始用户输入数据
  

step2：确定对应的 ppid之后，查询 pp到index的关系库索引，确定对应的index id（后续这个表会直接和pp库合并，直接在pp库可查看对应的index id是什么）
  

step3 通过indexid 查询母库数据


  



C：查询母库index id 对应的详细信息
