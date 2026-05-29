'''
Author: wei.hehw
Date: 2026-05-11 11:39:47
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:40:32
Description: 请填写简介
'''
'''
Author: wei.hehw
Date: 2026-05-11 11:39:34
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:39:36
Description: 请填写简介
'''
import json
from copy import deepcopy
import sys
import pyspark.sql.types as T
from pyspark import SparkContext, SparkConf
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from kafka import KafkaProducer
import time
import argparse
from pyspark import StorageLevel
from py4j.java_gateway import java_import

# 初始化 Spark 配置和上下文
sc: SparkConf = SparkConf()
scontext: SparkContext = SparkContext()
spark: SparkSession = SparkSession.builder.config(conf=sc).enableHiveSupport().getOrCreate()

# 只保留模块导入
import datetime
from datetime import timedelta

# 脚本说明
"""
此脚本用于从 HDFS 读取数据并发送到 Kafka 主题。
支持多个数据源（user, google, spx_driver, foody）和地区（ID, PH 等）。
支持单region单source、多region多source的处理模式。
支持不同region配置不同的source列表。
脚本通过批量处理来控制发送速率并确保可靠的数据传输。
"""

# 命令行参数解析
parser = argparse.ArgumentParser()
parser.add_argument('--batch_size', type=str, required=True, help='每批次发送的记录数量')
parser.add_argument('--partition_size', type=str, required=True, help='并行度')
parser.add_argument('--execute_env', type=str, required=True, help='运行环境：test 或 prod')
parser.add_argument('--grass_date', type=str, required=True, help='要处理的数据日期')
parser.add_argument('--source', type=str, required=False, help='单个数据源（user, google, spx_driver, foody）')
parser.add_argument('--region', type=str, required=False, help='单个地区代码（例如：ID, PH）')
parser.add_argument('--sources', type=str, required=False, help='多个数据源，用逗号分隔（例如：user,google,spx_driver,foody）')
parser.add_argument('--regions', type=str, required=False, help='多个地区代码，用逗号分隔（例如：ID,PH,SG）')
parser.add_argument('--region_sources', type=str, required=False, 
                   help='region和source的映射，格式：region1:source1,source2;region2:source1,source3（例如：ID:user,google,spx_driver,foody;BR:user,google,spx_driver）')
args = parser.parse_args()

BATCH_SIZE = args.batch_size
EXECUTE_ENV = args.execute_env
GRASS_DATE = args.grass_date
PARTITION_SIZE = args.partition_size

# 自动检测模式并设置参数
def detect_mode_and_setup():
    """
    自动检测运行模式并设置相应参数
    """
    # 检查是否提供了region_sources参数
    if args.region_sources:
        print("检测到region_sources参数，使用自定义映射模式")
        REGION_SOURCES_MAP = {}
        SOURCES = []
        REGIONS = []
        
        region_source_pairs = args.region_sources.split(';')
        for pair in region_source_pairs:
            if ':' in pair:
                region, sources_str = pair.split(':', 1)
                region = region.strip()
                sources = [s.strip() for s in sources_str.split(',')]
                REGION_SOURCES_MAP[region] = sources
                REGIONS.append(region)
                SOURCES.extend(sources)
        
        # 去重
        SOURCES = list(set(SOURCES))
        REGIONS = list(set(REGIONS))
        MODE = 'custom'
        
    # 检查是否同时提供了sources和regions参数
    elif args.sources and args.regions:
        print("检测到sources和regions参数，使用多region多source模式")
        SOURCES = [s.strip() for s in args.sources.split(',')]
        REGIONS = [r.strip() for r in args.regions.split(',')]
        # 所有region使用相同的source列表
        REGION_SOURCES_MAP = {region: SOURCES for region in REGIONS}
        MODE = 'multi'
        
    # 检查是否同时提供了source和region参数
    elif args.source and args.region:
        print("检测到source和region参数，使用单region单source模式")
        SOURCES = [args.source]
        REGIONS = [args.region]
        REGION_SOURCES_MAP = {args.region: [args.source]}
        MODE = 'single'
        
    else:
        print("Error: 请提供以下参数组合之一：")
        print("1. --source 和 --region (单region单source)")
        print("2. --sources 和 --regions (多region多source)")
        print("3. --region_sources (自定义region-source映射)")
        exit(1)
    
    return MODE, SOURCES, REGIONS, REGION_SOURCES_MAP

# 自动检测模式
MODE, SOURCES, REGIONS, REGION_SOURCES_MAP = detect_mode_and_setup()

# 打印执行参数
print("params: ")
print("env: ", EXECUTE_ENV)
print("batch size: ", BATCH_SIZE)
print("grass date: ", GRASS_DATE)
print("mode: ", MODE)
print("regions: ", REGIONS)
print("sources: ", SOURCES)
print("region-sources mapping: ", REGION_SOURCES_MAP)

# Kafka 配置参数
batch_size = BATCH_SIZE  # 每批次的记录数量
send_interval = 1  # 发送间隔，单位为秒


###
## 这个脚本会被worflow里面的例行任务用到，注意不要随意改动
##

####################### 2.控制速度发数方式 ##########################
bootstrap_servers = []
topic = ''
if EXECUTE_ENV == 'test':
    bootstrap_servers=[
        'di-kafkatest01-bg0-bootstrap01-telin-sg.data-infra.shopee.io:9093',
        'di-kafkatest01-bg0-bootstrap02-telin-sg.data-infra.shopee.io:9093',
        'di-kafkatest01-bg0-bootstrap03-telin-sg.data-infra.shopee.io:9093'
    ]
    topic = "map_poi_access_test"
elif EXECUTE_ENV == 'prod':
    bootstrap_servers=[
        'di-kafka-at01-bg1-bootstrap01-airtrunk-sg.data-infra.shopee.io:9093',
        'di-kafka-at01-bg1-bootstrap02-airtrunk-sg.data-infra.shopee.io:9093',
        'di-kafka-at01-bg1-bootstrap03-airtrunk-sg.data-infra.shopee.io:9093'
    ]
    topic = "map_poi_access"

# Kafka 认证配置
sasl_mechanism = 'PLAIN'
sasl_plain_username = 'map_poi'
sasl_plain_password = '1qYevsICJePB'

def create_producer():
    """
    创建并返回一个配置好的 Kafka 生产者实例。
    包含认证和序列化配置。
    """
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        security_protocol='SASL_PLAINTEXT',
        sasl_mechanism=sasl_mechanism,
        sasl_plain_username=sasl_plain_username,
        sasl_plain_password=sasl_plain_password,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all'
    )
    print("Producer configuration:", producer.config)
    return producer

def on_send_success(record_metadata):
    """
    消息发送成功的回调函数。
    记录已发送消息的主题、分区和偏移量。
    """
    print(f"Message sent successfully to {record_metadata.topic} partition {record_metadata.partition} offset {record_metadata.offset}")

def on_send_error(excp):
    """
    消息发送失败的回调函数。
    记录发送过程中发生的错误。
    """
    print(f"Error while sending message: {excp}")

def send_partition_to_kafka(iterator, batch_size, send_interval, topic):
    """
    处理数据分区并以批次方式发送到 Kafka。
    
    参数：
        iterator: 分区数据迭代器
        batch_size: 每批次发送的记录数
        send_interval: 批次发送间隔时间
        topic: 目标 Kafka 主题
    """
    producer = create_producer()
    batch_data = []

    for row in iterator:
        row_dict = row.asDict()
        batch_data.append(row_dict)

        if len(batch_data) >= int(batch_size):
            for data in batch_data:
                producer.send(topic, value=data).add_callback(on_send_success).add_errback(on_send_error)

            batch_data = []
            time.sleep(send_interval)

    if len(batch_data) > 0:
        for data in batch_data:
            producer.send(topic, value=data).add_callback(on_send_success).add_errback(on_send_error)

    producer.flush()
    producer.close()  # 确保在每个分区处理完后关闭 producer

def send_df_to_kafka(df, batch_size, send_interval, topic):
    """
    通过分区处理将 DataFrame 发送到 Kafka。
    
    参数：
        df: 要发送的 Spark DataFrame
        batch_size: 每批次的记录数
        send_interval: 批次发送间隔
        topic: 目标 Kafka 主题
    """
    rdd = df.rdd
    rdd.repartition(int(PARTITION_SIZE)).foreachPartition(lambda iterator: send_partition_to_kafka(iterator, batch_size, send_interval, topic))

def check_and_process_data(source, region):
    """
    主要处理函数，检查数据是否存在并发送到 Kafka。
    
    参数：
        source: 要处理的数据源（user, google, spx_driver, foody）
        region: 要处理的地区代码
    """
    print(f"Processing {source} data for region {region}...")
    now = datetime.datetime.now()
    date_string = now.strftime("%Y%m%d-%H%M")
    print("version:"+str(date_string))

    # 构建 HDFS 数据路径
    base_path = f"hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region={region}/source={source}"
    
    # 检查是否需要特殊处理日期
    need_date_adjustment = (region == 'TH' and source == 'spx_driver')
    
    if need_date_adjustment:
        try:
            # 先减40天，然后转换为 20250801 格式
            original_date = datetime.datetime.strptime(GRASS_DATE, '%Y-%m-%d')
            adjusted_date = original_date - datetime.timedelta(days=39)
            formatted_date = adjusted_date.strftime('%Y%m%d')
        except ValueError:
            formatted_date = GRASS_DATE
    else:
        formatted_date = GRASS_DATE
    
    path = f"{base_path}/grass_date={formatted_date}"
    print(f"{source} path for {region}: ", path)

    # 设置 Hadoop 文件系统访问
    hadoop_conf = spark._jsc.hadoopConfiguration()
    java_import(spark._jvm, 'org.apache.hadoop.fs.FileSystem')
    java_import(spark._jvm, 'org.apache.hadoop.fs.Path')
    fs = spark._jvm.FileSystem.get(hadoop_conf)
    p = spark._jvm.Path(path)

    # 检查数据是否存在并处理
    if fs.exists(p):
        print(f"Path exists for {source} in {region}.")
        df = spark.read.parquet(path) \
            .withColumn("source", F.lit(source)) \
            .withColumn("region", F.lit(region)) \
            .withColumn("version", F.lit(date_string)) \
            .select("content_str", "region", "source", "version")
        print(f'Data count for {source} in {region}: {df.count()}')
        send_df_to_kafka(df, batch_size, send_interval, topic)
    else:
        print(f"Path does not exist for {source} in {region}, skipping")

    print(f"{source} done for {region}")

def process_all_combinations():
    """
    处理所有region和source的组合
    """
    # 计算总组合数
    total_combinations = sum(len(sources) for sources in REGION_SOURCES_MAP.values())
    current_combination = 0
    
    print(f"开始处理 {total_combinations} 个组合...")
    
    for region, sources in REGION_SOURCES_MAP.items():
        print(f"\n处理region: {region}，包含sources: {sources}")
        for source in sources:
            current_combination += 1
            print(f"\n处理组合 {current_combination}/{total_combinations}: region={region}, source={source}")
            
            try:
                check_and_process_data(source.lower(), region)
                print(f"成功处理: region={region}, source={source}")
            except Exception as e:
                print(f"处理失败: region={region}, source={source}, error: {str(e)}")
                continue
    
    print(f"\n所有组合处理完成，共处理 {total_combinations} 个组合")

# 执行处理
if MODE == 'single':
    # 单region单source模式
    check_and_process_data(SOURCES[0].lower(), REGIONS[0])
else:
    # 多region多source模式或自定义模式
    process_all_combinations()

exit(0)

