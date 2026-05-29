'''
Author: wei.hehw
Date: 2026-05-11 18:45:41
LastEditors: wei.hehw
LastEditTime: 2026-05-11 18:45:42
Description: 请填写简介
'''
import json
from copy import deepcopy
import sys
import pyspark.sql.types as T
from pyspark import SparkContext, SparkConf
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import time
import argparse
from pyspark import StorageLevel
from py4j.java_gateway import java_import
from datetime import datetime, timedelta

# 初始化 Spark 配置和上下文
sc: SparkConf = SparkConf()
scontext: SparkContext = SparkContext(conf=sc)
spark: SparkSession = SparkSession.builder.config(conf=sc).enableHiveSupport().getOrCreate()

# 脚本说明
"""
此脚本用于将 Kafka 数据合并到全量表中。
合并规则：
1. 根据 unique_id 判断是否为新增数据
2. 如果是新增数据则插入
3. 如果是已存在数据则更新
4. 保持未变更的数据不变
"""

# 命令行参数解析
parser = argparse.ArgumentParser()
parser.add_argument('--region', type=str, required=True, help='地区代码（例如：ID, PH）')
parser.add_argument('--user_start_date', type=str, help='user数据源开始日期，格式：YYYY-MM-DD')
parser.add_argument('--user_end_date', type=str, help='user数据源结束日期，格式：YYYY-MM-DD')
parser.add_argument('--google_start_date', type=str, help='google数据源开始日期，格式：YYYY-MM-DD')
parser.add_argument('--google_end_date', type=str, help='google数据源结束日期，格式：YYYY-MM-DD')
parser.add_argument('--spx_start_date', type=str, help='spx_driver数据源开始日期，格式：YYYY-MM-DD')
parser.add_argument('--spx_end_date', type=str, help='spx_driver数据源结束日期，格式：YYYY-MM-DD')
parser.add_argument('--foody_start_date', type=str, help='foody数据源开始日期，格式：YYYY-MM-DD')
parser.add_argument('--foody_end_date', type=str, help='foody数据源结束日期，格式：YYYY-MM-DD')
args = parser.parse_args()
REGION = args.region

# 定义所有数据源及其日期范围
SOURCE_DATE_RANGES = {
    'user': {
        'start_date': args.user_start_date,
        'end_date': args.user_end_date
    },
    'google': {
        'start_date': args.google_start_date,
        'end_date': args.google_end_date
    },
    'spx_driver': {
        'start_date': args.spx_start_date,
        'end_date': args.spx_end_date
    },
    'foody': {
        'start_date': args.foody_start_date,
        'end_date': args.foody_end_date
    }
}

# 获取所有结束日期中的最大值作为当前处理日期
END_DATE = max(dates['end_date'] for dates in SOURCE_DATE_RANGES.values() if dates['end_date'] is not None)

# 获取所有开始日期中的最小值
START_DATE = min(dates['start_date'] for dates in SOURCE_DATE_RANGES.values() if dates['start_date'] is not None)

# 计算上一个全量分区日期（默认为最早开始日期的前一天）
LAST_FULL_PARTITION_DATE = (datetime.strptime(START_DATE, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
# LAST_FULL_PARTITION_DATE = '2024-03-15'
# 过滤掉未设置日期范围的数据源
SOURCES = [source for source, dates in SOURCE_DATE_RANGES.items() 
          if dates['start_date'] is not None and dates['end_date'] is not None]

# 计算每个数据源的日期范围
SOURCE_DATE_LISTS = {}
for source in SOURCES:
    start_dt = datetime.strptime(SOURCE_DATE_RANGES[source]['start_date'], "%Y-%m-%d")
    end_dt = datetime.strptime(SOURCE_DATE_RANGES[source]['end_date'], "%Y-%m-%d")
    SOURCE_DATE_LISTS[source] = [(start_dt + timedelta(days=x)).strftime("%Y-%m-%d") 
                                for x in range((end_dt - start_dt).days + 1)]

# 打印执行参数
print("params: ")
print("region: ", REGION)
print("start date: ", START_DATE)
print("end date: ", END_DATE)
print("last full partition date: ", LAST_FULL_PARTITION_DATE)
print("sources and date ranges: ")
for source in SOURCES:
    print(f"{source}: {SOURCE_DATE_RANGES[source]['start_date']} to {SOURCE_DATE_RANGES[source]['end_date']}")

def get_kafka_data_path(source, date):
    """
    获取 Kafka 数据的 HDFS 路径
    """
    base_path = f"hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region={REGION}/source={source}"
    return f"{base_path}/grass_date={date}"

def count_source_data(df, source, date):
    """
    统计数据源的数据量
    """
    count = df.count()
    print(f"{source} 数据源 {date} 数据量: {count}")
    return count

def count_new_records(source, date):
    """
    统计全量表更新前后的新增数据量
    """
    # 获取前一天的日期
    prev_date = (datetime.strptime(date, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
    
    # 统计更新前的数据量
    before_count = spark.sql(f"""
        select count(1) as cnt
        from map_poi.map_pipeline_after_preprocess_df
        where region = '{REGION}'
        and grass_date = '{LAST_FULL_PARTITION_DATE}'
        and source = '{source}'
    """).collect()[0]['cnt']
    
    # 统计更新后的数据量
    after_count = spark.sql(f"""
        select count(1) as cnt
        from map_poi.map_pipeline_after_preprocess_df
        where region = '{REGION}'
        and grass_date = '{END_DATE}'
        and source = '{source}'
    """).collect()[0]['cnt']
    
    # 统计新增数据量
    new_count = spark.sql(f"""
        select count(1) as cnt
        from map_poi.map_pipeline_after_preprocess_df t1
        where region = '{REGION}'
        and grass_date = '{END_DATE}'
        and source = '{source}'
        and not exists (
            select 1
            from map_poi.map_pipeline_after_preprocess_df t2
            where t2.region = '{REGION}'
            and t2.grass_date = '{LAST_FULL_PARTITION_DATE}'
            and t2.source = '{source}'
            and t2.unique_id = t1.unique_id
        )
    """).collect()[0]['cnt']
    
    print(f"\n{source} {END_DATE} 全量表统计信息:")
    print(f"更新前数据量: {before_count}")
    print(f"更新后数据量: {after_count}")
    print(f"新增数据量: {new_count}")
    
    return before_count, after_count, new_count

def get_schema(source):
    """
    根据数据源返回对应的 JSON schema
    """
    if source == 'user':
        return spark.read.json(scontext.parallelize([r'''{"id":"200357218","unique_id":"4070a92b95cf5ffe28e49bb91059397e58e3b3c8df3469641d357c5c2bf34518","userid":"608908963","address":"(Asrama Amal) Jalan Amal No. 77, Pulo Brayan Darat Ii, Medan Timur","state":"SUMATERA UTARA","city":"KOTA MEDAN","district":"MEDAN TIMUR","town":"","zipcode":"20239","latitude":3.6247170815041283,"longitude":98.67731211706996,"data_type":"increment","admin_division_1_filled":"Sumatera Utara","admin_division_2_filled":"Kota Medan","admin_division_3_filled":"Medan Timur","admin_division_4_filled":"P Berayan Darat I","full_raw_address":"(Asrama Amal) Jalan Amal No. 77, Pulo Brayan Darat Ii, Medan Timur,SUMATERA UTARA,KOTA MEDAN,MEDAN TIMUR,,ID"}'''])).schema
    elif source == 'google':
        return spark.read.json(scontext.parallelize([r'''{"address_components_ori":[{"types":"[plus_code]","short_name":"FJ32+GGW","long_name":"FJ32+GGW"},{"types":"[administrative_area_level_5, political]","short_name":"Kesatrian","long_name":"Kesatrian"},{"types":"[administrative_area_level_4, political]","short_name":"Siswodipuran","long_name":"Siswodipuran"},{"types":"[administrative_area_level_3, political]","short_name":"Kec. Boyolali","long_name":"Kecamatan Boyolali"},{"types":"[administrative_area_level_2, political]","short_name":"Kabupaten Boyolali","long_name":"Kabupaten Boyolali"},{"types":"[administrative_area_level_1, political]","short_name":"Jawa Tengah","long_name":"Jawa Tengah"},{"types":"[country, political]","short_name":"ID","long_name":"Indonesia"},{"types":"[postal_code]","short_name":"57311","long_name":"57311"}],"admin_division_1_filled":"Jawa Tengah","admin_division_2_filled":"Kab. Boyolali","admin_division_3_filled":"Boyolali","admin_division_4_filled":"Siswodipuran","formatted_address":"FJ32+GGW, Kesatrian, Siswodipuran, Kec. Boyolali, Kabupaten Boyolali, Jawa Tengah 57311, Indonesia","full_raw_address":"FJ32+GGW, Kesatrian, Siswodipuran, Kec. Boyolali, Kabupaten Boyolali, Jawa Tengah 57311, Indonesia","geometry":{"location":{"lng":110.6013247,"lat":-7.5461398},"viewport":{"southwest":null,"northeast":null},"location_type":null},"hash_key":"0607b2c2f065694c96d07125015536df8b0ccef8baf5d98ecbf42ea511be31c8","latitude":-7.5461398,"longitude":110.6013247,"place_id":"ChIJywWxBE9pei4RjQMGqohKaxY","types":["establishment","local_government_office","point_of_interest"]}'''])).schema
    elif source == 'spx_driver':
        return spark.read.json(scontext.parallelize([r'''{"raw_address":"air genting dusun 6 berdekatan sama tukang kosen","admin1":"sumatera utara","admin2":"kab. asahan","admin3":"air batu","complete_time":"1749360968","lat":"2.9137215","lng":"99.6932512","order_id":"SPXID050272062616","source":"spx_driver","type":"buyer","id":"spx_ebd67441d4df44b1a51c61e812262472","full_raw_address":"air genting dusun 6 berdekatan sama tukang kosen,sumatera utara,kab. asahan,air batu"}'''])).schema
    elif source == 'foody':
        return spark.read.json(scontext.parallelize([r'''{"raw_address":"amin santan, jalan mayjen yusuf singedekane, keramasan","admin1":"sumatera selatan","admin2":"kota palembang","admin3":"kertapati","complete_time":"1749472631434","lat":"-3.0201833","lng":"104.71891","order_id":"2606772896937984265","source":"foody","type":"buyer","id":"foody_8c46ba626a55410d9f54b21c0933daf4","full_raw_address":"amin santan, jalan mayjen yusuf singedekane, keramasan,sumatera selatan,kota palembang,kertapati"}'''])).schema
    else:
        raise ValueError(f"不支持的数据源: {source}")


def process_user_data(df):
    """
    处理用户数据
    """
    return df.select(
        F.col('unique_id').alias('unique_id'),
        F.col('content_str'),
        F.col('latitude').alias('latitude'),
        F.col('longitude').alias('longitude'),
        F.col('admin_division_1_filled').alias('admin1'),
        F.col('admin_division_2_filled').alias('admin2'),
        F.col('admin_division_3_filled').alias('admin3'),
        F.col('admin_division_4_filled').alias('admin4'),
        F.col('address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(GRASS_DATE).alias('grass_date'),
        F.lit('user').alias('source')
    )

def process_google_data(df):
    """
    处理 Google 数据
    """
    return df.select(
        F.col('hash_key').alias('unique_id'),
        F.col('content_str'),
        F.col('latitude').alias('latitude'),
        F.col('longitude').alias('longitude'),
        F.col('admin_division_1_filled').alias('admin1'),
        F.col('admin_division_2_filled').alias('admin2'),
        F.col('admin_division_3_filled').alias('admin3'),
        F.col('admin_division_4_filled').alias('admin4'),
        F.col('full_raw_address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(GRASS_DATE).alias('grass_date'),
        F.lit('google').alias('source')
    )

def process_spx_data(df):
    """
    处理 SPX 数据
    """
    return df.select(
        F.col('id').alias('unique_id'),
        F.col('content_str'),
        F.col('lat').alias('latitude'),
        F.col('lng').alias('longitude'),
        F.col('admin1').alias('admin1'),
        F.col('admin2').alias('admin2'),
        F.col('admin3').alias('admin3'),
        F.lit('').alias('admin4'),
        F.col('raw_address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(GRASS_DATE).alias('grass_date'),
        F.lit('spx_driver').alias('source')
    )

def process_foody_data(df):
    """
    处理 Foody 数据
    """
    return df.select(
        F.col('id').alias('unique_id'),
        F.col('content_str'),
        F.col('lat').alias('latitude'),
        F.col('lng').alias('longitude'),
        F.col('admin1').alias('admin1'),
        F.col('admin2').alias('admin2'),
        F.col('admin3').alias('admin3'),
        F.lit('').alias('admin4'),
        F.col('raw_address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(GRASS_DATE).alias('grass_date'),
        F.lit('foody').alias('source')
    )

def process_data():
    """
    处理数据合并的主要函数
    """
    print(f"开始处理数据...")
    now = datetime.now()
    date_string = now.strftime("%Y%m%d-%H%M")
    print("version:"+str(date_string))

    # 存储所有处理后的数据框
    all_processed_dfs = []
    # 存储每个数据源的数据量
    source_counts = {}

    # 处理每个数据源
    for source in SOURCES:
        print(f"\n开始处理 {source} 数据...")
        source_dates = SOURCE_DATE_LISTS[source]
        
        # 存储当前数据源所有日期的数据框
        source_processed_dfs = []

        # 处理数据源的每个日期
        for current_date in source_dates:
            print(f"处理 {current_date} 的数据...")
            
            # 设置当前处理的日期
            global GRASS_DATE
            GRASS_DATE = current_date
            
            # 获取数据路径
            kafka_data_path = get_kafka_data_path(source, current_date)

            try:
                # 读取并处理 Kafka 数据，增加分区数
                kafka_df = spark.read.parquet(kafka_data_path) \
                    .repartition(50) \
                    .withColumn('result', F.from_json(F.col('content_str'), get_schema(source))) \
                    .select(F.col('result.*'), F.col('content_str'))

                # 统计数据源数据量
                source_count = count_source_data(kafka_df, source, current_date)

                # 根据数据源类型处理数据
                if source == 'user':
                    processed_df = process_user_data(kafka_df)
                elif source == 'google':
                    processed_df = process_google_data(kafka_df)
                elif source == 'spx_driver':
                    processed_df = process_spx_data(kafka_df)
                elif source == 'foody':
                    processed_df = process_foody_data(kafka_df)
                else:
                    raise ValueError(f"不支持的数据源: {source}")

                # 增加分区数并持久化
                processed_df = processed_df.repartition(50).persist(StorageLevel.MEMORY_AND_DISK)
                source_processed_dfs.append(processed_df)
                print(f"{source} {current_date} 数据处理完成")

            except Exception as e:
                print(f"处理 {source} {current_date} 数据时出错: {str(e)}")
                continue

        # 合并当前数据源所有日期的数据
        if source_processed_dfs:
            source_all_df = source_processed_dfs[0]
            for df in source_processed_dfs[1:]:
                source_all_df = source_all_df.unionAll(df)
            # 增加分区数并持久化
            source_all_df = source_all_df.repartition(100).persist(StorageLevel.MEMORY_AND_DISK)
            all_processed_dfs.append(source_all_df)
            # 记录当前数据源的总数据量
            source_counts[source] = source_all_df.count()
            print(f"{source} 所有日期数据合并完成")

    # 合并所有数据源的数据
    if all_processed_dfs:
        all_processed_df = all_processed_dfs[0]
        for df in all_processed_dfs[1:]:
            all_processed_df = all_processed_df.unionAll(df)

        # 增加分区数并持久化
        all_processed_df = all_processed_df.repartition(200).persist(StorageLevel.MEMORY_AND_DISK)

        # 创建临时视图
        all_processed_df.createOrReplaceTempView("res")

        # 执行合并 SQL
        merge_sql = f'''
        insert overwrite table map_poi.map_pipeline_after_preprocess_df partition(region,grass_date,source)

        -- 新增或更新
        select /*+ REPARTITION(1) */ 
            unique_id
            ,content_str
            ,latitude
            ,longitude
            ,admin1
            ,admin2
            ,admin3
            ,admin4
            ,raw_address
            ,region
            ,"{END_DATE}" grass_date  -- 使用结束日期作为分区日期
            ,source
        from res

        union all

        -- 保持不变
        select /*+ REPARTITION(100) */
            t1.unique_id
            ,t1.content_str
            ,t1.latitude
            ,t1.longitude
            ,t1.admin1
            ,t1.admin2
            ,t1.admin3
            ,t1.admin4
            ,t1.raw_address
            ,t1.region
            ,"{END_DATE}" grass_date  -- 使用结束日期作为分区日期
            ,t1.source
        from 
        (
            select /*+ REPARTITION(20) */
                *
            from map_poi.map_pipeline_after_preprocess_df
            where region = "{REGION}"
            and grass_date = "{LAST_FULL_PARTITION_DATE}"  -- 使用上一个全量分区的数据
            and unique_id is not null
        ) t1
        left join res t2
        on t1.unique_id = t2.unique_id
        and t1.source = t2.source
        where t2.unique_id is null
        '''
        
        spark.sql(merge_sql)
        
        # 统计每个数据源的全量表更新前后的数据量，并收集新增数据量
        source_new_counts = {}
        for source in SOURCES:
            # 计算该数据源所有日期的总新增数据量
            total_new_count = 0
            for date in SOURCE_DATE_LISTS[source]:
                before_count, after_count, new_count = count_new_records(source, date)
                total_new_count += new_count
            source_new_counts[source] = total_new_count
            print(f"{source} 总新增数据量: {total_new_count}")
        
        print(f"所有数据源合并完成")

        # 写入统计表，使用新增数据量而不是总数据量
        stats_data = [(source, new_count, REGION, END_DATE) for source, new_count in source_new_counts.items()]
        columns = ["source", "data_num", "region", "grass_date"]
        stats_df = spark.createDataFrame(stats_data, columns)
        stats_df.createOrReplaceTempView("stats")
        
        stat_sql = f'''
        insert overwrite table map_poi.app_pipeline_daily_increment_data_num_d partition(region,grass_date)
        select /*+ REPARTITION(1) */ 
            source
            ,data_num
            ,region
            ,grass_date
        from stats

        union all

        select /*+ REPARTITION(1) */
            source
            ,data_num
            ,region
            ,grass_date
        from map_poi.app_pipeline_daily_increment_data_num_d
        where region = "{REGION}" and grass_date = "{END_DATE}"
        and source not in ("user","google","spx_driver", "foody") -- 不处理已处理的数据源
        '''
        spark.sql(stat_sql)
        print("统计表写入完成")

        # 清理缓存
        for df in all_processed_dfs:
            df.unpersist()
        all_processed_df.unpersist()
    else:
        print("没有有效数据需要处理")

# 执行数据处理
process_data()
exit(0)
