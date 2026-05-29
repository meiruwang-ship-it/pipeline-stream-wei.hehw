'''
Author: wei.hehw
Date: 2026-05-11 18:43:17
LastEditors: wei.hehw
LastEditTime: 2026-05-11 18:45:16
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
        return spark.read.json(scontext.parallelize([r'''{"id":"200090545","unique_id":"user_860aaf228d01864032444d83162c980a8187553452f10ea2ebb86f9b325a4d66","userid":"991802600","address":"(Travessa) Arthur bernades, 124, Decida da praia grande","state":"Rio de Janeiro","city":"Arraial do Cabo","district":"Praia Grande","town":"","zipcode":"28930000","latitude":-22.96967820040386,"longitude":-42.03096209093928,"full_raw_address":"(Travessa) Arthur bernades, 124, Decida da praia grande,Rio de Janeiro,Arraial do Cabo,Praia Grande,,BR"}'''])).schema
    elif source == 'google':
        return spark.read.json(scontext.parallelize([r'''{"formatted_address":"Av Niterói, 130 - 104 ou 105 - Medianeira, Porto Alegre - RS, 90880-270, Brazil","full_raw_address":"Av Niterói, 130 - 104 ou 105 - Medianeira, Porto Alegre - RS, 90880-270, Brazil","geometry":{"location":{"lng":-51.2114753,"lat":-30.0685527},"viewport":{"southwest":null,"northeast":null},"location_type":null},"hash_key":"google_9b6cfb46745d01c4a27c9b25cd0e9b19cfd72866f8141bc7819c54fda7de7f2b","latitude":-30.0685527,"longitude":-51.2114753,"ori_address_components":[{"types":"[subpremise]","short_name":"104 ou 105","long_name":"104 ou 105"},{"types":"[street_number]","short_name":"130","long_name":"130"},{"types":"[route]","short_name":"Av Niterói","long_name":"Avenida Niterói"},{"types":"[political, sublocality, sublocality_level_1]","short_name":"Medianeira","long_name":"Medianeira"},{"types":"[administrative_area_level_2, political]","short_name":"Porto Alegre","long_name":"Porto Alegre"},{"types":"[administrative_area_level_1, political]","short_name":"RS","long_name":"Rio Grande do Sul"},{"types":"[country, political]","short_name":"BR","long_name":"Brazil"},{"types":"[postal_code]","short_name":"90880-270","long_name":"90880-270"}],"place_id":"ElBBdiBOaXRlcsOzaSwgMTMwIC0gMTA0IG91IDEwNSAtIE1lZGlhbmVpcmEsIFBvcnRvIEFsZWdyZSAtIFJTLCA5MDg4MC0yNzAsIEJyYXppbCImGiQKFgoUChIJh3HfEXp4GZURCl_So9fxwRYSCjEwNCBvdSAxMDU","types":["subpremise"]}'''])).schema
    elif source == 'spx_driver':
        return spark.read.json(scontext.parallelize([r'''{"buyer_address":"2tv jose Joventino silva, 216, Casa","buyer_address_l1":"Pernambuco","buyer_address_l2":"Taquaritinga do Norte","buyer_address_l3":"Serrinha","buyer_address_l4":"","buyer_id":"0","lm_driver_id":"378065","latitude":"-7.9553655","longitude":"-36.1323093","lm_driver_pin_lat":"-7.9553655","lm_driver_pin_lng":"-36.1323093","order_id":"BR248643294627H","buyer_address_zipcode":"55790-000","grass_date":"java.util.GregorianCalendar[time=?,areFieldsSet=false,areAllFieldsSet=false,lenient=true,zone=sun.util.calendar.ZoneInfo[id=\"Asia/Singapore\",offset=28800000,dstSavings=0,useDaylight=false,transitions=9,lastRule=null],firstDayOfWeek=1,minimalDaysInFirstWeek=1,ERA=?,YEAR=2024,MONTH=11,WEEK_OF_YEAR=?,WEEK_OF_MONTH=?,DAY_OF_MONTH=18,DAY_OF_YEAR=?,DAY_OF_WEEK=?,DAY_OF_WEEK_IN_MONTH=?,AM_PM=0,HOUR=0,HOUR_OF_DAY=0,MINUTE=0,SECOND=0,MILLISECOND=?,ZONE_OFFSET=?,DST_OFFSET=?]","full_raw_address":"2tv jose Joventino silva, 216, Casa,Pernambuco,Taquaritinga do Norte,Serrinha,,BR","hash_key":"spx_07f8aa4b547b0966747a5c45131a6dd649080f09a615feba405d0c178489c3ee"}'''])).schema
    else:
        raise ValueError(f"不支持的数据源: {source}")


def process_user_data(df):
    """
    处理用户数据
    """
    return df.select(
        F.col('unique_id').alias('unique_id'),
        F.col('content_str').alias("content_str"),
        F.col('latitude').alias('latitude'),
        F.col('longitude').alias('longitude'),   
        F.col('state').alias('admin1'),
        F.col('city').alias('admin2'),
        F.col('district').alias('admin3'),
        F.lit('').alias('admin4'),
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
        F.col('content_str').alias("content_str"),
        F.col('latitude').alias('latitude'),
        F.col('longitude').alias('longitude'),                   
        F.lit('').alias('admin1'),
        F.lit('').alias('admin2'),
        F.lit('').alias('admin3'),
        F.lit('').alias('admin4'),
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
        F.col('hash_key').alias('unique_id'),
        F.col('content_str').alias("content_str"),
        F.col('latitude').alias('latitude'),
        F.col('longitude').alias('longitude'),   
        F.col('buyer_address_l1').alias('admin1'),
        F.col('buyer_address_l2').alias('admin2'),
        F.col('buyer_address_l3').alias('admin3'),
        F.col('buyer_address_l4').alias('admin4'),
        F.col('buyer_address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(GRASS_DATE).alias('grass_date'),
        F.lit('spx_driver').alias('source')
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
                else:
                    raise ValueError(f"不支持的数据源: {source}")

                # 增加分区数并持久化
                processed_df = processed_df.repartition(20).persist(StorageLevel.MEMORY_AND_DISK)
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
            source_all_df = source_all_df.repartition(50).persist(StorageLevel.MEMORY_AND_DISK)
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
        select /*+ REPARTITION(10) */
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
            select /*+ REPARTITION(10) */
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
        
        # 统计每个数据源的全量表更新前后的数据量
        for source in SOURCES:
            for date in SOURCE_DATE_LISTS[source]:
                count_new_records(source, date)
        
        print(f"所有数据源合并完成")

        # 写入统计表
        stats_data = [(source, count, REGION, END_DATE) for source, count in source_counts.items()]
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


