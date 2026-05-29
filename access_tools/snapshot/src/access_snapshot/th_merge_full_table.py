'''
Author: wei.hehw
Date: 2026-05-11 18:46:55
LastEditors: wei.hehw
LastEditTime: 2026-05-11 18:46:57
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
parser.add_argument('--target_date', type=str, required=True, help='目标分区日期，所有数据都写入这个分区，格式：YYYY-MM-DD')
parser.add_argument('--user_start_date', type=str, help='user数据源开始日期，格式：YYYY-MM-DD')
parser.add_argument('--user_end_date', type=str, help='user数据源结束日期，格式：YYYY-MM-DD')
parser.add_argument('--google_start_date', type=str, help='google数据源开始日期，格式：YYYY-MM-DD')
parser.add_argument('--google_end_date', type=str, help='google数据源结束日期，格式：YYYY-MM-DD')
parser.add_argument('--spx_start_date', type=str, help='spx_driver数据源开始日期，格式：YYYY-MM-DD')
parser.add_argument('--spx_end_date', type=str, help='spx_driver数据源结束日期，格式：YYYY-MM-DD')
parser.add_argument('--foody_start_date', type=str, help='foody_aggregate数据源开始日期，格式：YYYY-MM-DD')
parser.add_argument('--foody_end_date', type=str, help='foody_aggregate数据源结束日期，格式：YYYY-MM-DD')
args = parser.parse_args()
REGION = args.region
TARGET_DATE = args.target_date  # 目标分区日期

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
    'foody_aggregate': {
        'start_date': args.foody_start_date,
        'end_date': args.foody_end_date
    }
}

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

# 计算上一个全量分区日期（默认为目标日期的前一天）
LAST_FULL_PARTITION_DATE = (datetime.strptime(TARGET_DATE, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")

# 打印执行参数
print("params: ")
print("region: ", REGION)
print("target date: ", TARGET_DATE)
print("last full partition date: ", LAST_FULL_PARTITION_DATE)
print("sources and date ranges: ")
for source in SOURCES:
    print(f"{source}: {SOURCE_DATE_RANGES[source]['start_date']} to {SOURCE_DATE_RANGES[source]['end_date']}")

def get_kafka_data_path(source, date):
    """
    获取 Kafka 数据的 HDFS 路径
    """
    from datetime import datetime
    
    def convert_spx_driver_date(date_str):
        """转换 spx_driver 的日期格式"""
        if not isinstance(date_str, str):
            return date_str
        
        try:
            # 将 2025-08-01 格式转换为 20250801
            parsed_date = datetime.strptime(date_str, '%Y-%m-%d')
            return parsed_date.strftime('%Y%m%d')
        except ValueError:
            # 如果解析失败，返回原始字符串
            return date_str
    
    # 根据数据源处理日期格式
    if source == 'spx_driver':
        formatted_date = convert_spx_driver_date(date)
    else:
        # 其他数据源保持原格式
        formatted_date = date
    
    base_path = f"hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region={REGION}/source={source}"
    return f"{base_path}/grass_date={formatted_date}"


def count_source_data(df, source, date):
    """
    统计数据源的数据量
    """
    count = df.count()
    print(f"{source} 数据源 {date} 数据量: {count}")
    return count

def count_new_records(source):
    """
    统计全量表更新前后的新增数据量
    """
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
        and grass_date = '{TARGET_DATE}'
        and source = '{source}'
    """).collect()[0]['cnt']
    
    # 统计新增数据量
    new_count = spark.sql(f"""
        select count(1) as cnt
        from map_poi.map_pipeline_after_preprocess_df t1
        where region = '{REGION}'
        and grass_date = '{TARGET_DATE}'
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
    
    print(f"\n{source} {TARGET_DATE} 全量表统计信息:")
    print(f"更新前数据量: {before_count}")
    print(f"更新后数据量: {after_count}")
    print(f"新增数据量: {new_count}")
    
    return before_count, after_count, new_count

def get_schema(source):
    """
    根据数据源返回对应的 JSON schema
    """
    if source == 'user':
        return spark.read.json(scontext.parallelize([r'''{"id":"200026643","userid":"1059318412","address":"เลขที่ 134/1หมู่ที่ 2 ตำบล พรุดินนา, อำเภอคลองท่อม","state":"จังหวัดกระบี่","city":"อำเภอคลองท่อม","district":"","zipcode":"81120","unique_id":"1489345574","latitude":8.094701272045391,"longitude":99.2200437001884}'''])).schema
    elif source == 'google':
        return spark.read.json(scontext.parallelize([r'''{"address_components":[{"long_name":"138 ซ","short_name":"138 ซ","types":["subpremise"]},{"long_name":"7","short_name":"7","types":["street_number"]},{"long_name":"Phahon Yothin Road","short_name":"Phahon Yothin Road","types":["route"]},{"long_name":"Tambon Pak Nam Pho","short_name":"Tambon Pak Nam Pho","types":["political","sublocality","sublocality_level_1"]},{"long_name":"Amphoe Mueang Nakhon Sawan","short_name":"Amphoe Mueang Nakhon Sawan","types":["administrative_area_level_2","political"]},{"long_name":"Chang Wat Nakhon Sawan","short_name":"จ.นครสวรรค์","types":["administrative_area_level_1","political"]},{"long_name":"Thailand","short_name":"TH","types":["country","political"]},{"long_name":"60000","short_name":"60000","types":["postal_code"]}],"formatted_address":"138 ซ, 7 phahon yothin road, tambon pak nam pho, amphoe mueang nakhon sawan, chang wat nakhon sawan 60000, thailand","geometry":{"location":{"lat":15.6950725,"lng":100.1223609},"location_type":"RANGE_INTERPOLATED","viewport":{"northeast":{"lat":15.6964214802915,"lng":100.1237098802915},"southwest":{"lat":15.6937235197085,"lng":100.1210119197085}}},"types":["street_address","subpremise"],"region":"TH","has_thai":true,"place_id":"-1508575199_EnUxMzgg4LiLLCA3IFBoYWhvbiBZb3RoaW4gUm9hZCwgVGFtYm9uIFBhayBOYW0gUGhvLCBBbXBob2UgTXVlYW5nIE5ha2hvbiBTYXdhbiwgQ2hhbmcgV2F0IE5ha2hvbiBTYXdhbiA2MDAwMCwgVGhhaWxhbmQiPRo7CjASLgoUChIJh7eOC6lP4DARRHnqE_nHIM8QByoUChIJJ07MBY3V3jARL2_ZgaGNXu8SBzEzOCDguIs"}'''])).schema
    elif source == 'spx_driver':
        return spark.read.json(scontext.parallelize([r'''{"zipcode":"81000","admin_division_1":"จังหวัดกระบี่","admin_division_2":"อำเภอเมืองกระบี่","admin_division_3":"อำเภอเมืองกระบี่","address":"109 ม.8 ต.ทับปริก","latitude":8.1159008,"longitude":98.8975164,"source_id":"SPXTH030732371853","source_version":"20230402","buyer_id":"0","driver_id":19878,"order_id":"SPXTH030732371853","has_thai":true,"id":"SPXTH030732371853"}'''])).schema
    elif source == 'foody_aggregate':
        return spark.read.json(scontext.parallelize([r'''{"raw_address":"( วางตรงจุดส่งอาหาร ) คอนโด ลุมพินีวิลล์ สุขสวัสดิ์พระราม2 ( เขียนเลขห้อง 1/162 )","admin1":"จังหวัดกรุงเทพมหานคร","admin2":"เขตจอมทอง","admin3":"เขตจอมทอง","complete_time":"1728141253000","lat":"13.683896043076935","lng":"100.48822602507876","order_id":"2257293248934400781","source":"foody","type":"buyer","id":"foody_6656b7682d9441829cc7150f4be7cdc7","full_raw_address":"( วางตรงจุดส่งอาหาร ) คอนโด ลุมพินีวิลล์ สุขสวัสดิ์พระราม2 ( เขียนเลขห้อง 1/162 ),จังหวัดกรุงเทพมหานคร,เขตจอมทอง,เขตจอมทอง"}'''])).schema
    else:
        raise ValueError(f"不支持的数据源: {source}")


def process_user_data(df):
    """
    处理用户数据
    """
    return df.select(
        F.concat(F.col('unique_id'), F.lit("_"), F.col('userid')).alias('unique_id'),
        F.col('content_str'),
        F.col('latitude').alias('latitude'),
        F.col('longitude').alias('longitude'),
        F.col('state').alias('admin1'),
        F.col('city').alias('admin2'),
        F.col('district').alias('admin3'),
        F.lit('').alias('admin4'),
        F.col('address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(TARGET_DATE).alias('grass_date'),  # 使用目标日期
        F.lit('user').alias('source')
    )

def process_google_data(df):
    """
    处理 Google 数据
    """
    return df.select(
        F.col('place_id').alias('unique_id'),
        F.col('content_str'),
        F.lit('').alias('latitude'),
        F.lit('').alias('longitude'),
        F.lit('').alias('admin1'),
        F.lit('').alias('admin2'),
        F.lit('').alias('admin3'),
        F.lit('').alias('admin4'),
        F.col('formatted_address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(TARGET_DATE).alias('grass_date'),  # 使用目标日期
        F.lit('google').alias('source')
    )

def process_spx_data(df):
    """
    处理 SPX 数据
    """
    return df.select(
        F.col('id').alias('unique_id'),
        F.col('content_str'),
        F.col('latitude').alias('latitude'),
        F.col('longitude').alias('longitude'),
        F.col('admin_division_1').alias('admin1'),
        F.col('admin_division_2').alias('admin2'),
        F.col('admin_division_3').alias('admin3'),
        F.lit('').alias('admin4'),
        F.col('address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(TARGET_DATE).alias('grass_date'),  # 使用目标日期
        F.lit('spx_driver').alias('source')
    )

def process_foody_aggregate_data(df):
    """
    处理 foody_aggregate 数据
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
        F.lit(TARGET_DATE).alias('grass_date'),  # 使用目标日期
        F.lit('foody_aggregate').alias('source')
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
            print(f"处理 {current_date} 的数据，将写入到 {TARGET_DATE} 分区...")
            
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
                elif source == 'foody_aggregate':
                    processed_df = process_foody_aggregate_data(kafka_df)
                else:
                    raise ValueError(f"不支持的数据源: {source}")

                # 增加分区数并持久化
                processed_df = processed_df.repartition(50).persist(StorageLevel.MEMORY_AND_DISK)
                source_processed_dfs.append(processed_df)
                print(f"{source} {current_date} 数据处理完成，将写入 {TARGET_DATE} 分区")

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
            print(f"{source} 所有日期数据合并完成，将写入 {TARGET_DATE} 分区")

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
            ,"{TARGET_DATE}" grass_date  -- 使用目标日期作为分区日期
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
            ,"{TARGET_DATE}" grass_date  -- 使用目标日期作为分区日期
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
            count_new_records(source)  # 使用目标日期
        
        print(f"所有数据源合并完成，数据已写入 {TARGET_DATE} 分区")

        # 写入统计表
        stats_data = [(source, count, REGION, TARGET_DATE) for source, count in source_counts.items()]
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
        where region = "{REGION}" and grass_date = "{TARGET_DATE}"
        and source not in ("user","google","spx_driver", "foody_aggregate") -- 不处理已处理的数据源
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
