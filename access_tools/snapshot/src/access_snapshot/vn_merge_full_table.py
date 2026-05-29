'''
Author: wei.hehw
Date: 2026-05-11 18:47:17
LastEditors: wei.hehw
LastEditTime: 2026-05-11 18:47:19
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
    获取 Kafka 数据的 HDFS 路径（仅用于 Google 数据源）
    """
    
    formatted_date = date
    base_path = f"hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region={REGION}/source={source}"
    return f"{base_path}/grass_date={formatted_date}"

def read_from_hive_table(source, date):
    """
    从 Hive 表读取数据（用于 user/spx_driver/foody_aggregate 数据源）
    通过 grass_date 限制取数时间，通过 source_name 确定数据源
    """
    return spark.sql(f"""
        select content_str
        from dev_map_poi.pipeline_ods_preprocess_vn
        where region = '{REGION}'
        and grass_date = '{date}'
        and source_name = '{source}'
    """)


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
        return spark.read.json(scontext.parallelize([r'''{"id": "200193510", "unique_id": "user_84cfb248ad6dcc34972a6a2a59fc0e63165ae23c56b4222ddc8cebc780469d3f", "userid": "6611479145", "address": "so 12/2 . Tổ Dân Phố Tân Thành 1", "state": "Thái Nguyên", "city": "Thành Phố Thái Nguyên", "district": "Phường Đồng Bẩm", "zipcode": "", "latitude": 21.61265754699707, "longitude": 105.8541030883789, "full_raw_address": "so 12/2 . Tổ Dân Phố Tân Thành 1,Thái Nguyên,Thành Phố Thái Nguyên,Phường Đồng Bẩm,VN", "algo_xy_source_name": "user", "algo_xy_modified_lat": 21.61265754699707, "algo_xy_modified_lon": 105.8541030883789, "algo_xy_loc_confidence": 18, "algo_xy_method": "original", "algo_xy_is_deleted": 0, "algo_xy_delete_reason": ""}'''])).schema
    elif source == 'google':
        return spark.read.json(scontext.parallelize([r'''{"ori_address_components":[{"types":"[street_number]","short_name":"05","long_name":"05"},{"types":"[route]","short_name":"Hòa Minh 17","long_name":"Hòa Minh 17"},{"types":"[administrative_area_level_2, political]","short_name":"Liên Chiểu","long_name":"Liên Chiểu"},{"types":"[administrative_area_level_1, political]","short_name":"Đà Nẵng","long_name":"Đà Nẵng"},{"types":"[country, political]","short_name":"VN","long_name":"Việt Nam"},{"types":"[postal_code]","short_name":"550000","long_name":"550000"}],"formatted_address":"05 Hòa Minh 17, Hoà Minh, Liên Chiểu, Đà Nẵng 550000, Việt Nam","full_raw_address":"05 Hòa Minh 17, Hoà Minh, Liên Chiểu, Đà Nẵng 550000, Việt Nam","geometry":{"location":{"lng":108.1623813,"lat":16.0790016},"viewport":{"southwest":null,"northeast":null},"location_type":null},"hash_key":"google_11e2b68c4de4a54611b213ecfecef293741aa55115f946c661ce1cecd62de1c1","latitude":16.0790016,"longitude":108.1623813,"place_id":"ChIJweRo6twYQjER6LT8HM_jtNI","types":["premise","street_address"],"address_components":[{"short_name":"05","long_name":"05","types":["street_number"]},{"short_name":"Hòa Minh 17","long_name":"Hòa Minh 17","types":["route"]},{"short_name":"Liên Chiểu","long_name":"Liên Chiểu","types":["administrative_area_level_2","political"]},{"short_name":"Đà Nẵng","long_name":"Đà Nẵng","types":["administrative_area_level_1","political"]},{"short_name":"VN","long_name":"Việt Nam","types":["country","political"]},{"short_name":"550000","long_name":"550000","types":["postal_code"]}]}'''])).schema
    elif source == 'spx_driver':
        return spark.read.json(scontext.parallelize([r'''{"id": "spx_30f9a1c13d84ca21e14e018f346bfafb6e4641e473cc16913c014a55c5af563c", "ori_id": "", "driver_id": "7221", "latitude": 10.410945, "longitude": 107.1954199, "order_id": "SPXVN061527380661", "buyer_id": "7992241110", "address": "Giao địa chỉ F02/01 ấp  Phước Lợi", "admin_division_1": "Bà Rịa - Vũng Tàu", "admin_division_2": "Huyện Long Điền", "admin_division_3": "Xã Phước Tỉnh", "zipcode": "666666", "source_id": "SPXVN061527380661", "source_version": "java.util.GregorianCalendar[time=?,areFieldsSet=false,areAllFieldsSet=false,lenient=true,zone=sun.util.calendar.ZoneInfo[id=\"Asia/Singapore\",offset=28800000,dstSavings=0,useDaylight=false,transitions=9,lastRule=null],firstDayOfWeek=1,minimalDaysInFirstWeek=1,ERA=?,YEAR=2026,MONTH=0,WEEK_OF_YEAR=?,WEEK_OF_MONTH=?,DAY_OF_MONTH=21,DAY_OF_YEAR=?,DAY_OF_WEEK=?,DAY_OF_WEEK_IN_MONTH=?,AM_PM=0,HOUR=0,HOUR_OF_DAY=0,MINUTE=0,SECOND=0,MILLISECOND=?,ZONE_OFFSET=?,DST_OFFSET=?]", "full_raw_address": "Giao địa chỉ F02/01 ấp  Phước Lợi,Bà Rịa - Vũng Tàu,Huyện Long Điền,Xã Phước Tỉnh,,VN", "hash_key": "spx_30f9a1c13d84ca21e14e018f346bfafb6e4641e473cc16913c014a55c5af563c", "grass_date": "java.util.GregorianCalendar[time=?,areFieldsSet=false,areAllFieldsSet=false,lenient=true,zone=sun.util.calendar.ZoneInfo[id=\"Asia/Singapore\",offset=28800000,dstSavings=0,useDaylight=false,transitions=9,lastRule=null],firstDayOfWeek=1,minimalDaysInFirstWeek=1,ERA=?,YEAR=2026,MONTH=0,WEEK_OF_YEAR=?,WEEK_OF_MONTH=?,DAY_OF_MONTH=21,DAY_OF_YEAR=?,DAY_OF_WEEK=?,DAY_OF_WEEK_IN_MONTH=?,AM_PM=0,HOUR=0,HOUR_OF_DAY=0,MINUTE=0,SECOND=0,MILLISECOND=?,ZONE_OFFSET=?,DST_OFFSET=?]", "algo_xy_source_name": "spx_driver", "algo_xy_modified_lat": 10.410945, "algo_xy_modified_lon": 107.1954199, "algo_xy_loc_confidence": 15, "algo_xy_method": "original", "algo_xy_is_deleted": 0, "algo_xy_delete_reason": ""}'''])).schema
    elif source == 'foody_aggregate':
        return spark.read.json(scontext.parallelize([r'''{"raw_address": "tầng trệt, curves - phòng tập 30 phút dành riêng cho nữ, 180 đ. nguyễn văn trỗi, phường 8, phú nhuận, thành phố hồ chí minh 700000, việt nam", "admin1": "hcm city", "admin2": "phu nhuan", "admin3": "", "complete_time": "1769218139", "lat": "10.799391", "lng": "106.6695211", "order_id": "1543915992", "source": "foody", "type": "buyer", "id": "foody_d78fd5531614471ba0c3654eb123362b", "full_raw_address": "tầng trệt, curves - phòng tập 30 phút dành riêng cho nữ, 180 đ. nguyễn văn trỗi, phường 8, phú nhuận, thành phố hồ chí minh 700000, việt nam,hcm city,phu nhuan,", "algo_xy_source_name": "foody_aggregate", "algo_xy_modified_lat": 10.799391, "algo_xy_modified_lon": 106.6695211, "algo_xy_loc_confidence": 62, "algo_xy_method": "original", "algo_xy_is_deleted": 0, "algo_xy_delete_reason": ""}'''])).schema
    else:
        raise ValueError(f"不支持的数据源: {source}")


def process_user_data(df):
    """
    处理用户数据
    """
    return df.select(
        F.col('unique_id').alias('unique_id'),
        F.col('content_str'),
        F.col('algo_xy_modified_lat').alias('latitude'),
        F.col('algo_xy_modified_lon').alias('longitude'),
        F.col('state').alias('admin1'),
        F.col('city').alias('admin2'),
        F.col('district').alias('admin3'),
        F.lit('').alias('admin4'),
        F.col('address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(TARGET_DATE).alias('grass_date'),
        F.lit('user').alias('source')
    )

def process_google_data(df):
    """
    处理 Google 数据
    """
    return df.select(
        F.col('hash_key').alias('unique_id'),
        F.col('content_str'),
        F.lit('').alias('latitude'),
        F.lit('').alias('longitude'),
        F.lit('').alias('admin1'),
        F.lit('').alias('admin2'),
        F.lit('').alias('admin3'),
        F.lit('').alias('admin4'),
        F.col('formatted_address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(TARGET_DATE).alias('grass_date'),
        F.lit('google').alias('source')
    )

def process_spx_data(df):
    """
    处理 SPX 数据
    """
    return df.select(F.col('hash_key').alias('unique_id'),
        F.col('content_str'),
        F.col('algo_xy_modified_lat').alias('latitude'),
        F.col('algo_xy_modified_lon').alias('longitude'),                 
        F.col('admin_division_1').alias('admin1'),
        F.col('admin_division_2').alias('admin2'),
        F.col('admin_division_3').alias('admin3'),
        F.lit('').alias('admin4'),
        F.col('address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(TARGET_DATE).alias('grass_date'),
        F.lit('spx_driver').alias('source')
    )

def process_foody_aggregate_data(df):
    """
    处理 foody_aggregate 数据
    """
    return df.select(
        F.col('id').alias('unique_id'),
        F.col('content_str'),
        F.col('algo_xy_modified_lat').alias('latitude'),
        F.col('algo_xy_modified_lon').alias('longitude'),
        F.col('admin1').alias('admin1'),
        F.col('admin2').alias('admin2'),
        F.col('admin3').alias('admin3'),
        F.lit('').alias('admin4'),
        F.col('raw_address').alias('raw_address'),
        F.lit(REGION).alias('region'),
        F.lit(TARGET_DATE).alias('grass_date'),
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

            try:
                # 根据数据源类型选择不同的读取方式
                if source == 'google':
                    # Google 数据源：从 Kafka 路径读取（保持不变）
                    kafka_data_path = get_kafka_data_path(source, current_date)
                    kafka_df = spark.read.parquet(kafka_data_path) \
                        .repartition(50) \
                        .withColumn('result', F.from_json(F.col('content_str'), get_schema(source))) \
                        .select(F.col('result.*'), F.col('content_str'))
                else:
                    # user/spx_driver/foody_aggregate 数据源：从 Hive 表读取
                    # 通过 grass_date 限制取数时间，通过 source_name 确定数据源
                    hive_df = read_from_hive_table(source, current_date)
                    kafka_df = hive_df \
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

