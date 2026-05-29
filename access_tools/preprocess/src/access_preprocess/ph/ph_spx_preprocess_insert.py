'''
Author: wei.hehw
Date: 2026-05-11 11:50:56
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:50:58
Description: 请填写简介
'''


from pyspark import StorageLevel
import uuid
import pyspark.sql.types as T
import pyspark.sql.functions as F
from pyspark.sql.functions import lit
from pyspark.sql import SparkSession
from pyspark import SparkConf, SparkContext
from pyspark.sql.functions import to_json,struct
import argparse


PP_SCHEMA = T.StructType([
    T.StructField('pp_id', T.StringType(), False),
    T.StructField('is_deleted', T.BooleanType(), True),
    T.StructField('place_type', T.IntegerType(), False),
    T.StructField('extra_info', T.MapType(T.StringType(), T.StringType()), True),
    T.StructField('common_info', T.StructType([
        T.StructField('confidence', T.IntegerType(), True),
        T.StructField('copyright', T.BooleanType(), True),
        T.StructField('source_name', T.StringType(), True),
        T.StructField('source_version', T.StringType(), True)
    ]), True),
    T.StructField('poi_info', T.StructType([
        T.StructField('name_info', T.StructType([
            T.StructField('name', T.MapType(T.StringType(), T.StringType()), True),
            T.StructField('alias_name', T.ArrayType(T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('lang_code', T.StringType(), True)
            ])), True)
        ]), True),
        T.StructField('category', T.StructType([
            T.StructField('value', T.StringType(), True),
            T.StructField('code', T.StringType(), True)
        ]), True),
    ]), True),
    T.StructField('address_info', T.StructType([
        T.StructField('formatted_address', T.MapType(T.StringType(), T.StringType()), True),
        T.StructField('partial_formatted_address', T.MapType(T.StringType(), T.StringType()), True),
        T.StructField('alias_formatted_address', T.ArrayType(T.StructType([
            T.StructField('value', T.StringType(), True),
            T.StructField('lang_code', T.StringType(), True)
        ])), True),
        T.StructField('address_component', T.StructType([
            T.StructField('area_info', T.MapType(T.StringType(), T.MapType(T.StringType(), T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('lang_code', T.StringType(), True),
                T.StructField('area_number', T.StringType(), True),
                T.StructField('tag', T.StringType(), True)
            ])), True), True),
            T.StructField('street_info', T.MapType(T.StringType(), T.MapType(T.StringType(), T.StructType([
                T.StructField('value', T.StringType(), True),
                T.StructField('lang_code', T.StringType(), True),
                T.StructField('street_number', T.StringType(), True),
                T.StructField('tag', T.StringType(), True),
                T.StructField('street_name', T.StringType(), True)
            ])), True), True),
            T.StructField('building_number', T.StringType(), True),
            T.StructField('house_number', T.StringType(), True),
            T.StructField('floor_number', T.StringType(), True),
            T.StructField('room_number', T.StringType(), True),
            T.StructField('others', T.MapType(T.StringType(), T.StringType()), True),
        ]), True),
        T.StructField('raw_address', T.ArrayType(T.StructType([
            T.StructField('value', T.StringType(), True),
            T.StructField('lang_code', T.StringType(), True)
        ])), True)
    ]), True),
    T.StructField('admin_info', T.StructType([
        T.StructField('zipcode', T.ArrayType(T.StringType(), True), True),
        T.StructField('admin_division', T.StructType([
            T.StructField('region', T.StringType(), False),
            T.StructField('admin_division_1', T.StructType([
                T.StructField('value', T.StringType(), True)
            ]), True),
            T.StructField('admin_division_2', T.StructType([
                T.StructField('value', T.StringType(), True)
            ]), True),
            T.StructField('admin_division_3', T.StructType([
                T.StructField('value', T.StringType(), True)
            ]), True),
            T.StructField('admin_division_4', T.StructType([
                T.StructField('value', T.StringType(), True)
            ]), True),
            T.StructField('admin_division_5', T.StructType([
                T.StructField('value', T.StringType(), True)
            ]), True),
            T.StructField('admin_division_6', T.StructType([
                T.StructField('value', T.StringType(), True)
            ]), True),
            T.StructField('admin_division_7', T.StructType([
                T.StructField('value', T.StringType(), True)
            ]), True),
            T.StructField('admin_division_8', T.StructType([
                T.StructField('value', T.StringType(), True)
            ]), True)
        ]), True),
    ]), True),
    T.StructField('location_info', T.StructType([
        T.StructField('center', T.StructType([
            T.StructField('confidence', T.IntegerType(), True),
            T.StructField('lat', T.DoubleType(), True),
            T.StructField('lon', T.DoubleType(), True)
        ]), True),
        T.StructField('geometry', T.StringType(), True)
    ]), True),
    T.StructField('debug_info', T.StructType([
        T.StructField('trace_id', T.ArrayType(T.StringType()), True),
        T.StructField('health_check', T.ArrayType(T.StringType()), True),
        T.StructField('ctime', T.LongType(), True),
        T.StructField('mtime', T.LongType(), True),
        T.StructField('message_type', T.StringType(), True),
        T.StructField('version', T.StringType(), True)
    ]), True)
])

@F.udf(returnType=T.StringType())
def get_id():
    return uuid.uuid4().hex

def is_null(value: str) -> bool:
    none_str = ['None', 'null', 'NULL', 'NaN', 'nan', '']
    if (not value) or (value != value) or (value in none_str) or (value.strip() == ''):
        return True
    return False


def not_null(value: str) -> bool:
    return not is_null(value)


def split_address(x_, source):
    x = x_.asDict(recursive=True)
    x['order_id'] = str(x['order_id']) if x['order_id'] else ''
    x['complete_time'] = str(x['complete_time']) if x['complete_time'] else ''
    dic1 = {
        'order_id': x['order_id'],
        'raw_address': x['seller_address'] if x['seller_address'] else '',
        'raw_ad1': x['seller_address_l1'] if x['seller_address_l1'] else '',
        'raw_ad2': x['seller_address_l2'] if x['seller_address_l2'] else '',
        'raw_ad3': x['seller_address_l3'] if x['seller_address_l3'] else '',
        'raw_ad4': x['seller_address_l4'] if x['seller_address_l4'] else '',
        'full_raw_address': (x['seller_address'] if x['seller_address'] else '') + ',' \
                            + (x['seller_address_l1'] if x['seller_address_l1'] else '') + ',' \
                            + (x['seller_address_l2'] if x['seller_address_l2'] else '') + ',' \
                            + (x['seller_address_l3'] if x['seller_address_l3'] else '') + ',' \
                            + (x['seller_address_l4'] if x['seller_address_l4'] else '') + ',' \
                            + REGION,
        'zipcode': x['szipcode'] if x['szipcode'] else '',
        'addr': x['saddr'] if not_null(x['saddr']) else '',
        'ad1': x['sad1'] if x['sad1'] else '',
        'ad2': x['sad2'] if x['sad2'] else '',
        'ad3': x['sad3'] if x['sad3'] else '',
        'ad4': x['sad4'] if x['sad4'] else '',
        'lat': str(x['slat']) if x['slat'] else '',
        'lng': str(x['slng']) if x['slng'] else '',
        'source': source,
        'type': 'seller',
        'complete_time': x['complete_time']
    }
    if not dic1['lat']:
        dic1 = None

    dic2 = {
        'order_id': x['order_id'],
        'raw_address': x['buyer_address'] if x['buyer_address'] else '',
        'raw_ad1': x['buyer_address_l1'] if x['buyer_address_l1'] else '',
        'raw_ad2': x['buyer_address_l2'] if x['buyer_address_l2'] else '',
        'raw_ad3': x['buyer_address_l3'] if x['buyer_address_l3'] else '',
        'raw_ad4': x['buyer_address_l4'] if x['buyer_address_l4'] else '',
        'full_raw_address' : (x['buyer_address'] if x['buyer_address'] else '') + ',' \
                           + (x['buyer_address_l1'] if x['buyer_address_l1'] else '') + ',' \
                           + (x['buyer_address_l2'] if x['buyer_address_l2'] else '') + ',' \
                           + (x['buyer_address_l3'] if x['buyer_address_l3'] else '') + ',' \
                           + (x['buyer_address_l4'] if x['buyer_address_l4'] else '') + ',' \
                           + REGION,
        'zipcode': x['szipcode'] if x['szipcode'] else '',
        'addr': x['baddr'] if not_null(x['baddr']) else '',
        'ad1': x['bad1'] if x['bad1'] else '',
        'ad2': x['bad2'] if x['bad2'] else '',
        'ad3': x['bad3'] if x['bad3'] else '',
        'ad4': x['bad4'] if x['bad4'] else '',
        'lat': str(x['blat']) if x['blat'] else '',
        'lng': str(x['blng']) if x['blng'] else '',
        'source': source,
        'type': 'buyer',
        'complete_time': x['complete_time']
    }
    if not dic2['lat']:
        dic2 = None
    return [dic1, dic2]



@F.udf(returnType=T.StringType())
def get_id():
    return uuid.uuid4().hex


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--region', type=str, required=False, help='region', default="ID")
    parser.add_argument('--grass_date', type=str, required=False, help='instance excute date', default="1970-12-32")
    parser.add_argument('--source', type=str, required=False, help='source', default="")
    args, unknown = parser.parse_known_args()
    GRASS_DATE = args.grass_date
    REGION = args.region
    SOURCE = args.source
    print("GRASS_DATE", GRASS_DATE)
    print("REGION", REGION)
    print("SOURCE", SOURCE)

    sc: SparkConf = SparkConf()
    scontext: SparkContext = SparkContext.getOrCreate()
    spark: SparkSession = SparkSession.builder.config(conf=sc).enableHiveSupport().getOrCreate()

    pp_date = spark.sql('''
    select region,MAX(grass_date) as grass_date
    from map_poi.app_pipeline_parse_map_poi__pp_layer_d
    where region = 'PH'
    group by region
    ''').collect()[0]['grass_date']

    pp_sql = f"""
        select 
            lower(trim(admin_info.admin_division.admin_division_1.value)) as ad1,
            lower(trim(admin_info.admin_division.admin_division_2.value)) as ad2,
            lower(trim(admin_info.admin_division.admin_division_3.value)) as ad3,
            lower(trim(admin_info.admin_division.admin_division_4.value)) as ad4,
            lower(trim(address_info.raw_address[0].value)) as addr,
            pp_id
        from map_poi.app_pipeline_parse_map_poi__pp_layer_d
        where grass_date = '{pp_date}' 
        and region = '{REGION}'
    """
    pp_df = spark.sql(pp_sql) \
        .dropDuplicates(['addr', 'ad1', 'ad2', 'ad3', 'ad4']) \
        .persist(StorageLevel.MEMORY_AND_DISK)

    spx_sql = f'''
    select  order_id
            ,lm_delivered_time as complete_time
            ,seller_address
            ,seller_address_l1
            ,seller_address_l2
            ,seller_address_l3
            ,seller_address_l4
            ,lower(trim(seller_address)) as saddr
            ,lower(trim(seller_address_l1)) as sad1
            ,lower(trim(seller_address_l2)) as sad2
            ,lower(trim(seller_address_l3)) as sad3
            ,lower(trim(seller_address_l4)) as sad4
            ,seller_address_zipcode as szipcode
            ,fm_station_lat as slat
            ,fm_station_lng as slng
            ,buyer_address
            ,buyer_address_l1
            ,buyer_address_l2
            ,buyer_address_l3
            ,buyer_address_l4
            ,lower(trim(buyer_address)) as baddr
            ,lower(trim(buyer_address_l1)) as bad1
            ,lower(trim(buyer_address_l2)) as bad2
            ,lower(trim(buyer_address_l3)) as bad3
            ,lower(trim(buyer_address_l4)) as bad4
            ,buyer_address_zipcode as bzipcode
            ,lm_driver_pin_lat as blat
            ,lm_driver_pin_lng as blng
    from    spx_mart.dwd_spx_spsso_order_tracking_info_for_map_di_ph
    where   tz_type = 'local'
    and grass_region = 'ph'
    and grass_date <= '{GRASS_DATE}'
    and
    (seller_address is not null
      or    buyer_address is not null)
    ;
    '''

    spx_df = spark \
        .sql(spx_sql) \
        .rdd \
        .flatMap(lambda x: split_address(x, 'spx_driver')) \
        .filter(lambda x: (not not x) and (not not x['addr'])) \
        .toDF() \
        .dropDuplicates(['addr', 'ad1', 'ad2', 'ad3', 'ad4'])

    unique_df = spx_df \
        .join(pp_df, on=['addr', 'ad1', 'ad2', 'ad3', 'ad4'], how='left') \
        .filter(F.col('pp_id').isNull()) \
        .filter(F.col('addr').isNotNull()) \
        .withColumnRenamed('raw_ad1', 'admin1') \
        .withColumnRenamed('raw_ad2', 'admin2') \
        .withColumnRenamed('raw_ad3', 'admin3') \
        .withColumnRenamed('raw_ad4', 'admin4') \
        .withColumnRenamed('raw_address', 'raw_address') \
        .persist(StorageLevel.MEMORY_AND_DISK)

    out_df = unique_df.withColumn('id', get_id())
    res_df = out_df.withColumn('content_str',to_json(struct(out_df.columns))).selectExpr('content_str','full_raw_address')

    history_df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=spx_driver')\
        .select('full_raw_address')\
        .withColumnRenamed('full_raw_address', 'full_raw_address_his')

    save_df = res_df.join(history_df, (res_df.full_raw_address == history_df.full_raw_address_his), 'left') \
        .filter('full_raw_address_his is null') \
        .select(res_df.columns).withColumn("region",lit(REGION)).withColumn("source",lit(SOURCE)).withColumn("grass_date",lit(GRASS_DATE))

    print("处理后数据量：", save_df.count())
    save_df.coalesce(1).write.mode("append").partitionBy("region", "source", "grass_date").save(
        "hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")















