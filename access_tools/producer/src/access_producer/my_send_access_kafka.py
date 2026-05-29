'''
Author: wei.hehw
Date: 2026-05-11 11:28:49
LastEditors: wei.hehw
LastEditTime: 2026-05-11 11:28:51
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
from pyspark.sql.functions import concat, col, lit
import json
from copy import deepcopy
import re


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
        'addr': x['saddr'] if not_null(x['saddr']) else '',
        'ad1': x['sad1'] if x['sad1'] else '',
        'ad2': x['sad2'] if x['sad2'] else '',
        'ad3': x['sad3'] if x['sad3'] else '',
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
        'addr': x['baddr'] if not_null(x['baddr']) else '',
        'ad1': x['bad1'] if x['bad1'] else '',
        'ad2': x['bad2'] if x['bad2'] else '',
        'ad3': x['bad3'] if x['bad3'] else '',
        'lat': str(x['blat']) if x['blat'] else '',
        'lng': str(x['blng']) if x['blng'] else '',
        'source': source,
        'type': 'buyer',
        'complete_time': x['complete_time']
    }
    if not dic2['lat']:
        dic2 = None
    return [dic1, dic2]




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

    pp_date = spark.sql(f'''
    select region,MAX(grass_date) as grass_date
    from map_poi.app_pipeline_parse_map_poi__pp_layer_d
    where region = '{REGION}'
    group by region
    ''').collect()[0]['grass_date']

    pp_sql = f"""
        select 
            lower(trim(admin_info.admin_division.admin_division_1.value)) as ad1,
            lower(trim(admin_info.admin_division.admin_division_2.value)) as ad2,
            lower(trim(admin_info.admin_division.admin_division_3.value)) as ad3,
            lower(trim(address_info.raw_address[0].value)) as addr,
            pp_id
        from map_poi.app_pipeline_parse_map_poi__pp_layer_d
        where grass_date = '{pp_date}' 
        and region = '{REGION}'
    """
    pp_df = spark.sql(pp_sql) \
        .dropDuplicates(['addr', 'ad1', 'ad2', 'ad3']) \
        .persist(StorageLevel.MEMORY_AND_DISK)

    foody_sql = f'''
    select  order_id
        ,complete_time
        ,lower(trim(store_address)) as saddr
        ,lower(trim(store_state)) as sad1
        ,lower(trim(store_city)) as sad2
        ,lower(trim(store_district)) as sad3
        ,null as szipcode
        ,store_latitude as slat
        ,store_longitude as slng
        ,lower(trim(delivery_address)) as baddr
        ,lower(trim(delivery_state)) as bad1
        ,lower(trim(delivery_city)) as bad2
        ,lower(trim(delivery_district)) as bad3
        ,null as bzipcode
        ,complete_latitude as blat
        ,complete_longitude as blng
    from map_poi.ods_foody_map_assignment_deliver_delivery_df
    where dt = date_format(to_date('{GRASS_DATE}'),'yyyyMMdd')
        and grass_region = '{REGION}'
        and ( store_address is not null or delivery_address is not null)
    ;
    '''
    foody_df = spark \
        .sql(foody_sql) \
        .rdd \
        .flatMap(lambda x : split_address(x, 'foody')) \
        .filter(lambda x : (not not x) and (not not x['addr'])) \
        .toDF() \
        .dropDuplicates(['addr', 'ad1', 'ad2', 'ad3'])

    unique_df = foody_df \
    .join(pp_df, on=['addr', 'ad1', 'ad2', 'ad3'], how='left') \
    .filter(F.col('pp_id').isNull()) \
    .filter(F.col('addr').isNotNull()) \
    .withColumnRenamed('ad1', 'admin1') \
    .withColumnRenamed('ad2', 'admin2') \
    .withColumnRenamed('ad3', 'admin3') \
    .withColumnRenamed('addr', 'raw_address') \
    .persist(StorageLevel.MEMORY_AND_DISK)

    out_df = unique_df\
        .filter((F.col('lat') != '') & (F.col('lng') != ''))\
        .withColumn('id', concat(lit('foody_'),get_id()))\
        .withColumn('full_raw_address',  concat(col('raw_address'), lit(','), col('admin1'), lit(','), col('admin2'), lit(','), col('admin3')))

    JSON = r'''{"raw_address":"( koi hotel & residence ) jalan mahendradatta no.107 padangsambian, kec denpasar barat(room 302)","admin1":"bali","admin2":"kota denpasar","admin3":"denpasar barat","complete_time":"1724048032331","lat":"-8.67658395","lng":"115.19117099","order_id":"2190250039821824580","source":"foody","type":"buyer","id":"foody_2286bd6c6a6742cca9f553920bc919bc","full_raw_address":"( koi hotel & residence ) jalan mahendradatta no.107 padangsambian, kec denpasar barat(room 302),bali,kota denpasar,denpasar barat"}'''
    DF = spark.read.json(scontext.parallelize([JSON]))
    history_df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=ID/source=foody')\
        .withColumn('result',F.from_json(F.col('content_str'),DF.schema)).select(F.col('result.*'))\
        .withColumn('full_raw_address_his',  concat(col('raw_address'), lit(','), col('admin1'), lit(','), col('admin2'), lit(','), col('admin3')))\
        .select('full_raw_address_his')

    res_df = out_df.join(history_df, (out_df.full_raw_address == history_df.full_raw_address_his), 'left') \
        .filter('full_raw_address_his is null')\
        .select(out_df.columns)\
        .select(F.to_json(F.struct(out_df.columns)).alias("content_str"),
                        F.lit(SOURCE).alias('source'),
                        F.lit(REGION).alias("region"),
                        F.lit(GRASS_DATE).alias('grass_date'),
                        F.col('full_raw_address'))
    print("去重后数据量：", res_df.count())

    #################### 7.写入hdfs ##########################
    res_df.coalesce(1).write.mode("append").partitionBy("region","source","grass_date").save("hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")















