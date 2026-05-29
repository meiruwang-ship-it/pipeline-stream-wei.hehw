'''
Author: wei.hehw
Date: 2026-05-11 15:33:39
LastEditors: wei.hehw
LastEditTime: 2026-05-11 15:33:41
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
            ,lower(trim(store_address)) as saddr
            ,lower(trim(store_admin_L1)) as sad1
            ,lower(trim(store_admin_L2)) as sad2
            ,lower(trim(store_admin_L3)) as sad3
            ,null as szipcode
            ,store_latitude as slat
            ,store_longitude as slng
            ,lower(trim(delivery_address)) as baddr
            ,lower(trim(delivery_admin_L1)) as bad1
            ,lower(trim(delivery_admin_L2)) as bad2
            ,lower(trim(delivery_admin_L3)) as bad3
            ,null as bzipcode
            ,delivery_latitude as blat
            ,delivery_longitude as blng
            ,complete_time
    from    shopeefood.shopeefood_mart_adm_application_vn_map_assignment_deliver_delivery_da
    where   dt = '{GRASS_DATE}'
    and  ( store_address is not null or delivery_address is not null)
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

    JSON = r'''{"admin1":"จังหวัดเชียงใหม่","admin2":"อำเภอเมืองเชียงใหม่","admin3":"อำเภอเมืองเชียงใหม่","cluster_ratio":"0.875","complete_time":"1676184031586","id":"bcc49ef451704a24b3c2636f6800a58f","lat":"18.846552668224287","lng":"98.98876604827","order_id":"1406033206777344971","raw_address":"rxwq+hh2 ตำบล สันผีเสื้อ อำเภอเมืองเชียงใหม่ เชียงใหม่ 50300 ประเทศไทย","total_size":"2","zipcode":"","source":"foody_aggregate"}'''
    DF = spark.read.json(scontext.parallelize([JSON]))
    history_df = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN/source=foody_aggregate')\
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

