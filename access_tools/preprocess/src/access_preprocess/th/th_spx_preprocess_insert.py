'''
Author: wei.hehw
Date: 2026-05-11 15:29:02
LastEditors: wei.hehw
LastEditTime: 2026-05-11 15:29:17
Description: 请填写简介
'''
import json
from copy import deepcopy
import pyspark.sql.types as T
import pyspark.sql.functions as F
import re
from datetime import datetime, timedelta
from pyspark import SparkConf,SparkContext
from pyspark.sql import SparkSession
import argparse
global FORTY_DAYS_AGO

conf = SparkConf() \
    .setAppName("MyApp1") \
    .set('spark.yarn.dist.archives', 'hdfs://R2/projects/map_poi/hdfs/dev/junqi.ge/gjq_py36.tar.gz#environment') \
    .set('spark.yarn.priority','1')\
    .set('spark.pyspark.python', './environment/bin/python') \
    .set('spark.yarn.queue', 'map-dev') \
    .set('spark.executor.cores', '2') \
    .set('spark.executor.memory', "10g") \
    .set('spark.dynamicAllocation.enabled', 'true') \
    .set("spark.dynamicAllocation.initialExecutors", '250') \
    .set("spark.dynamicAllocation.minExecutors", '200') \
    .set("spark.dynamicAllocation.maxExecutors", '300')\
    .set("spark.default.parallelism","3600") \

spark = SparkSession \
                .builder \
                .config(conf=conf) \
                .enableHiveSupport() \
                .getOrCreate()
sc = spark.sparkContext

#spark = SparkSession.builder.appName('parse_index_hbase2hive').enableHiveSupport().getOrCreate()

# sc.addFile('hdfs://R2/projects/map_poi/hdfs/dev/wei.hehw/lid.176.bin')
# def classify_address_thai_mp(address_col):
#     def _classifier(iter):
#         from pyspark.sql import Row
#         import fasttext
#         fmodel = fasttext.load_model('lid.176.bin')
#         thresh_hold_th = 0.83
        
#         for item in iter:
#             record = item.asDict()
#             text = record[address_col] 
#             text = text.replace("\n"," ")
#             label, score = fmodel.predict(text)
#             prediction = False
#             if label[0] == '__label__th' and score >= thresh_hold_th:
#                 prediction = True
#             record['is_thai'] = prediction
#             yield record
#     return _classifier

# 判断字符串包含泰语字符，包含返回True，否则返回False
def contains_thai(text):
    thai_pattern = "[\u0E00-\u0E7F]"
    match = re.search(thai_pattern, text)
    return match is not None

# # 获取今天的日期
# today = datetime.today()
# # 计算40天前的日期
# forty_days_ago = today - timedelta(days=40)
# # 将日期格式化为 'yyyymmdd' 的形式
# FORTY_DAYS_AGO = forty_days_ago.strftime('%Y%m%d')
parser = argparse.ArgumentParser()
parser.add_argument('--forty_days_ago', type=str, required=True, help='instance excute date')
parser.add_argument('--forty_seven_days_ago', type=str, required=True, help='instance excute date')
args = parser.parse_args()
FORTY_DAYS_AGO = args.forty_days_ago
FORTY_SEVEN_DAYS_AGO = args.forty_seven_days_ago
print(FORTY_DAYS_AGO)

################ 1.读数据 #################################
SQL = f'''
    select *
    from map_poi.dwd_spx_delivery_order_lm_di 
    where region = "th" 
    and grass_date<="{FORTY_DAYS_AGO}"
    and grass_date>="{FORTY_SEVEN_DAYS_AGO}";
    '''
insert_spx = spark.sql(SQL)

######################2.获取指定字段 #####################
spxDFIn = insert_spx.withColumn('ods_id',F.col('order_id'))
spx = spxDFIn.select(['buyer_address_zipcode','buyer_address_l1','buyer_address_l2','buyer_address_l3','buyer_address','lm_driver_pin_lat','lm_driver_pin_lng','ods_id','grass_date','buyer_id','lm_driver_id','order_id'])

######################3.筛选泰语数据 #########################
# SCHEMA = T.StructType(spx.schema.fields + [T.StructField('is_thai', T.BooleanType(), True)])
# spx = spx.rdd.mapPartitions(classify_address_thai_mp('buyer_address')).toDF(schema=SCHEMA)
# spx = spx.filter("is_thai = true")
# spx = spx.drop("is_thai")
from pyspark.sql.functions import udf
from pyspark.sql.types import BooleanType
contains_thai_udf = udf(contains_thai, BooleanType())
spx = spx.withColumn("has_thai", contains_thai_udf(spx["buyer_address"]))
spx = spx.filter(F.col('has_thai')=='true')

#################### 4.处理成标准字段名 ######################
mapping = dict(zip(['buyer_address_zipcode','buyer_address_l1','buyer_address_l2','buyer_address_l3','buyer_address','lm_driver_pin_lat','lm_driver_pin_lng','ods_id','grass_date','buyer_id','lm_driver_id','order_id'], 
                   ['zipcode', 'admin_division_1', 'admin_division_2', 'admin_division_3','address', 'latitude', 'longitude', 'source_id','source_version','buyer_id','driver_id','order_id']))
spx = spx.select([F.col(c).alias(mapping.get(c, c)) for c in spx.columns])

################### 5.按照admin1+admin2+address去重#############
from pyspark.sql.window import Window
partitionWindow = Window.partitionBy(F.col("admin_division_1"),F.col("admin_division_2"),F.col("address")).orderBy(F.col("latitude").desc_nulls_last())
spx = spx.withColumn('row_num', F.row_number().over(partitionWindow)).filter("row_num = 1").drop("row_num")

################### 6.指定唯一键 ###########################
spx = spx.withColumn("id",F.col('order_id'))

################ 7.读历史数据 ##############################
spx_his = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=spx_driver')
JSON = '{\"zipcode\":\"81170\",\"admin_division_1\":\"จังหวัดกระบี่\",\"admin_division_2\":\"อำเภอคลองท่อม\",\"admin_division_3\":\"อำเภอคลองท่อม\",\"address\":\"ตำบลทรายขาว หมู่ 4  บ่าวเลขที่ 99/3\",\"source_id\":\"SPXTH02195970530A\",\"source_version\":\"20221107\",\"buyer_id\":\"0\",\"driver_id\":13720,\"order_id\":\"SPXTH02195970530A\",\"id\":\"SPXTH02195970530A\"}'
DF = spark.read.json(sc.parallelize([JSON]))
spx_his = spx_his.withColumn('content_str',F.from_json(F.col('content_str'),DF.schema))
spx_his = spx_his.withColumn('admin_division_1_his',F.col('content_str.admin_division_1'))\
    .withColumn('admin_division_2_his',F.col('content_str.admin_division_2'))\
    .withColumn('address_his',F.col('content_str.address'))

############### 8.增量与历史join取admin12+address不重复的数据 ############3
insert_df = spx.join(spx_his, (spx.admin_division_1 == spx_his.admin_division_1_his)&(spx.admin_division_2 == spx_his.admin_division_2_his)&(spx.address == spx_his.address_his), 'left')\
    .filter('address_his is null')\
    .select(spx.columns)

#################### 9.写入hdfs ##########################
save_df = insert_df.select(F.to_json(F.struct(insert_df.columns)).alias("content_str"),
                    F.lit("spx_driver").alias("source"),
                    F.lit("TH").alias("region"),
                    F.lit(FORTY_DAYS_AGO).alias('grass_date'))
save_df.coalesce(1).write.mode("append").partitionBy("region","source","grass_date").save("hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")
