'''
Author: wei.hehw
Date: 2026-05-11 15:29:41
LastEditors: wei.hehw
LastEditTime: 2026-05-11 15:29:43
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
global LAST_DAY_OF_PREV_MONTH
from pyspark.sql.functions import concat, lit, hash, concat_ws, col
from pyspark.sql.types import StringType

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

# 判断字符串包含泰语字符，包含返回True，否则返回False
def contains_thai(text):
    thai_pattern = "[\u0E00-\u0E7F]"
    match = re.search(thai_pattern, text)
    return match is not None

from datetime import date, timedelta

# today = date.today()
# first_day_of_this_month = date(today.year, today.month, 1)
# LAST_DAY_OF_PREV_MONTH = first_day_of_this_month - timedelta(days=1)
# print(LAST_DAY_OF_PREV_MONTH)

parser = argparse.ArgumentParser()
parser.add_argument('--grass_date', type=str, required=True, help='instance excute date')
args = parser.parse_args()
YESTERDAY = args.grass_date
print(YESTERDAY)

GRASS_DATE = YESTERDAY

# parser = argparse.ArgumentParser()
# parser.add_argument('--grass_date', type=str, required=True, help='instance excute date')
# args = parser.parse_args()
# GRASS_DATE = args.grass_date
# print(GRASS_DATE)


######################### 1.读数据 #########################################
INPUT_INFORMATION_SQL = f'''
select *
from map_poi.ods_user_address_dim_tab_df_v3
where grass_date='{YESTERDAY}' and region='TH';'''
user_df2 = spark.sql(INPUT_INFORMATION_SQL)
user_df2 = user_df2.select(F.col('id').cast(T.StringType()),F.col('userid').cast(T.StringType()),F.col('address'),F.col('_decoded_extinfo'),F.col('state'),F.col('city'),F.col('district'),F.col('zipcode'))

######################## 2.解析经纬度 #######################################
# from pyspark.sql.functions import col, when
# newJson2 = '{\n  "geoinfo": "{\\"region\\":{\\"latitude\\":13.928776,\\"longitude\\":100.648201},\\"user_verified\\":true,\\"user_adjusted\\":false,\\"geoinfo_confirm\\":false}",\n  "label": "label_address_label_home",\n  "address_instruction": "",\n  "client_id": 10,\n  "label_id": 2,\n  "geocache": {\n    "latitude": 13.9304945,\n    "longitude": 100.6480328,\n    "source": 1,\n    "location_confidence": true,\n    "location_type": 4\n  },\n  "is_invalid": false,\n  "validation_rule_version": 1\n}'
# df2 = spark.read.json(sc.parallelize([newJson2]))
# newJson3 = '{\"region\":{\"latitude\":8.155742,\"longitude\":99.698221},\"user_verified\":true,\"user_adjusted\":true,\"geoinfo_confirm\":true}'
# df3 = spark.read.json(sc.parallelize([newJson3]))

# userDF2 = user_df2.withColumn('extinfo',F.from_json(F.col('_decoded_extinfo'),df2.schema))
# userDF2 = userDF2.withColumn('geoinfo',F.from_json(F.col('extinfo.geoinfo'),df3.schema))
# # userDF2 = userDF2\
# #     .withColumn('latitude_old',F.col('geoinfo.region.latitude'))\
# #     .withColumn('longitude_old',F.col('geoinfo.region.longitude'))\
# userDF2 = userDF2\
#     .withColumn('latitude', when(F.col('geoinfo.region.latitude').isNotNull(),F.col('geoinfo.region.latitude')).otherwise(F.col('extinfo.geocache.latitude')))\
#     .withColumn('longitude', when(F.col('geoinfo.region.longitude').isNotNull(),F.col('geoinfo.region.longitude')).otherwise(F.col('extinfo.geocache.longitude')))\
#     .drop('_decoded_extinfo')\
#     .drop('extinfo')\
#     .drop('geoinfo')
from pyspark.sql.functions import col, when
newJson2 = '{"geoinfo":{"region":{"latitude":"14.667568","longitude":"100.4653"},"user_verified":"1","user_adjusted":"0","geoinfo_confirm":"0"},"label_id":"2"}'
df2 = spark.read.json(sc.parallelize([newJson2]))
# 第一步：解析 extinfo
userDF2 = user_df2.withColumn('extinfo', F.from_json(F.col('_decoded_extinfo'), df2.schema))
# 第二步：直接访问嵌套字段并转换类型
userDF2 = userDF2\
    .withColumn('latitude', F.col('extinfo.geoinfo.region.latitude').cast('double'))\
    .withColumn('longitude', F.col('extinfo.geoinfo.region.longitude').cast('double'))

#################### 3.过滤非泰语 ##############################################
from pyspark.sql.functions import udf
from pyspark.sql.types import BooleanType
def contains_thai(text):
    thai_pattern = "[\u0E00-\u0E7F]"
    match = re.search(thai_pattern, text)
    return match is not None

contains_thai_udf = udf(contains_thai, BooleanType())
userDF2 = userDF2.withColumn("has_thai", contains_thai_udf(userDF2["address"]))
userDF2 = userDF2.filter(F.col('has_thai')=='true')
#userDF2.count()

#################### 4.根据地址生成唯一键 ##############################################
# 定义UDF函数
@F.udf(StringType())
def unionInfo(city, state, address):
    return city + "_" + state + "_" + address

# 应用UDF生成unique_id
userDF2 = userDF2.withColumn('unique_id', 
    concat(
        lit("user_"),
        hash(unionInfo(F.col('city'), F.col('state'), F.col('address')))
        .cast('string')
        .substr(1, 20)
    )
) 
#userDF2.count()

############## 5.根据admin1+admin2+address去重，取经纬度不为空的行 ###########
from pyspark.sql.functions import row_number, col
from pyspark.sql.window import Window

# 创建一个窗口规范，按照address分组并按照latitude和longitude排序
window_spec = Window.partitionBy('state','city','address').orderBy(col('latitude').desc_nulls_last(), col('longitude').desc_nulls_last())
# 使用窗口函数分配每个分组内的行号
userDF2 = userDF2.withColumn('row_num', row_number().over(window_spec))
# 保留每个分组内的第一行，其中latitude和longitude不为空
userDF = userDF2.filter((col('row_num') == 1)).drop('row_num')
#userDF.count()#91631233

############# 6.用candicate库补坐标 #######################################
candicate_path = 'hdfs://R2/projects/regdev_geo/poi/datalake/manual/TH/v1.2.1_202110/candidate/candidate_db'
old_master_df = spark.read.parquet(candicate_path)
from pyspark.sql.functions import col, coalesce
# 按照 address 列进行匹配
merged_df = userDF.join(old_master_df, "address", how="left")
# 若 userDF 中的 latitude 为空，则使用 old_master_df 中的 latitude
result_df = merged_df.select(
    userDF["id"],
    userDF["userid"],
    userDF["address"],
    userDF["state"],
    userDF["city"],
    userDF["district"],
    userDF["zipcode"],
    userDF["unique_id"],
    coalesce(userDF["latitude"], old_master_df["latitude"]).alias("latitude"),
    coalesce(userDF["longitude"], old_master_df["longitude"]).alias("longitude")
)
result_df = result_df.drop_duplicates(subset=['state','city','address'])


#result_df.count()

########### 7.读历史数据 #################################################
his = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=user')
JSON = '{\"id\":\"68290248\",\"userid\":\"423893420\",\"state\":\"จังหวัดกระบี่\",\"city\":\"อำเภอคลองท่อม\",\"district\":\"\",\"zipcode\":\"81120\",\"latitude\":7.903909931512121,\"longitude\":99.13596897173674,\"address\":\"100/1​  ม.2​ ต.คลองท่อมใต้\"}'
DF = spark.read.json(sc.parallelize([JSON]))
his = his.withColumn('content_str',F.from_json(F.col('content_str'),DF.schema))
his = his.withColumn('state_his',F.col('content_str.state'))\
    .withColumn('city_his',F.col('content_str.city'))\
    .withColumn('address_his',F.col('content_str.address'))

his = his.drop("userid","unique_id","ods_fmt","grass_date")

#his.count()

############### 8.增量与历史join取admin12+address不重复的数据 ############3
insert_df = result_df.join(his, (result_df.state == his.state_his)&(result_df.city == his.city_his)&(result_df.address == his.address_his), 'left')\
    .filter('address_his is null')\
    .select(result_df.columns)

#insert_df.count()

#################### 8.写入hdfs ##########################
save_df = insert_df.select(F.to_json(F.struct(insert_df.columns)).alias("content_str"),
                    F.lit("user").alias("source"),
                    F.lit("TH").alias("region"),
                    F.lit(GRASS_DATE).alias('grass_date'))
save_df.coalesce(2).write.mode("append").partitionBy("region","source","grass_date").save("hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")


# #################### 5.修复分区 ##########################
# spark.sql('''msck repair table dev_map_poi.stream_pipeline_ods_tmp''')