'''
Author: wei.hehw
Date: 2026-05-11 15:16:32
LastEditors: wei.hehw
LastEditTime: 2026-05-11 15:16:34
Description: 请填写简介
'''
import json
from copy import deepcopy
import pyspark.sql.types as T
import pyspark.sql.functions as F
from datetime import date,datetime,timedelta
from pyspark.sql import SparkSession
from pyspark import SparkConf,SparkContext
import argparse
global YESTERDAY
from datetime import datetime
from pyspark.sql.functions import udf
from pyspark.sql.types import BooleanType
from pyspark.sql.functions import col
import re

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
    .set("spark.dynamicAllocation.minExecutors", '1') \
    .set("spark.dynamicAllocation.maxExecutors", '300')\
    .set("spark.default.parallelism","3600") \

spark = SparkSession \
                .builder \
                .config(conf=conf) \
                .enableHiveSupport() \
                .getOrCreate()
sc = spark.sparkContext

#spark = SparkSession.builder.appName('parse_index_hbase2hive').enableHiveSupport().getOrCreate()

sc.addFile('hdfs://R2/projects/map_poi/hdfs/dev/wei.hehw/lid.176.bin')

# %%
# today = str(date.today())
# YESTERDAY = str(date.today() + timedelta(days= -3))
# #print(today, yesterday)

parser = argparse.ArgumentParser()
parser.add_argument('--grass_date', type=str, required=True, help='instance excute date')
args = parser.parse_args()
YESTERDAY = args.grass_date
print(YESTERDAY)

# YESTERDAY = datetime.strptime(YESTERDAY, "%Y%m%d")
# YESTERDAY = YESTERDAY.strftime("%Y-%m-%d")

print(YESTERDAY)

def flattenResult(dataFrame):
    newJson = '{"status":"OK","results":[{"address_components":[{"long_name":"3","short_name":"3","types":["street_number"]},{"long_name":"Worcella","short_name":"Worcella","types":["route"]},{"long_name":"Lubań","short_name":"Lubań","types":["locality","political"]},{"long_name":"lubański","short_name":"lubański","types":["administrative_area_level_2","political"]},{"long_name":"Dolnośląskie","short_name":"Dolnośląskie","types":["administrative_area_level_1","political"]},{"long_name":"Poland","short_name":"PL","types":["country","political"]},{"long_name":"59-800","short_name":"59-800","types":["postal_code"]}],"formatted_address":"Worcella 3, 59-800 Lubań, Poland","geometry":{"location":{"lat":51.1198792,"lng":15.2786233},"location_type":"ROOFTOP","viewport":{"northeast":{"lat":51.1212281802915,"lng":15.2799722802915},"southwest":{"lat":51.1185302197085,"lng":15.2772743197085}}},"place_id":"ChIJcfB6POnTCEcRZt9D2ll4wBs","types":["street_address"],"plus_code":{"compound_code":"479H+XC Luban, Poland","global_code":"9F3Q479H+XC"}}]}'
    df = spark.read.json(sc.parallelize([newJson]))
    return dataFrame.withColumn('tmp_result',F.from_json(F.col('google_result'),df.schema))\
                    .filter(F.col('tmp_result.status') == 'OK')\
                    .withColumn('result_array',F.col('tmp_result.results'))\
                    .withColumn('result',F.explode(F.col('result_array')))\
                    .drop('tmp_result','result_array')

@F.udf(returnType = T.StringType())

def getCountryCode(row):
    if row and 'address_components' in row:
        addressComponents = row['address_components']
        if addressComponents  and len(addressComponents) > 0:
            for adc in addressComponents:
                if 'types' in adc:
                    types = adc['types']
                    if types != None:
                        for t in types:
                            if t == "country":
                                return adc['short_name'].upper()
    return ""  

@F.udf(T.StringType())
def remove_google_plus_code(address: str) -> str:
    """
    Removes google plus code and any information in front of plus code from address
    If only want to find google plus code (without information in front, can use '[^+\s]*[+][a-zA-Z0-9]{2} ')
    """
    address = address.lower()
    address = address.replace('unnamed road, ', '')
    address = address.replace('unnamed road', '')
    
    address = re.sub(r'[" "]+', " ", address.replace(',',', '))
    pattern = re.compile(r"^[2-9cfghjmpqrvwx]{1,8}[+][2-9cfghjmpqrvwx]+[0]*[,]*$", re.I)
    
    for add in address.split(' '):
        if ((pattern.match(add) and len(add.replace('+','')) <= 15 and len(add.replace('+','')) > 10) or 
            (pattern.match(add) and len(add.replace('+','')) <= 10)):
            return "".join(address.split(add)).strip()
    return address


def classify_address_thai_mp(address_col):
    def _classifier(iter):
        from pyspark.sql import Row
        import fasttext
        fmodel = fasttext.load_model('lid.176.bin')
        thresh_hold_th = 0.83
        
        for item in iter:
            record = item.asDict()
            text = record[address_col] 
            text = text.replace("\n"," ")
            label, score = fmodel.predict(text)
            prediction = False
            if label[0] == '__label__th' and score >= thresh_hold_th:
                prediction = True
            record['is_thai'] = prediction
            yield record
    return _classifier

# 判断字符串包含泰语字符，包含返回True，否则返回False
def contains_thai(text):
    thai_pattern = "[\u0E00-\u0E7F]"
    match = re.search(thai_pattern, text)
    return match is not None


# 当前最新数据
# current_path = "hdfs://R2/projects/map_poi/hive/dev_map_poi/ods_geo_service__geocoding_requests/date=" + today 
# current_df = spark.read.parquet(current_path)

# chongqi_gc = "hdfs://R2/projects/map_road/hdfs/prod/datalake/dw_map_poi/ods_google_gc_requests_di/date=" + YESTERDAY
# chongqi_rgc = "hdfs://R2/projects/map_road/hdfs/prod/datalake/dw_map_poi/ods_google_rgc_requests_di/date=" + YESTERDAY
# chongqi_ac = "hdfs://R2/projects/map_road/hdfs/prod/datalake/dw_map_poi/ods_google_ac_requests_di/date=" + YESTERDAY
chongqi_gc = "hdfs://R2/projects/map_poi/hive/map_poi/ods_google_geocoding_requests_di/grass_date=" + YESTERDAY
chongqi_rgc = "hdfs://R2/projects/map_poi/hive/map_poi/ods_google_reverse_geocoding_requests_di/grass_date=" + YESTERDAY
chongqi_ac = "hdfs://R2/projects/map_poi/hive/map_poi/ods_google_mapsearch_bff_ac_gresp_di/grass_date=" + YESTERDAY

#chongqiDF = spark.read.parquet(chongqi)
# try:
gcDF = spark.read.parquet(chongqi_gc)
current_df = gcDF.select(F.col("google_result")) 
try:
    rgcDF = spark.read.parquet(chongqi_rgc)
    rgcDF1 = gcDF.select(F.col("google_result"))
    current_df = current_df.union(rgcDF1)
except Exception as e:
    print("An error occurred while reading 'chongqi_rgc':", str(e))
try:
    acDF = spark.read.parquet(chongqi_ac)
    acDF1 = acDF.select(F.col("google_result"))
    current_df = current_df.union(acDF1)
except Exception as e:
    print("An error occurred while reading 'chongqi_ac':", str(e))
    
current_df = current_df.transform(flattenResult)
# 增加country_code
current_df = current_df.withColumn("region",getCountryCode(F.col("result")))
# 过滤泰国数据
current_df = current_df.filter("region =='TH'")
# 只提取result字段中数据
current_df = current_df.select([F.col("result.*"),F.col("region")]) 
###################### 通过泰语字符匹配数据#####################
contains_thai_udf = udf(contains_thai, BooleanType())
current_df = current_df.withColumn("formatted_address", col("formatted_address").cast("string"))
current_df = current_df.withColumn("has_thai", contains_thai_udf(current_df["formatted_address"]))
googleDF = current_df.filter(F.col('has_thai')=='true')
#googleDF.count()

###################### 2.去除plus_code #########################
googleDF = googleDF.withColumn('formatted_address', remove_google_plus_code(F.col('formatted_address')))
googleDF = googleDF.dropDuplicates(['formatted_address'])
#googleDF.count()

###################### 3.唯一键 ##############################
googleDF3 = googleDF.withColumnRenamed("place_id","place_id_his")
from pyspark.sql.functions import hash
googleDF3 = googleDF3.withColumn('place_id_hash',hash('formatted_address').cast('string').substr(1,20))

@F.udf(T.StringType())
def union_id(place_id_his,place_id_hash):
    return place_id_hash + '_' + place_id_his
googleDF3 = googleDF3.withColumn("place_id",union_id(F.col('place_id_his'),F.col('place_id_hash')))

googleDF3 = googleDF3.drop('place_id_hash')
googleDF3 = googleDF3.drop('place_id_his')

##################### 读取历史数据 #################################
JSON = '{\"address_components\":[{\"long_name\":\"0\",\"short_name\":\"0\",\"types\":[\"subpremise\"]},{\"long_name\":\"137\",\"short_name\":\"137\",\"types\":[\"street_number\"]},{\"long_name\":\"ถนน ซุปเปอร์ไฮเวย์ เชียงใหม่-ลำปาง\",\"short_name\":\"ถนน ซุปเปอร์ไฮเวย์ เชียงใหม่-ลำปาง\",\"types\":[\"route\"]},{\"long_name\":\"Tambon Pa Tan\",\"short_name\":\"Tambon Pa Tan\",\"types\":[\"political\",\"sublocality\",\"sublocality_level_1\"]},{\"long_name\":\"Amphoe Mueang Chiang Mai\",\"short_name\":\"Amphoe Mueang Chiang Mai\",\"types\":[\"administrative_area_level_2\",\"political\"]},{\"long_name\":\"Chang Wat Chiang Mai\",\"short_name\":\"จ.เชียงใหม่\",\"types\":[\"administrative_area_level_1\",\"political\"]},{\"long_name\":\"Thailand\",\"short_name\":\"TH\",\"types\":[\"country\",\"political\"]},{\"long_name\":\"50300\",\"short_name\":\"50300\",\"types\":[\"postal_code\"]}],\"formatted_address\":\"0 137 ถนน ซุปเปอร์ไฮเวย์ เชียงใหม่-ลำปาง Tambon Pa Tan, Amphoe Mueang Chiang Mai, Chang Wat Chiang Mai 50300, Thailand\",\"geometry\":{\"location\":{\"lat\":18.8102862,\"lng\":98.9998706},\"location_type\":\"RANGE_INTERPOLATED\",\"viewport\":{\"northeast\":{\"lat\":18.8116351802915,\"lng\":99.0012195802915},\"southwest\":{\"lat\":18.8089372197085,\"lng\":98.99852161970848}}},\"place_id\":\"ErQBMCAxMzcg4LiW4LiZ4LiZIOC4i-C4uOC4m-C5gOC4m-C4reC4o-C5jOC5hOC4ruC5gOC4p-C4ouC5jCDguYDguIrguLXguKLguIfguYPguKvguKHguYgt4Lil4Liz4Lib4Liy4LiHIFRhbWJvbiBQYSBUYW4sIEFtcGhvZSBNdWVhbmcgQ2hpYW5nIE1haSwgQ2hhbmcgV2F0IENoaWFuZyBNYWkgNTAzMDAsIFRoYWlsYW5kIjgaNgoxEi8KFAoSCeeHTPvFOtowERRUMLNH16E3EIkBKhQKEgmJ2IHEYTraMBGs7wsX_IfafxIBMA\",\"types\":[\"subpremise\"],\"region\":\"TH\"}'
import pyspark.sql.functions as F
DF = spark.read.json(sc.parallelize([JSON]))
his = spark.read.parquet('hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=TH/source=google')
his = his.select('content_str').withColumn('content_str',F.from_json(F.col('content_str'),DF.schema))
his = his.withColumn('formatted_address_his',F.col('content_str.formatted_address')).select('formatted_address_his')

###################### 2.根据formatted_address去重当日最新数据 ################
# 计算当日增量数据
drop_filter_google_df = googleDF3.join(his, googleDF3.formatted_address == his.formatted_address_his, 'left')\
    .filter('formatted_address_his is null')\
    .select(googleDF3.columns)

# 封装mq消息体
googleDF3 = drop_filter_google_df.select(
        F.to_json(F.struct(*drop_filter_google_df.columns)).alias("content_str")
        , 'formatted_address'
        , 'region'
        , F.lit(YESTERDAY).alias('grass_date')
        , F.lit("google").alias('source')
    ) 
print("处理后数据量：", googleDF3.count())

#################### 3.写入hdfs ##########################
googleDF3.coalesce(1).write.mode("append").partitionBy("region","source","grass_date").save("hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3")

