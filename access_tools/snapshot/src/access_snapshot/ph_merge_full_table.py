'''
Author: wei.hehw
Date: 2026-05-11 18:46:30
LastEditors: wei.hehw
LastEditTime: 2026-05-11 18:46:32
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
from datetime import datetime, timedelta


@F.udf(returnType=T.StringType())
def get_id():
    return uuid.uuid4().hex


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--region', type=str, required=False, help='region', default="ID")
    parser.add_argument('--grass_date', type=str, required=False, help='instance excute date', default="1970-12-32")
    args, unknown = parser.parse_known_args()
    GRASS_DATE = args.grass_date
    REGION = args.region
    print("GRASS_DATE", GRASS_DATE)
    print("REGION", REGION)

    sc: SparkConf = SparkConf()
    scontext: SparkContext = SparkContext.getOrCreate()
    spark: SparkSession = SparkSession.builder.config(conf=sc).enableHiveSupport().getOrCreate()
    

    YESTERDAY = str((datetime.strptime(GRASS_DATE, "%Y-%m-%d") - timedelta(days=1)).date())
    print(YESTERDAY)

    user_path = 'hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=user/grass_date=' + GRASS_DATE
    JSON = r'''{"information_id":"47b3ad76dc304e4b1eb79e3586c9ee642e88a442e2729b0ed8c07f63462dba95","extra_info":{"full_raw_address":["# 252 purok porok 8, caloocan (pob.),south luzon,sorsogon,matnog,caloocan (pob.),ph"],"admin_division_1":["South Luzon"],"latitude":["12.585173"],"userid":["1346186834"],"zipcode":["4708"],"hash_key":["47b3ad76dc304e4b1eb79e3586c9ee642e88a442e2729b0ed8c07f63462dba95"],"id":["200111687"],"admin_division_4":["Caloocan (Pob.)"],"admin_division_2":["Sorsogon"],"raw_address":["# 252 Purok Porok 8, Caloocan (Pob.)"],"longitude":["124.08154"],"admin_division_3":["Matnog"]},"source":"user","region":"PH","label":"DAILY_UPDATE"}'''
    DF = spark.read.json(scontext.parallelize([JSON]))
    user_df = spark.read.parquet(user_path)\
        .withColumn('result',F.from_json(F.col('content_str'),DF.schema))\
        .select(F.col('result.*'),F.col('content_str'))\
        .withColumn('latitude', F.col('extra_info')['latitude'][0])\
        .withColumn('longitude', F.col('extra_info')['latitude'][0])\
        .withColumn('admin1', F.col('extra_info')['admin_division_1'][0])\
        .withColumn('admin2', F.col('extra_info')['admin_division_2'][0])\
        .withColumn('admin3', F.col('extra_info')['admin_division_3'][0])\
        .withColumn('raw_address', F.col('extra_info')['raw_address'][0])

    userInsert = user_df.select(F.col('information_id').alias('unique_id'),
            F.col('content_str').alias("content_str"),
            F.col('latitude').alias('latitude'),
            F.col('longitude').alias('longitude'),                   
            F.col('admin1').alias('admin1'),
            F.col('admin2').alias('admin2'),
            F.col('admin3').alias('admin3'),
            F.lit('').alias('admin4'),
            F.col('raw_address').alias('raw_address'),
            F.lit(REGION).alias("region"),
            F.lit(GRASS_DATE).alias('grass_date'),
            F.lit('user').alias('source'))
    print("user增量:", userInsert.count())


    google_path = 'hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=google/grass_date=' + GRASS_DATE
    JSON = r'''{"information_id":"7a667992ffa93c6967f9a4f27a5a9ab221999b007696984529af47228fdc4cde","extra_info":{"full_raw_address":["4jqg+fj7, country homes rd, buhangin, davao city, 8000 davao del sur, filipina,ph"],"formatted_address":["4JQG+FJ7, Country Homes Rd, Buhangin, Davao City, 8000 Davao del Sur, Filipina"],"hash_key":["7a667992ffa93c6967f9a4f27a5a9ab221999b007696984529af47228fdc4cde"],"latitude":["7.138656699999999"],"place_id":["ChIJwfdKBpJr-TIRorM40x1MKZ8"],"longitude":["125.6265469"]},"source":"google","region":"PH","label":"DAILY_UPDATE"}'''
    DF = spark.read.json(scontext.parallelize([JSON]))
    google_df = spark.read.parquet(google_path)\
        .withColumn('result',F.from_json(F.col('content_str'),DF.schema))\
        .select(F.col('result.*'),F.col('content_str'))\
        .withColumn('latitude', F.col('extra_info')['latitude'][0])\
        .withColumn('longitude', F.col('extra_info')['longitude'][0])\
        .withColumn('raw_address', F.col('extra_info')['full_raw_address'][0])

    googleInsert = google_df.select(F.col('information_id').alias('unique_id'),
            F.col('content_str').alias("content_str"),
            F.col('latitude').alias('latitude'),
            F.col('longitude').alias('longitude'),                   
            F.lit('').alias('admin1'),
            F.lit('').alias('admin2'),
            F.lit('').alias('admin3'),
            F.lit('').alias('admin4'),
            F.col('raw_address').alias('raw_address'),
            F.lit(REGION).alias("region"),
            F.lit(GRASS_DATE).alias('grass_date'),
            F.lit('google').alias('source'))
    print("google增量:", googleInsert.count())

    # spx_path = 'hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=spx_driver/grass_date=' + GRASS_DATE
    JSON = r'''{"addr":"933 st.","ad1":"south luzon","ad2":"cavite","ad3":"noveleta","ad4":"santa rosa ii","complete_time":"1736138402","full_raw_address":"933 st.,South Luzon,Cavite,Noveleta,Santa Rosa Ii,PH","lat":"14.4201367","lng":"120.8832733","order_id":"PH251189328744X","admin1":"South Luzon","admin2":"Cavite","admin3":"Noveleta","admin4":"Santa Rosa Ii","raw_address":"933 st.","source":"spx","type":"buyer","zipcode":"3019","id":"b75644e7ddf14a879b3e3e036403d336"}'''
    DF = spark.read.json(scontext.parallelize([JSON]))
    # spx_df = spark.read.parquet(spx_path)\
    #     .withColumn('result',F.from_json(F.col('content_str'),DF.schema))\
    #     .select(F.col('result.*'),F.col('content_str'))
        
    # spxInsert = spx_df.select(F.col('id').alias('unique_id'),
    #         F.col('content_str').alias("content_str"),
    #         F.col('lat').alias('latitude'),
    #         F.col('lng').alias('longitude'),                   
    #         F.col('admin1').alias('admin1'),
    #         F.col('admin2').alias('admin2'),
    #         F.col('admin3').alias('admin3'),
    #         F.col('admin4').alias('admin4'),
    #         F.col('raw_address').alias('raw_address'),
    #         F.lit(REGION).alias("region"),
    #         F.lit(GRASS_DATE).alias('grass_date'),
    #         F.lit('spx_driver').alias('source'))
    # print("spx增量:", spxInsert.count())
    def process_spx_data_safely():
        print("开始处理SPX数据...")
        spx_path = 'hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=PH/source=spx_driver/grass_date=' + GRASS_DATE
        
        # 在函数内部定义DF
        JSON = r'''{"addr":"933 st.","ad1":"south luzon","ad2":"cavite","ad3":"noveleta","ad4":"santa rosa ii","complete_time":"1736138402","full_raw_address":"933 st.,South Luzon,Cavite,Noveleta,Santa Rosa Ii,PH","lat":"14.4201367","lng":"120.8832733","order_id":"PH251189328744X","admin1":"South Luzon","admin2":"Cavite","admin3":"Noveleta","admin4":"Santa Rosa Ii","raw_address":"933 st.","source":"spx","type":"buyer","zipcode":"3019","id":"b75644e7ddf14a879b3e3e036403d336"}'''
        DF = spark.read.json(scontext.parallelize([JSON]))
        
        try:
            spx_df = spark.read.parquet(spx_path)\
                .withColumn('result', F.from_json(F.col('content_str'), DF.schema))\
                .select(F.col('result.*'), F.col('content_str'))
            
            spxInsert = spx_df.select(
                F.col('id').alias('unique_id'),
                F.col('content_str').alias("content_str"),
                F.col('lat').alias('latitude'),
                F.col('lng').alias('longitude'),                   
                F.col('admin1').alias('admin1'),
                F.col('admin2').alias('admin2'),
                F.col('admin3').alias('admin3'),
                F.col('admin4').alias('admin4'),
                F.col('raw_address').alias('raw_address'),
                F.lit(REGION).alias("region"),
                F.lit(GRASS_DATE).alias('grass_date'),
                F.lit('spx_driver').alias('source')
            )
            print("spx增量:", spxInsert.count())
            return spxInsert
            
        except Exception as e:
            print(f"SPX路径不存在或读取失败: {e}")
            return spark.createDataFrame([], "unique_id string, content_str string, latitude string, longitude string, admin1 string, admin2 string, admin3 string, admin4 string, raw_address string, region string, grass_date string, source string")

    # 使用
    print("准备调用SPX函数...")
    spxInsert = process_spx_data_safely()
    print("SPX函数调用完毕，继续后续处理...")
    
    ######################### 写入统计表 ##########################
    data = [("user", userInsert.count(), REGION, GRASS_DATE),
        ("google", googleInsert.count(), REGION, GRASS_DATE),
        ("spx_driver", spxInsert.count(), REGION, GRASS_DATE)]

    columns = ["source", "data_num", "region", "grass_date"]
    stats_df = spark.createDataFrame(data, columns)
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
        where region = "{REGION}" and grass_date = "{GRASS_DATE}"
        and source not in ("user","google","spx_driver", "foody") -- 不处理已处理的数据源
    '''
    spark.sql(stat_sql)
    # stats_df.coalesce(1).write.mode("append").partitionBy("region","grass_date").save("hdfs://R2/projects/map_poi/hive/map_poi/app_pipeline_daily_increment_data_num_d")
    # spark.sql("msck repair table map_poi.app_pipeline_daily_increment_data_num_d")
   
    ######################### 合并全量表 ##########################
    resDF = userInsert.union(googleInsert).union(spxInsert)
    resDF.createOrReplaceTempView("res")
    sql = f'''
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
        ,"{GRASS_DATE}" grass_date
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
        ,"{GRASS_DATE}" grass_date
        ,t1.source
    from 
    (
        select *
        from map_poi.map_pipeline_after_preprocess_df
        where region = "{REGION}"
        and grass_date = "{YESTERDAY}"
    ) t1
    left join res t2
    on t1.unique_id = t2.unique_id
    where t2.unique_id is null
    '''
    spark.sql(sql)
















