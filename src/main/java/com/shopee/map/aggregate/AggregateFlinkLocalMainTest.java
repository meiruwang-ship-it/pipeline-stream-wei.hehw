package com.shopee.map.aggregate;

import com.alibaba.fastjson.JSON;
import com.google.gson.Gson;
import com.shopee.map.control.ControlConst;
import com.shopee.map.aggregate.GetFlinkKafkaInteractor;
import com.shopee.map.demo.UserDemo;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceConfig;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.api.python.shaded.org.apache.arrow.flatbuf.Int;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.xml.crypto.Data;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collector;

public class AggregateFlinkLocalMainTest {
    private static final Logger logger= LoggerFactory.getLogger(AggregateFlinkMain.class);

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        TraceMsg trace = TraceMsg.newAggregateTraceMsg();
        trace.addEvent("aggregate_module_init", "");
        trace.message_type = "aggregate_flink_arguments";
        trace.message_content = GsonUtil.BeanToJson(args);
        trace.addEvent(trace.message_type, trace.message_content);


        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties cmdProperties = parameterTool.getProperties();
        String istestEnvParamter = cmdProperties.getProperty("isTestEnv");
        boolean isTestEnv = Objects.equals(istestEnvParamter,"true");

        String turnOnCK = cmdProperties.getProperty("turnOnCK");
        boolean isTurnOnCK = Objects.equals(turnOnCK,"true");

//         开启checkpoint，使用EXACTLY_ONCE语义
        if (isTurnOnCK) {
            int inv = 30;
            String ckTimeS = cmdProperties.getProperty("ckTime");
            try {
                int inv_from_arg = Integer.parseInt(ckTimeS);
                if (inv_from_arg >= 10) { // 设置的最小值为10才能生效
                    inv = inv_from_arg;
                }
            }
            catch (Exception e) {
                trace.message_type = "parse_argument_ckTime_failed";
                trace.message_content = e.getMessage();
                trace.addEvent(trace.message_type, trace.message_content);
            }
            env.enableCheckpointing(inv * 60 * 1000l, CheckpointingMode.AT_LEAST_ONCE);
//            trace.addEvent("no_at_least_all", "not at least");
            env.getCheckpointConfig().setCheckpointTimeout(inv*60*1000/2);
        }

        String udf_sleep = cmdProperties.getProperty("udf_sleep");
        int udf_sleep_i = 0;
        try {
            int inv_from_arg = Integer.parseInt(udf_sleep);
            if (inv_from_arg >= 0) { // 设置的最小值为10才能生效
                udf_sleep_i = inv_from_arg;
            }
        }
        catch (Exception e) {
            trace.message_type = "parse_argument_udf_sleep_failed";
            trace.message_content = e.getMessage();
            trace.addEvent(trace.message_type, trace.message_content);
        }
        trace.message_type = "parse_argument_udf_sleep_done";
        trace.message_content = "" + udf_sleep_i;
        trace.addEvent(trace.message_type, trace.message_content);

//        env.setParallelism(200);

        // table env 建立
        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env,bsSettings);


        try {
            PPHbase.Init(true);
            String shortAddr = "kontrakan h. marhali, jalan cemerlang ii, jatibening baru, , ,  , indonesia";
            String longAddr = "Jawa Barat@#$*&@#Kota Bekasi@#$*&@#Pondok Gede@#$*&@#17417@#$*&@#@#$*&@#@#$*&@#kontrakan h. marhali@#$*&@#cemerlang 2@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#";
            String fmt = shortAddr + " " + longAddr;
            String v = "[-0.2731636166572571, -1.5138264894485474, -1.2628624439239502, -0.02997419238090515, -0.7662613391876221, 3.1483211517333984, 0.824883759021759, -1.5282974243164062, 1.2176631689071655, -0.9403091073036194, 0.21627429127693176, 2.128211259841919, 3.0977213382720947, 1.580534815788269, -0.7377955913543701, -0.8638787269592285, -1.0952173471450806, 1.643375277519226, -0.4297691583633423, 2.3460912704467773, 1.866225242614746, -0.043192267417907715, 0.38319599628448486, 1.2123392820358276, 0.43679773807525635, -0.28374719619750977, 1.6916193962097168, -1.3590519428253174, 2.2243757247924805, 0.6959483027458191, -1.8532639741897583, -0.5105047225952148, 0.045678675174713135, -0.06584060192108154, 0.6930662393569946, 0.738041877746582, 0.5269384384155273, -1.414300560951233, 2.596698760986328, -0.7394056916236877, 1.9600985050201416, 1.6894505023956299, 0.7440191507339478, 2.7482855319976807, -1.5171962976455688, -0.8295471668243408, -0.8390480279922485, 2.6175789833068848, 0.2994174361228943, 1.2477108240127563, 0.18288421630859375, -1.2329045534133911, -1.9073514938354492, -1.9971331357955933, 0.18127217888832092, -0.007806241512298584, 1.385245442390442, 0.20095407962799072, 0.8280401229858398, -1.5681068897247314, -1.3994929790496826, -0.17185354232788086, 1.9775052070617676, 2.0061216354370117]";
            trace.addEvent("vector_cache_addr", fmt);
            trace.addEvent("vector_cache_value", v);
            PPHbase.updateVector(fmt, v, "ID", trace);
            String retv = PPHbase.readFromVectorTable(fmt, "ID", trace);
            trace.addEvent("get_vector_cache_result", retv);
            if (retv == null) {
                trace.addEvent("cache_resut_is_null", "");
            } else {
                if (v == retv) {
                    trace.addEvent("compare", "insert vector == get vector");
                } else {
                    trace.addEvent("compare", "insert vector != get vector");
                }
            }
        } catch (Exception e) {
            trace.addEvent("main_exception", CommonUtil.getStackTrace(e));
        }




//        AggregateConfig config = AggregateConfig.LoadConfigFile(isTestEnv);

        String configFile = cmdProperties.getProperty("configFile");
        String traceConfigFile = cmdProperties.getProperty("traceConfigFile");
        Init.init(configFile, traceConfigFile);


        trace.version = "aggregate_running_" + CommonUtil.getTodayString();
        trace.addEvent("aggregate_config_file", configFile);
        trace.addEvent("trace_config_file", traceConfigFile);

        TraceConfig traceConfig = Init.newTraceConfig;
        AggregateConfig config = Init.config;

        trace.addEvent("aggregate_config", GsonUtil.BeanToJson(config));
        trace.addEvent("trace_config", GsonUtil.BeanToJson(traceConfig));

        int processNumInTenSeconds = 100 * 10;
        String processNumInTenSecondsStr = cmdProperties.getProperty("processNumInTenSeconds");
        try {
            processNumInTenSeconds = Integer.parseInt(processNumInTenSecondsStr);
        }
        catch (Exception e) {
            trace.message_type = "parse_argument_processNumInTenSecondsStr_failed";
            trace.message_content = e.getMessage();
            trace.addEvent(trace.message_type, trace.message_content);
            processNumInTenSeconds = 0;
        }
        trace.addEvent("aggregate_argument", "processNumInTenSeconds, input: " + processNumInTenSecondsStr + ",  effective int value: " + processNumInTenSeconds);

        String hdfsBase = "hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/";
//        16 --> shopee_algo_deduplication-1.1.9
//        17 --> move init_match_pipeline to global
//        18 --> shopee_algo_deduplication-1.1.10
//        19 --> shopee_algo_deduplication-1.1.11
//        20 --> shopee_algo_deduplication-1.1.12
//        22 --> shopee_algo_deduplication-1.1.13
//        24 --> shopee_algo_deduplication-1.1.17 support vn
//        25 --> shopee_algo_deduplication-1.1.19
//        26 --> shopee_algo_deduplication-1.1.20
//        27 --> shopee_algo_deduplication-1.1.21 support ph
//        28 --> shopee_algo_deduplication-1.1.24
//        29 --> shopee_algo_deduplication-1.1.25
//        30 --> shopee_algo_deduplication-1.1.26
//        31 --> shopee_algo_deduplication-1.1.27
//        32 --> shopee_algo_deduplication-1.1.28
//        33 --> shopee_algo_deduplication-1.1.29 suuport my, big package
//        34 --> shopee_algo_deduplication-1.1.29 suuport my, small package, from v27, install 1.1.29, update latest shopee_poi_udf
//        35 --> shopee_algo_deduplication-1.1.32 suuport my, small package, from v34, install 1.1.32, update latest shopee_poi_udf, add version info in return json
//        36 --> shopee_algo_deduplication-1.1.33 suuport my, small package, from v35, install 1.1.33, add formatted_address for match
//        37 --> shopee_algo_deduplication-1.2.1 support model, small package, from v36, install 1.2.1, only test, only supprot id region
//        38 --> shopee_algo_deduplication-1.2.1 support model, small package, from v37, catch exception stack for algo to debug
//        39 --> shopee_algo_deduplication-1.2.2 support model, small package, from v38, algo fixed some bug
//        40 --> shopee_algo_deduplication-1.2.3 support model, small package, from v39, algo fixed some bug
//        41 --> shopee_algo_deduplication-1.2.4 support model, small package, from v40, algo fixed some bug
//        42 --> shopee_algo_deduplication-1.2.5 support model, small package, from v41, algo fixed some bug
//        43 --> shopee_algo_deduplication-1.2.6 support model, small package, from v42, algo fixed some bug, 各个区域都已支持，大模型目前看400qps单卡，udf 时延为75ms左右,  有 bug，vn异常， 在1.2.7解决
//        44 --> shopee_algo_deduplication-1.2.7 support model, small package, from v43, algo fixed some bug, 各个区域都已支持
//        45 --> shopee_algo_deduplication-1.2.7 support model, small package, from v44, 添加测试udf 去定位算法包超时导致flink崩溃的问题
//        46 --> from 45, update apache-flink to 1.17.2
        String python_env_name = "pipeline_venv_v46.tgz";
        String python_archives = hdfsBase + python_env_name;
        trace.addEvent("pipeline_python_archive", python_archives);

        trace.writeEvents();

        com.shopee.map.aggregate.GetFlinkKafkaInteractor getFlinkKafkaInteractor = new GetFlinkKafkaInteractor(config);
        // control 输入
        FlinkKafkaConsumer<String> controlHighKafka = getFlinkKafkaInteractor.getHighKafka();
        FlinkKafkaConsumer<String> controlMidKafka = getFlinkKafkaInteractor.getMidKafka();
        FlinkKafkaConsumer<String> controlLowKafka = getFlinkKafkaInteractor.getLowKafka();
        FlinkKafkaConsumer<String> extentKafkaInput = getFlinkKafkaInteractor.getExtentKafkaInput();

        controlHighKafka.setStartFromLatest();
        controlMidKafka.setStartFromLatest();
        controlLowKafka.setStartFromLatest();
        extentKafkaInput.setStartFromLatest();



        SingleOutputStreamOperator<AggregateMessage> standardHigh = env.addSource(controlHighKafka).flatMap(new InputProcessFunctionNew(AggregateConst.highLabel, processNumInTenSeconds, isTestEnv)).name("input_high");
        SingleOutputStreamOperator<AggregateMessage> standardMid = env.addSource(controlMidKafka).flatMap(new InputProcessFunctionNew(AggregateConst.midLabel, processNumInTenSeconds, isTestEnv)).name("input_mid");
        SingleOutputStreamOperator<AggregateMessage> standardLow = env.addSource(controlLowKafka).flatMap(new InputProcessFunctionNew(AggregateConst.lowLable, processNumInTenSeconds, isTestEnv)).name("input_low");
        SingleOutputStreamOperator<AggregateMessage> stdExtent = env.addSource(extentKafkaInput).flatMap(new InputProcessFunctionNew(AccessUtil.statLable, processNumInTenSeconds, isTestEnv)).name("extent");

        System.out.println("init_main");


        // merge input
        DataStream<AggregateMessage> sourceDataFrame = standardHigh.union(standardMid, standardLow, stdExtent);;

        DataStream<AggregateMessage> recallPPStream = sourceDataFrame.flatMap(new RecallPPProcessFunction(isTestEnv, config)).name("recall_pp");

//        DataStream<AggregateMessage> recallESStream = recallPPStream.flatMap(new RecallESProcessFunction(isTestEnv, config)).name("recall_es");
        DataStream<Tuple2<AggregateMessage, AggregateMessage>> recallESStreamAsync = AsyncDataStream.orderedWait(recallPPStream, new RecallESProcessFunctionAsync(isTestEnv, config), 15000, TimeUnit.MILLISECONDS, 100).name("recall_es_async");
//        DataStream<Tuple2<AggregateMessage, AggregateMessage>> recallESStreamAsync = AsyncDataStream.unorderedWait(recallPPStream, new RecallESProcessFunctionAsync(isTestEnv, config), 2000, TimeUnit.MILLISECONDS, 1000).name("recall_es_async");
        DataStream<AggregateMessage> recallESStream = recallESStreamAsync.flatMap(new RecallESProcessFunctionAsyncAdapter()).name("").name("async_adapter");

        DataStream<Tuple5<AggregateMessage, String, String, String, String>> recallStream = recallESStream.flatMap(new RecallProcessFunction(isTestEnv, config, true, false)).name("make_request_json");

        // sink
        Properties propertiesOutputKafka = new Properties();
        propertiesOutputKafka.setProperty("bootstrap.servers", config.kafka_output_bootstrap_servers);
        propertiesOutputKafka.setProperty("security.protocol", config.kafka_security_protocol);
        propertiesOutputKafka.setProperty("sasl.mechanism", config.kafka_sasl_mechanism);
        propertiesOutputKafka.setProperty("sasl.jaas.config", config.kafka_sasl_jaas_config);

        TableConfig tableConfig = tableEnv.getConfig();



//        tableConfig.getConfiguration().setString("python.archives", python_archives);
//        tableConfig.getConfiguration().setString("python.client.executable", python_env_name + "/pipeline_venv/bin/python");
//        tableConfig.getConfiguration().setString("python.executable", python_env_name + "/pipeline_venv/bin/python");

        tableConfig.getConfiguration().setString("python.client.executable", "/usr/bin/python3.7");
        tableConfig.getConfiguration().setString("python.executable", "/usr/bin/python3.7");
        tableConfig.getConfiguration().setString("python.files", "hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/site-packages_10.zip,hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/pip_1.zip,hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/site-packages_64_3.zip");

        TableResult ret = tableEnv.executeSql("create temporary function cal_similarity_batch_udf as 'shopee_poi_sim.shopee_poi_sim_udf.cal_similarity_batch_udf' language python");
        ret = tableEnv.executeSql("create temporary function cal_similarity_batch_udf_bypass_model as 'shopee_poi_sim.shopee_poi_sim_udf.cal_similarity_batch_udf_bypass_model' language python");
//        ret = tableEnv.executeSql("create temporary function udf_sleep as 'shopee_poi_sim.shopee_poi_sim_udf.udf_sleep' language python");

        Table table = tableEnv.fromDataStream(recallStream);
        tableEnv.createTemporaryView("simTable", table);

//        f3 is region to udf, so ph_risk --> ph, f4 is AggregateMessage.region, so can be ph or ph_risk
        Table resultTable;
        if (config.bypass_udf_model) {
            resultTable = tableEnv.sqlQuery("SELECT f0, IF(f4 in ('ID', 'TH', 'VN', 'PH_Risk', 'MY'), cal_similarity_batch_udf_bypass_model(f1,f2, f3), '') as f1 FROM simTable");
        }else {
            resultTable = tableEnv.sqlQuery("SELECT f0, IF(f4 in ('ID', 'TH', 'VN', 'PH_Risk', 'MY'), cal_similarity_batch_udf(f1,f2, f3), '') as f1 FROM simTable");
        }

//        这是为了模拟测试udf超时情况下flink崩溃的case
//        resultTable = tableEnv.sqlQuery("SELECT f0, IF(f4 in ('ID', 'TH', 'VN', 'PH_Risk', 'MY'), udf_sleep('" + udf_sleep + "'), '') as f1 FROM simTable");


//        Table resultTable = tableEnv.sqlQuery("SELECT f0, cal_similarity_batch_udf(f1,f2, f3) as f1 FROM simTable");
        DataStream<Row> simStream = tableEnv.toDataStream(resultTable);

        DataStream<AggregateMessage> resultStream = simStream.flatMap(new SimProcessFunction(isTestEnv, config, true,false)).name("process_similarity_result");

        DataStream<String > highKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.highLabel)).name("data_sink_to_high");
        DataStream<String > midKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.midLabel)).name("data_sink_to_mid");
        DataStream<String > lowKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.lowLable)).name("data_sink_to_low");
        DataStream<String > extentKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AccessUtil.statLable)).name("data_sink_to_extent");
        DataStream<String > traceKafkaOutputStream = resultStream.flatMap(new OutputKafkaForTraceFunction(AggregateConst.lowLable)).name("data_sink_trace_to_kafka");



        FlinkKafkaProducer kafkaProducerHigh = new FlinkKafkaProducer(config.kafka_output_topic_high,new SimpleStringSchema(),propertiesOutputKafka);
        highKafkaOutputStream.addSink(kafkaProducerHigh).name("sink to high kafka").setParallelism(5);
        FlinkKafkaProducer kafkaProducerMid = new FlinkKafkaProducer(config.kafka_output_topic_mid,new SimpleStringSchema(),propertiesOutputKafka);
        midKafkaOutputStream.addSink(kafkaProducerMid).name("sink to mid kafka").setParallelism(5);
        FlinkKafkaProducer kafkaProducerLow = new FlinkKafkaProducer(config.kafka_output_topic_low,new SimpleStringSchema(),propertiesOutputKafka);
        lowKafkaOutputStream.addSink(kafkaProducerLow).name("sink to low kafka").setParallelism(5);
        FlinkKafkaProducer kafkaProducerExtent = new FlinkKafkaProducer(config.kafka_output_topic_extent,new SimpleStringSchema(),propertiesOutputKafka);
        extentKafkaOutputStream.addSink(kafkaProducerExtent).name("sink to extent kafka").setParallelism(5);

        FlinkKafkaProducer<String> traceKafkaProducer = getFlinkKafkaInteractor.getTraceKafka().ignoreFailuresAfterTransactionTimeout();
        traceKafkaOutputStream.addSink(traceKafkaProducer).name("sink to trace kafka").setParallelism(64);

        env.execute();
    }
}



