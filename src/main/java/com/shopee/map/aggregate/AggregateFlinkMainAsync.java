package com.shopee.map.aggregate;

import com.alibaba.fastjson.JSON;
import com.google.gson.Gson;
import com.shopee.map.control.ControlConst;
import com.shopee.map.aggregate.GetFlinkKafkaInteractor;
import com.shopee.map.demo.UserDemo;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceConfig;
import com.shopee.map.schema.TraceMsg;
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

public class AggregateFlinkMainAsync {
    private static final Logger logger= LoggerFactory.getLogger(AggregateFlinkMain.class);

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();



        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties cmdProperties = parameterTool.getProperties();
        String istestEnvParamter = cmdProperties.getProperty("isTestEnv");
        boolean isTestEnv = Objects.equals(istestEnvParamter,"true");

        String turnOnCK = cmdProperties.getProperty("turnOnCK");
        boolean isTurnOnCK = Objects.equals(turnOnCK,"true");

        TraceMsg.InitTrace(isTestEnv);
        TraceMsg trace = TraceMsg.newAggregateTraceMsg();
        trace.addEvent("aggregate_module_init", "");
        trace.message_type = "aggregate_flink_arguments";
        trace.message_content = GsonUtil.BeanToJson(args);
        trace.addEvent(trace.message_type, trace.message_content);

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
        if (isTestEnv) {
            env.setParallelism(50);
        }

        // table env 建立
        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env,bsSettings);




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
        DataStream<Tuple2<AggregateMessage, AggregateMessage>> recallESStreamAsync = AsyncDataStream.orderedWait(recallPPStream, new RecallESProcessFunctionAsync(isTestEnv, config), 45000, TimeUnit.MILLISECONDS, 100).name("recall_es_async");
//        DataStream<Tuple2<AggregateMessage, AggregateMessage>> recallESStreamAsync = AsyncDataStream.unorderedWait(recallPPStream, new RecallESProcessFunctionAsync(isTestEnv, config), 2000, TimeUnit.MILLISECONDS, 1000).name("recall_es_async");
        DataStream<AggregateMessage> recallESStream = recallESStreamAsync.flatMap(new RecallESProcessFunctionAsyncAdapter()).name("").name("async_adapter");
//        DataStream<AggregateMessage> recallMilvusStream = recallESStream.flatMap(new RecallMilvusProcessFunction(isTestEnv, config)).name("").name("recall_milvus");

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


//        site-packages_10.zip： site-packages_10_1.zip, 切换flink 1.17 后的首个正常版本
//        site-packages_10.zip： site-packages_10_7.zip, 1.4.1， 支持br
//        site-packages_10.zip： site-packages_10_8.zip, 1.4.3
//        site-packages_10.zip： site-packages_10_9.zip, 1.4.4, python3.9
//        site-packages_10.zip： site-packages_10_11.zip, 1.4.5, python3.9, poi_udf 增加了异常保护
//        site-packages_10.zip： site-packages_10_12.zip, 1.4.6, python3.9
//        site-packages_10.zip： site-packages_10_13.zip, 1.4.7, python3.9
//        site-packages_10.zip： site-packages_10_14.zip, 1.4.8, python3.9, update: udf has bug, dont use it
//        site-packages_10.zip： site-packages_10_15.zip, 1.4.9, python3.9
//        site-packages_10.zip： site-packages_10_16.zip, 2.1.5, python3.9 has bug, id not work(maybe my th)
//        site-packages_10.zip： site-packages_10_17.zip, 2.1.6, python3.9
//        site-packages_10.zip： site-packages_10_18.zip, 2.1.8, python3.9
//        site-packages_10.zip： site-packages_10_19.zip, 2.1.10, python3.9
//        site-packages_10.zip： site-packages_10_20.zip, 2.1.11, python3.9, 调整了vn 接口，按照id方式控制是否使用大模型
//        site-packages_10.zip： site-packages_10_22.zip, 2.1.13, python3.9, 增加了一些坐标数据格式的转换等


//        tableConfig.getConfiguration().setString("python.client.executable", "/usr/bin/python3.7");
        tableConfig.getConfiguration().setString("python.client.executable", "/opt/miniconda2/bin/python3.9");
        tableConfig.getConfiguration().setString("python.executable", "/opt/miniconda2/bin/python3.9");
//        tableConfig.getConfiguration().setString("python.files", "hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/site-packages_10.zip,hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/pip_1.zip,hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/site-packages_64_3.zip");
        tableConfig.getConfiguration().setString("python.files", "hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/site-packages_10.zip");

        TableResult ret = tableEnv.executeSql("create temporary function cal_similarity_batch_udf as 'shopee_poi_sim.shopee_poi_sim_udf.cal_similarity_batch_udf' language python");
        ret = tableEnv.executeSql("create temporary function cal_similarity_batch_udf_bypass_model as 'shopee_poi_sim.shopee_poi_sim_udf.cal_similarity_batch_udf_bypass_model' language python");
//        ret = tableEnv.executeSql("create temporary function udf_sleep as 'shopee_poi_sim.shopee_poi_sim_udf.udf_sleep' language python");

        Table table = tableEnv.fromDataStream(recallStream);
        tableEnv.createTemporaryView("simTable", table);

//        f3 is region to udf, so ph_risk --> ph, f4 is AggregateMessage.region, so can be ph or ph_risk
        Table resultTable;
        if (config.bypass_udf_model) {
//            resultTable = tableEnv.sqlQuery("SELECT f0, IF(f4 in ('ID', 'TH', 'VN', 'PH_Risk', 'MY', 'PH', 'BR'), cal_similarity_batch_udf_bypass_model(f1,f2, f3), '') as f1 FROM simTable");
            resultTable = tableEnv.sqlQuery("SELECT f0, IF(f4 in ('ID', 'TH', 'VN', 'PH_Risk', 'MY', 'BR', 'PH'), cal_similarity_batch_udf_bypass_model(f1,f2, f3), '') as f1 FROM simTable");
        }else {
            resultTable = tableEnv.sqlQuery("SELECT f0, IF(f4 in ('ID', 'TH', 'VN', 'PH_Risk', 'MY', 'PH', 'BR', 'PH'), cal_similarity_batch_udf(f1,f2, f3), '') as f1 FROM simTable");
        }

//        这是为了模拟测试udf超时情况下flink崩溃的case
//        resultTable = tableEnv.sqlQuery("SELECT f0, IF(f4 in ('ID', 'TH', 'VN', 'PH_Risk', 'MY'), udf_sleep('" + udf_sleep + "'), '') as f1 FROM simTable");


//        Table resultTable = tableEnv.sqlQuery("SELECT f0, cal_similarity_batch_udf(f1,f2, f3) as f1 FROM simTable");
        DataStream<Row> simStream = tableEnv.toDataStream(resultTable);

        DataStream<AggregateMessage> resultStream = simStream.flatMap(new SimProcessFunction(isTestEnv, config, true, false)).name("process_similarity_result");

        if (config.enable_vector) {
            DataStream<AggregateMessage> recallMilvusStream = resultStream.flatMap(new RecallMilvusProcessFunction(isTestEnv, config)).name("recall_milvus");
            DataStream<Tuple5<AggregateMessage, String, String, String, String>> recallStream2 = recallMilvusStream.flatMap(new RecallProcessFunction(isTestEnv, config, false, true)).name("make_request_json_2");
            Table table2 = tableEnv.fromDataStream(recallStream2);
            tableEnv.createTemporaryView("simTable2", table2);

//        f3 is region to udf, so ph_risk --> ph, f4 is AggregateMessage.region, so can be ph or ph_risk
            Table resultTable2;
            if (config.bypass_udf_model) {
                resultTable2 = tableEnv.sqlQuery("SELECT f0, IF(f4 in ('ID', 'TH', 'VN', 'PH_Risk', 'MY', 'BR'), cal_similarity_batch_udf_bypass_model(f1,f2, f3), '') as f1 FROM simTable2");
            }else {
                resultTable2 = tableEnv.sqlQuery("SELECT f0, IF(f4 in ('ID', 'TH', 'VN', 'PH_Risk', 'MY', 'BR'), cal_similarity_batch_udf(f1,f2, f3), '') as f1 FROM simTable2");
            }
            DataStream<Row> simStream2 = tableEnv.toDataStream(resultTable2);

            resultStream = simStream2.flatMap(new SimProcessFunction(isTestEnv, config, false, true)).name("process_similarity_result_2");
        }

        DataStream<String > highKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.highLabel)).name("data_sink_to_high");
        DataStream<String > midKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.midLabel)).name("data_sink_to_mid");
        DataStream<String > lowKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.lowLable)).name("data_sink_to_low");
        DataStream<String > extentKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AccessUtil.statLable)).name("data_sink_to_extent");
        DataStream<String > traceKafkaOutputStream = resultStream.flatMap(new OutputKafkaForTraceFunction(AggregateConst.lowLable)).name("data_sink_trace_to_kafka");



        FlinkKafkaProducer kafkaProducerHigh = new FlinkKafkaProducer(config.kafka_output_topic_high,new SimpleStringSchema(),propertiesOutputKafka);
        highKafkaOutputStream.addSink(kafkaProducerHigh).name("sink to high kafka").setParallelism(10);
        FlinkKafkaProducer kafkaProducerMid = new FlinkKafkaProducer(config.kafka_output_topic_mid,new SimpleStringSchema(),propertiesOutputKafka);
        midKafkaOutputStream.addSink(kafkaProducerMid).name("sink to mid kafka").setParallelism(10);
        FlinkKafkaProducer kafkaProducerLow = new FlinkKafkaProducer(config.kafka_output_topic_low,new SimpleStringSchema(),propertiesOutputKafka);
        lowKafkaOutputStream.addSink(kafkaProducerLow).name("sink to low kafka").setParallelism(10);
        FlinkKafkaProducer kafkaProducerExtent = new FlinkKafkaProducer(config.kafka_output_topic_extent,new SimpleStringSchema(),propertiesOutputKafka);
        extentKafkaOutputStream.addSink(kafkaProducerExtent).name("sink to extent kafka").setParallelism(60);

        FlinkKafkaProducer<String> traceKafkaProducer = getFlinkKafkaInteractor.getTraceKafka().ignoreFailuresAfterTransactionTimeout();
        traceKafkaOutputStream.addSink(traceKafkaProducer).name("sink to trace kafka").setParallelism(64);

        env.execute();
    }
}



