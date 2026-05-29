package com.shopee.map.aggregate;

import com.shopee.map.schema.TraceConfig;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.CheckpointingMode;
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

import java.util.Objects;
import java.util.Properties;

public class AggregateFlinkMain {
    private static final Logger logger= LoggerFactory.getLogger(AggregateFlinkMain.class);

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        TraceMsg trace = TraceMsg.newAggregateTraceMsg();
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
            env.getCheckpointConfig().setCheckpointTimeout(inv*60*1000/2);
        }

//        env.setParallelism(200);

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

        int processNumInTenSeconds = -1; // default, no limit
        String processNumInTenSecondsStr = cmdProperties.getProperty("processNumInTenSeconds");
        try {
            processNumInTenSeconds = Integer.parseInt(processNumInTenSecondsStr);
        }
        catch (Exception e) {
            trace.message_type = "parse_argument_processNumInTenSecondsStr_failed";
            trace.message_content = e.getMessage();
            trace.addEvent(trace.message_type, trace.message_content);
        }
        trace.addEvent("aggregate_argument", "processNumInTenSeconds, input: " + processNumInTenSecondsStr + ",  effective int value: " + processNumInTenSeconds);



        trace.writeEvents();

        com.shopee.map.aggregate.GetFlinkKafkaInteractor getFlinkKafkaInteractor = new GetFlinkKafkaInteractor(config);
        // control 输入
        FlinkKafkaConsumer<String> controlHighKafka = getFlinkKafkaInteractor.getHighKafka();
        FlinkKafkaConsumer<String> controlMidKafka = getFlinkKafkaInteractor.getMidKafka();
        FlinkKafkaConsumer<String> controlLowKafka = getFlinkKafkaInteractor.getLowKafka();

        controlHighKafka.setStartFromLatest();
        controlMidKafka.setStartFromLatest();
        controlLowKafka.setStartFromLatest();



        SingleOutputStreamOperator<AggregateMessage> standardHigh = env.addSource(controlHighKafka).flatMap(new InputProcessFunctionNew(AggregateConst.highLabel, processNumInTenSeconds, isTestEnv)).name("input_high");
        SingleOutputStreamOperator<AggregateMessage> standardMid = env.addSource(controlMidKafka).flatMap(new InputProcessFunctionNew(AggregateConst.midLabel, processNumInTenSeconds, isTestEnv)).name("input_mid");
        SingleOutputStreamOperator<AggregateMessage> standardLow = env.addSource(controlLowKafka).flatMap(new InputProcessFunctionNew(AggregateConst.lowLable, processNumInTenSeconds, isTestEnv)).name("input_low");

        System.out.println("init_main");


        // merge input
        DataStream<AggregateMessage> sourceDataFrame = standardHigh.union(standardMid, standardLow);;

        DataStream<AggregateMessage> recallPPStream = sourceDataFrame.flatMap(new RecallPPProcessFunction(isTestEnv, config)).name("recall_pp");
        DataStream<AggregateMessage> recallESStream = recallPPStream.flatMap(new RecallESProcessFunction(isTestEnv, config)).name("recall_es");
        DataStream<Tuple5<AggregateMessage, String, String, String, String >> recallStream = recallESStream.flatMap(new RecallProcessFunction(isTestEnv, config, true, false)).name("make_request_json");

        // sink
        Properties propertiesOutputKafka = new Properties();
        propertiesOutputKafka.setProperty("bootstrap.servers", config.kafka_output_bootstrap_servers);
        propertiesOutputKafka.setProperty("security.protocol", config.kafka_security_protocol);
        propertiesOutputKafka.setProperty("sasl.mechanism", config.kafka_sasl_mechanism);
        propertiesOutputKafka.setProperty("sasl.jaas.config", config.kafka_sasl_jaas_config);

        TableConfig tableConfig = tableEnv.getConfig();

        String hdfsBase = "hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/";
//        16 --> shopee_algo_deduplication-1.1.9
//        17 --> move init_match_pipeline to global
//        18 --> shopee_algo_deduplication-1.1.10
//        19 --> shopee_algo_deduplication-1.1.11
//        20 --> shopee_algo_deduplication-1.1.12
//        21 --> shopee_algo_deduplication-1.1.12, dict yt
//        22 --> shopee_algo_deduplication-1.1.13
//        24 --> shopee_algo_deduplication-1.1.17 support vn
//        25 --> shopee_algo_deduplication-1.1.19
//        26 --> shopee_algo_deduplication-1.1.20
//        27 --> shopee_algo_deduplication-1.1.21
        String python_env_name = "pipeline_venv_v22.tgz";
        String python_archives = hdfsBase + python_env_name;

        tableConfig.getConfiguration().setString("python.archives", python_archives);
        tableConfig.getConfiguration().setString("python.client.executable", python_env_name + "/pipeline_venv/bin/python");
        tableConfig.getConfiguration().setString("python.executable", python_env_name + "/pipeline_venv/bin/python");

        TableResult ret = tableEnv.executeSql("create temporary function cal_similarity_batch_udf as 'shopee_poi_sim.shopee_poi_sim_udf.cal_similarity_batch_udf' language python");

        Table table = tableEnv.fromDataStream(recallStream);
        tableEnv.createTemporaryView("simTable", table);

        Table resultTable = tableEnv.sqlQuery("SELECT f0, IF(f3 in ('ID', 'TH'), cal_similarity_batch_udf(f1,f2, f3), '') as f1 FROM simTable");
//        Table resultTable = tableEnv.sqlQuery("SELECT f0, cal_similarity_batch_udf(f1,f2, f3) as f1 FROM simTable");
        DataStream<Row> simStream = tableEnv.toDataStream(resultTable);

        DataStream<AggregateMessage> resultStream = simStream.flatMap(new SimProcessFunction(isTestEnv, config, true, false)).name("process_similarity_result");

        DataStream<String > highKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.highLabel)).name("data_sink_to_high");
        DataStream<String > midKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.midLabel)).name("data_sink_to_mid");
        DataStream<String > lowKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.lowLable)).name("data_sink_to_low");
        DataStream<String > traceKafkaOutputStream = resultStream.flatMap(new OutputKafkaForTraceFunction(AggregateConst.lowLable)).name("data_sink_trace_to_kafka");




        FlinkKafkaProducer kafkaProducerHigh = new FlinkKafkaProducer(config.kafka_output_topic_high,new SimpleStringSchema(),propertiesOutputKafka);
        highKafkaOutputStream.addSink(kafkaProducerHigh).name("sink to high kafka").setParallelism(5);
        FlinkKafkaProducer kafkaProducerMid = new FlinkKafkaProducer(config.kafka_output_topic_mid,new SimpleStringSchema(),propertiesOutputKafka);
        midKafkaOutputStream.addSink(kafkaProducerMid).name("sink to mid kafka").setParallelism(5);
        FlinkKafkaProducer kafkaProducerLow = new FlinkKafkaProducer(config.kafka_output_topic_low,new SimpleStringSchema(),propertiesOutputKafka);
        lowKafkaOutputStream.addSink(kafkaProducerLow).name("sink to low kafka").setParallelism(5);


        FlinkKafkaProducer<String> traceKafkaProducer = getFlinkKafkaInteractor.getTraceKafka();
        traceKafkaOutputStream.addSink(traceKafkaProducer).name("sink to trace kafka");


//        DataStream<String > highAccessKafkaOutputStream = resultStream.flatMap(new OutputKafkaForAccessProcessFunction(AggregateConst.highLabel, config)).name("sink_to_high_access");
//        DataStream<String > midAccessKafkaOutputStream = resultStream.flatMap(new OutputKafkaForAccessProcessFunction(AggregateConst.midLabel, config)).name("sink_to_mid_access");
//        DataStream<String > lowAccessKafkaOutputStream = resultStream.flatMap(new OutputKafkaForAccessProcessFunction(AggregateConst.lowLable, config)).name("sink_to_low_access");
//
//
//        Properties propertiesOutputKafkaForAccess = new Properties();
//        propertiesOutputKafkaForAccess.setProperty("bootstrap.servers", config.access_kafka_input_cluster);
//        propertiesOutputKafkaForAccess.setProperty("security.protocol", config.kafka_security_protocol);
//        propertiesOutputKafkaForAccess.setProperty("sasl.mechanism", config.kafka_sasl_mechanism);
//        propertiesOutputKafkaForAccess.setProperty("sasl.jaas.config", config.access_kafka_input_topic_sasl_jaas_config);
//
//        FlinkKafkaProducer kafkaProducerHighForAccess  = new FlinkKafkaProducer(config.access_kafka_input_topic_high,new SimpleStringSchema(),propertiesOutputKafkaForAccess);
//        highAccessKafkaOutputStream.addSink(kafkaProducerHighForAccess).name("sink to high access kafka").setParallelism(5);
//        FlinkKafkaProducer kafkaProducerMidForAccess  = new FlinkKafkaProducer(config.access_kafka_input_topic_mid,new SimpleStringSchema(),propertiesOutputKafkaForAccess);
//        midAccessKafkaOutputStream.addSink(kafkaProducerMidForAccess).name("sink to mid access kafka").setParallelism(5);
//        FlinkKafkaProducer kafkaProducerLowForAccess  = new FlinkKafkaProducer(config.access_kafka_input_topic_low,new SimpleStringSchema(),propertiesOutputKafkaForAccess);
//        lowAccessKafkaOutputStream.addSink(kafkaProducerLowForAccess).name("sink to low acess kafka").setParallelism(5);

//        DataStream<String > traceKafkaOutputStream = resultStream.flatMap(new TraceKafkaProcessFunction());
//        FlinkKafkaProducer traceKafkaProducer = new FlinkKafkaProducer(config.kafka_trace_topic_high,new SimpleStringSchema(),properties);
//        traceKafkaOutputStream.addSink(traceKafkaProducer).name("send trace to kafka").setParallelism(5);

        env.execute();
    }
}
