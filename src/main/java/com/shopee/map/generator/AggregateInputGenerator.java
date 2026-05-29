package com.shopee.map.generator;

import com.shopee.map.access.InputMessage;
import com.shopee.map.schema.*;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Locale;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import com.shopee.map.schema.ControlMQSchema.ControlAggregateSchema;


public class AggregateInputGenerator {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 开启checkpoint，使用EXACTLY_ONCE语义
        // table env 建立
        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env,bsSettings);
        SimpleDateFormat format = new SimpleDateFormat("yyyyMMdd-HHmm");
        final String version = "aggregate_test_" + format.format(new Date());



        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));
        env.setParallelism(100);

        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties paras = parameterTool.getProperties();

        boolean outputToProdTopic = "true".equals(paras.getProperty("outputToProdTopic").toLowerCase(Locale.ROOT));
        boolean readFromProdHbase = "true".equals(paras.getProperty("readFromProdHbase").toLowerCase(Locale.ROOT));
        String targetRegion = paras.getProperty("targetRegion").toUpperCase(Locale.ROOT);


        Properties properties = new Properties();
        String topic = "";


// only support sending data to test env topic
        if(outputToProdTopic){
//            send to prod env
//            topic = "map_poi_pp_low_priority";
//            properties.setProperty("bootstrap.servers", "di-kafka-at01-bg1-bootstrap01-airtrunk-sg.data-infra.shopee.io:9093,di-kafka-at01-bg1-bootstrap02-airtrunk-sg.data-infra.shopee.io:9093,di-kafka-at01-bg1-bootstrap03-airtrunk-sg.data-infra.shopee.io:9093");
//            properties.setProperty("max.poll.records","20");
//            properties.setProperty("security.protocol", "SASL_PLAINTEXT");
//            properties.setProperty("sasl.mechanism", "PLAIN");
//            properties.setProperty("sasl.jaas.config","org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");
        }else{
//            send to test env kafka topic
            topic = "map_poi.control_low_priority_test";
            properties.setProperty("bootstrap.servers", "di-kafkatest01-bg0-bootstrap01-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap02-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap03-telin-sg.data-infra.shopee.io:9093");
            properties.setProperty("max.poll.records","20");
            properties.setProperty("security.protocol", "SASL_PLAINTEXT");
            properties.setProperty("sasl.mechanism", "PLAIN");
            properties.setProperty("sasl.jaas.config","org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");
        }

        FlinkKafkaProducer<String> stringFlinkKafkaProducer = new FlinkKafkaProducer<String>(
                topic,
                new SimpleStringSchema(),
                properties
                );


        String createSourceTemp = "";

        if (readFromProdHbase){
//             read data from prod env hbase
            createSourceTemp = "" +  // This is Flink dialect
                    "CREATE TEMPORARY TABLE source_table (" +  // Create a temp table in RAM using Flink SQl
                    // Rowkey, family name and filed name should be the same to the HBase table
                    "    id STRING\n" +  // Note that id is a String, an error will occur if set to Int
                    "    ,s ROW<info STRING>\n" +
                    "    ,PRIMARY KEY (id) NOT ENFORCED\n" +
                    ") WITH (\n" +
                    "    'connector' = 'hbase-1.4',\n" +  // Corresponding to the HBase version
                    "    'table-name' = 'MAP:map_poi__pp_layer',\n" +  // HBase table name
                    "    'zookeeper.znode.parent' = '/shopee-hbase',\n" +
                    "    'properties.hbase.security.authentication' = 'DIGEST',\n" +
                    "    'properties.hbase.authentication.password' = 'R7Lip323U7wy',\n" +
                    "    'zookeeper.quorum' = 'hbase937.prod.data-infra.shopee.io,hbase938.prod.data-infra.shopee.io,hbase939.prod.data-infra.shopee.io'\n" +
                    ")";
        }else{
//            read data from test env hbase
            createSourceTemp = "" +  // This is Flink dialect
                    "CREATE TEMPORARY TABLE source_table (" +  // Create a temp table in RAM using Flink SQl
                    // Rowkey, family name and filed name should be the same to the HBase table
                    "    id STRING\n" +  // Note that id is a String, an error will occur if set to Int
                    "    ,s ROW<info STRING>\n" +
                    "    ,PRIMARY KEY (id) NOT ENFORCED\n" +
                    ") WITH (\n" +
                    "    'connector' = 'hbase-1.4',\n" +  // Corresponding to the HBase version
                    "    'table-name' = 'TEST:map_poi__pp_layer',\n" +  // HBase table name
                    "    'zookeeper.znode.parent' = '/dev-hbase',\n" +
                    "    'properties.hbase.security.authentication' = 'DIGEST',\n" +
                    "    'properties.hbase.authentication.password' = 'R7Lip323U7wy',\n" +
                    "    'zookeeper.quorum' = 'hbase00C-test.data-infra.shopee.io,hbase00D-test.data-infra.shopee.io,hbase00E-test.data-infra.shopee.io'\n" +
                    ")";
        }


        tableEnv.executeSql(createSourceTemp);


        Table sourceTable = tableEnv.sqlQuery("select id , s.info from source_table");

        DataStream<Row> rowDataStream = tableEnv.toDataStream(sourceTable);

        DataStream<Tuple2<String,String>> pps = rowDataStream.flatMap(new FlatMapFunction<Row, Tuple2<String,String>>() {
            @Override
            public void flatMap(Row row, Collector<Tuple2<String,String>> collector) throws Exception {
                collector.collect(Tuple2.of(row.getFieldAs(0),row.getFieldAs(1)));
            }
        });

        DataStream<String> mqSchema = pps.flatMap(new FlatMapFunction<Tuple2<String,String>, String>() {
            @Override
            public void flatMap(Tuple2<String, String> tuple2, Collector<String> collector) throws Exception {
                String id = tuple2.getField(0);
                String pp_json = tuple2.getField(1);
                PPSchema pp = GsonUtil.GsonToBean(pp_json, PPSchema.class);
                String region = pp.getAdmin_info().getAdmin_division().getRegion();
                if (!targetRegion.equals(region)){
                    return;
                }
                if (pp.getExtra_info().containsKey("filtered")) {
                    return;
                }
                String source = pp.getCommon_info().getSource_name();
                String trace_id = UUID.randomUUID().toString();
                TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_CONTROL);
                traceMsg.pp_id = id;
                traceMsg.priority = AccessUtil.lowLable;
                traceMsg.version = version;
                traceMsg.trace_id = trace_id;
                traceMsg.region = region;
                traceMsg.raw_message = GsonUtil.BeanToJson(new InputMessage(source,version,region));

                MQSchema mq = new MQSchema();
                mq.setPp_id(id);
                mq.setProducer(Producer.CONTROL);
                mq.setRegion(pp.getAdmin_info().getAdmin_division().getRegion());
                mq.setSend_time(System.currentTimeMillis()/1000);
                mq.setMessage_type(AccessUtil.TestAGGModule);
                mq.setRaw_msg(pp_json);

                DebugSchema debugSchema = new DebugSchema(trace_id, version);
                mq.setDebug_info(debugSchema);

                ControlAggregateSchema controlAggregateSchema = new ControlAggregateSchema(id, null);
                ControlMQSchema controlMQSchema = new ControlMQSchema(controlAggregateSchema);
                mq.setControl_info(controlMQSchema);

                traceMsg.addErrorCode("AggregateInputGenerator");
                traceMsg.addEvent("pp data",GsonUtil.BeanToJson(pp));
                traceMsg.writeEvents();

                collector.collect(GsonUtil.BeanToJson(mq));
            }
        }).name("trans to mqSchema");

        mqSchema.addSink(stringFlinkKafkaProducer).name("sink to low kafka").setParallelism(100);

        env.execute("AggregateInputGenerator");

    }
}