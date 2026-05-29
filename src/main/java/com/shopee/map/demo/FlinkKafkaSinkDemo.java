package com.shopee.map.demo;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import com.alibaba.fastjson.JSON;

import java.util.Properties;

public class FlinkKafkaSinkDemo {
    public static void main(String[] args) throws Exception {
        // datastream env建立
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 开启checkpoint，使用EXACTLY_ONCE语义
        env.enableCheckpointing(30000l, CheckpointingMode.valueOf("EXACTLY_ONCE"));
        // table env 建立
        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tabEnv = StreamTableEnvironment.create(env,bsSettings);

        // source
        final String sqlTest = "CREATE TABLE source_table (\n" +
                "    user_id INT,\n" +
                "    cost DOUBLE,\n" +
                "    ts AS localtimestamp,\n" +
                "    WATERMARK FOR ts AS ts\n" +
                ") WITH (\n" +
                "    'connector' = 'datagen',\n" +
                "    'rows-per-second'='5',\n" +
                "    'fields.user_id.kind'='random',\n" +
                "    'fields.user_id.min'='1',\n" +
                "    'fields.user_id.max'='10',\n" +
                "    'fields.cost.kind'='random',\n" +
                "    'fields.cost.min'='1',\n" +
                "    'fields.cost.max'='100'\n" +
                ")\n";
        tabEnv.executeSql(sqlTest);
        Table sourceTable = tabEnv.sqlQuery("select * from source_table");
        DataStream<Row> sourceDataFrame = tabEnv.toDataStream(sourceTable);
        sourceDataFrame.print("what");

        // transform
//        DataStream<String> resDataStream = sourceDataFrame.map(t -> new UserDemo((Integer) t.getField(0), t.getFieldAs(1)))
//                .name("covert to java object")
//                .setParallelism(4)
//                .map(t->{
//                    String jsonUser = JSON.toJSONString(t);
//                    jsonUser = genControlMsg();
//                    return jsonUser;
//                }).name("convert to jsonstring").setParallelism(6);
//
//        // sink
//        Properties properties = new Properties();
//        properties.setProperty("bootstrap.servers", "di-kafkatest01-bg0-bootstrap01-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap02-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap03-telin-sg.data-infra.shopee.io:9093");
//        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
//        properties.setProperty("sasl.mechanism", "PLAIN");
//        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");
//
//        final String topic = "map.poi_real_time_process_test";
//        FlinkKafkaProducer kafkaProducer = new FlinkKafkaProducer(topic,new SimpleStringSchema(),properties);
//        resDataStream.addSink(kafkaProducer).name("sink to kafka").setParallelism(5);

        env.execute("sink kafka demo");

    }

    public static String genControlMsg() {

        String msg = "{\n" +
                "  \"producer\": \"control\",\n" +
                "  \"message_type\": \"aggregate_msg\",\n" +
                "  \"pp_id\": \"1663667181_2022-08-05318509636\",\n" +
                "  \"send_time\": \"1234556\",\n" +
                "  \"debug_info\": {\n" +
                "    \"trace_id\": \"trace_id_1\"\n" +
                "  },\n" +
                "  \"control_info\": {\n" +
                "    \"ControlAggregateSchema\": {\n" +
                "      \"pp_id\": \"1663667181_2022-08-05318509636\",\n" +
                "      \"reverse_index_ids\": [\n" +
                "        \"reverse_1\",\n" +
                "        \"reverse_2\"\n" +
                "      ]\n" +
                "    }\n" +
                "  }\n" +
                "}";
        return msg;
    }
}
