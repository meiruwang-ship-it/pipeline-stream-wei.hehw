package com.shopee.map.aggregate;

import com.alibaba.fastjson.JSON;
import com.shopee.map.control.ControlConst;
import com.shopee.map.aggregate.GetFlinkKafkaInteractor;
import com.shopee.map.demo.UserDemo;
import com.shopee.map.schema.MQSchema;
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
import org.apache.flink.api.python.shaded.org.apache.arrow.flatbuf.Int;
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

import java.util.ArrayList;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collector;

public class AggregateFlinkLocalMain {
    private static final Logger logger= LoggerFactory.getLogger(AggregateFlinkLocalMain.class);
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 开启checkpoint，使用EXACTLY_ONCE语义
        env.enableCheckpointing(30000l, CheckpointingMode.valueOf("EXACTLY_ONCE"));
        // table env 建立
        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env,bsSettings);

        AggregateConfig config = null;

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
                "    'fields.cost.max'='10'\n" +
                ")\n";
        tableEnv.executeSql(sqlTest);
        Table sourceTable = tableEnv.sqlQuery("select * from source_table");
        DataStream<Row> randomStream = tableEnv.toDataStream(sourceTable);

        // transform
        DataStream<String> sourceDataFrame = randomStream.map(t -> new UserDemo((Integer) t.getField(0), t.getFieldAs(1)))
                .name("covert to java object")
                .setParallelism(4)
                .map(t->{
                    String jsonUser = JSON.toJSONString(t);
                    if (t.getUserid() / 2 == 0 ) {
                        jsonUser = genControlMsg();
                    } else {
                        jsonUser = "bad_input_json";
                    }
                    return jsonUser;
                }).name("convert to jsonstring").setParallelism(6);


//        String m1 = genControlMsg();
//        String m2 = "bad";
//        ArrayList<String>  mlist = new ArrayList<String>(){};
//        mlist.add(m1);
//        mlist.add(m2);
//        DataStream<String> sourceDataFrame = env.fromElements(m1, m2);

        // transform
        DataStream<AggregateMessage> inputStream = sourceDataFrame.flatMap(new InputProcessFunction());
        DataStream<Tuple5<AggregateMessage, String, String, String, String>> recallStream = inputStream.flatMap(new RecallProcessFunction(true, null, true, false));
//        System.out.println("input_ok");
//        recallStream.print();



        // sink
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "di-kafkatest01-bg0-bootstrap01-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap02-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap03-telin-sg.data-infra.shopee.io:9093");
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");

        TableConfig tableConfig = tableEnv.getConfig();

//        String macPython = "/Users/jamestao.yang/opt/anaconda3/envs/py36/bin/python";
//        String linuxPython = "/ldap_home/jamestao.yang/tmp/tmp/pipeline_venv/bin/python";
//        String python = linuxPython;
//        tableConfig.getConfiguration().setString("python.client.executable", python);
//        tableConfig.getConfiguration().setString("python.executable", python);

        tableConfig.getConfiguration().setString("python.archives", "hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/pipeline_venv_v2.tgz");
        tableConfig.getConfiguration().setString("python.client.executable", "pipeline_venv_v2.tgz/pipeline_venv/bin/python");
        tableConfig.getConfiguration().setString("python.executable", "pipeline_venv_v2.tgz/pipeline_venv/bin/python");

//        TableResult ret = tableEnv.executeSql("create temporary function udf_len as 'shopee_poi_sim.shopee_poi_sim_udf.udf_len_2' language python");
        TableResult ret = tableEnv.executeSql("create temporary function cal_similarity_batch_udf as 'shopee_poi_sim.shopee_poi_sim_udf.cal_similarity_batch_udf' language python");

        Table table = tableEnv.fromDataStream(recallStream);
        tableEnv.createTemporaryView("demoTable", table);
//        System.out.println("table_ok");
//        tableEnv.executeSql("SHOW COLUMNS FROM demoTable").print();

        Table resultTable = tableEnv.sqlQuery("SELECT f0, IF(f4 = 'id', cal_similarity_batch_udf(f1,f2), '') as f1 FROM demoTable");
//        Table resultTable = tableEnv.sqlQuery("SELECT f0, f1, f2 FROM demoTable");
        DataStream<Row> simStream = tableEnv.toDataStream(resultTable);

        DataStream<AggregateMessage> resultStream = simStream.flatMap(new SimProcessFunction(true,null, true, false));

        DataStream<String > highKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.highLabel));
        DataStream<String > midKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.midLabel));
        DataStream<String > lowKafkaOutputStream = resultStream.flatMap(new OutputKafkaProcessFunction(AggregateConst.lowLable));


        FlinkKafkaProducer kafkaProducerHigh = new FlinkKafkaProducer(config.kafka_output_topic_high,new SimpleStringSchema(),properties);
        highKafkaOutputStream.addSink(kafkaProducerHigh).name("sink to high kafka").setParallelism(5);
        FlinkKafkaProducer kafkaProducerMid = new FlinkKafkaProducer(config.kafka_output_topic_mid,new SimpleStringSchema(),properties);
        midKafkaOutputStream.addSink(kafkaProducerMid).name("sink to mid kafka").setParallelism(5);
        FlinkKafkaProducer kafkaProducerLow = new FlinkKafkaProducer(config.kafka_output_topic_low,new SimpleStringSchema(),properties);
        lowKafkaOutputStream.addSink(kafkaProducerLow).name("sink to low kafka").setParallelism(5);





// 将 DataStream 结果打印到控制台


        env.execute();
    }

    public static String genControlMsg() {

        String trace_id = CommonUtil.getAlphaNumericString(16);
        String msg = "{\n" +
                "  \"producer\": \"control\",\n" +
                "  \"message_type\": \"aggregate_msg\",\n" +
                "  \"pp_id\": \"1663667181_2022-08-05318509636\",\n" +
                "  \"send_time\": \"1234556\",\n" +
                "  \"debug_info\": {\n" +
//                "    \"trace_id\": \"trace_id_1\"\n" +
                "    \"trace_id\": \"" + trace_id + "\"\n" +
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
