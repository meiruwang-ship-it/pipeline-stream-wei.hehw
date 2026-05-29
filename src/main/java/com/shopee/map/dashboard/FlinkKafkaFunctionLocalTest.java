package com.shopee.map.dashboard;

import com.shopee.map.aggregate.AggregateConfig;
import com.shopee.map.aggregate.Init;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.StatisticSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Objects;
import java.util.Properties;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/12/07 17:55
 */
public class FlinkKafkaFunctionLocalTest {

    private static final Logger logger = LoggerFactory.getLogger(FlinkKafkaFunctionLocalTest.class);

    public static void main(String[] args) throws Exception {
        // ToDo 0.env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(70);
        // 开启checkpoint，使用EXACTLY_ONCE语义
        env.enableCheckpointing(30000l, CheckpointingMode.valueOf("EXACTLY_ONCE"));
        // table env 建立
        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, bsSettings);
        // 配置信息
        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties cmdProperties = parameterTool.getProperties();
        String traceConfigFile = cmdProperties.getProperty("traceConfigFile");
        Init.initTraceConfig(traceConfigFile);

        AggregateConfig config = Init.config;

        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafka_trace_server);
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty("group.id", "map_poi_test1");
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");

        String topic1 = "map_poi.statistic_high_priority_test";
        FlinkKafkaConsumer<String> kafkaConsummer = new FlinkKafkaConsumer<>(topic1, new SimpleStringSchema(), properties);
        kafkaConsummer.setStartFromLatest();

        DataStream<String> sourceDatastream = env.addSource(kafkaConsummer)
                .name("connnect kafka");

        sourceDatastream.flatMap((FlatMapFunction<String, StatisticSchema.MysqlSchema>) (s, collector) -> {
                    logger.error(s);
                    TraceMsg mq = GsonUtil.GsonToBean(s, TraceMsg.class);
                    if (null == mq) {
                        return;
                    }
                    StatisticSchema.MysqlSchema mysqlSchema = msgTrans(mq);
                    collector.collect(mysqlSchema);
                }).returns(StatisticSchema.MysqlSchema.class)
                .filter(Objects::nonNull)
                .name("convert to MysqlSchema")
                .addSink(new MysqlOperation.HandleDataNum())
                .name("handle mysql");
//                .process(new JoinHbaseReadFunction())
//                .name("connect hbase");

        env.execute();
    }

    public static StatisticSchema.MysqlSchema msgTrans(TraceMsg traceMsg) {
        StatisticSchema.MysqlSchema mysqlSchema = new StatisticSchema.MysqlSchema();
        mysqlSchema.setModule(traceMsg.producer);
        mysqlSchema.setVersionId(traceMsg.version);
        mysqlSchema.setErrorCodes(traceMsg.error_code_set);
        mysqlSchema.setSource("test");
        String dateStr = Instant.ofEpochMilli(traceMsg.end_time).atZone(ZoneId.systemDefault()).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"));
        mysqlSchema.setDateStr(dateStr);
//        MQSchema mq = GsonUtil.GsonToBean(traceMsg.raw_message, MQSchema.class);
//        if(null != mq){

//        }
        return mysqlSchema;
    }
}
