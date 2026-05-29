package com.shopee.map.dashboard;

import com.shopee.map.access.InputMessage;
import com.shopee.map.aggregate.AggregateConfig;
import com.shopee.map.aggregate.Init;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.StatisticSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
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
import java.util.*;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/11/30 10:57
 */
public class FlinkKafkaFunctionTest {

    private static final Logger logger = LoggerFactory.getLogger(FlinkKafkaFunctionTest.class);

    public static void main(String[] args) throws Exception {
        // ToDo 0.env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 开启checkpoint，使用EXACTLY_ONCE语义
        env.enableCheckpointing(30000l, CheckpointingMode.valueOf("EXACTLY_ONCE"));
        env.setParallelism(50);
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
        properties.setProperty("bootstrap.servers", "di-kafkatest01-bg0-bootstrap01-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap02-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap03-telin-sg.data-infra.shopee.io:9093");
        properties.setProperty("group.id", "map_poi_test");
        properties.setProperty("max.poll.records", "20");
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");

        final String topic1 = "map_poi.statistic_high_priority_test";
        FlinkKafkaConsumer<String> kafkaConsummer = new FlinkKafkaConsumer<>(topic1, new SimpleStringSchema(), properties);
        kafkaConsummer.setStartFromLatest();

        DataStream<String> sourceDatastream = env.addSource(kafkaConsummer)
                .name("connnect kafka");

        // 创建基于process time的滚动时间窗口
        sourceDatastream
                .flatMap((FlatMapFunction<String, StatisticSchema.MysqlSchema>) (s, collector) -> {
                    logger.error(s);
                    TraceMsg mq = GsonUtil.GsonToBean(s, TraceMsg.class);
                    if (null == mq) {
                        return;
                    }
                    List<StatisticSchema.MysqlSchema> mysqlSchemas = msgTransList(mq);
                    if (!mysqlSchemas.isEmpty()) {
                        mysqlSchemas.forEach(collector::collect);
                    }
                }).returns(StatisticSchema.MysqlSchema.class)
                .filter(Objects::nonNull)
                .keyBy(new KeySelector<StatisticSchema.MysqlSchema, StatisticSchema.Key>() {
                    @Override
                    public StatisticSchema.Key getKey(StatisticSchema.MysqlSchema schema) throws Exception {
                        logger.error("获取key : " + GsonUtil.BeanToJson(schema.transKey()));
                        return schema.transKey();
                    }
                })
                .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
                .aggregate(new ProduceNumAggregateFunction(), new ProduceNumWindowFunction())
                .addSink(new MysqlOperation.HandleDataNum()).name("开启数据库写入");

        env.execute();
    }

    private static List<StatisticSchema.MysqlSchema> msgTransList(TraceMsg traceMsg) {
        List<StatisticSchema.MysqlSchema> list = new ArrayList<>();
        Set<String> errorCode = new HashSet<>();
        if (null != traceMsg.error_code_set && !traceMsg.error_code_set.isEmpty()) {
            errorCode.addAll(traceMsg.error_code_set);
        }
        errorCode.add("TOTAL");
        for (String s : errorCode) {
            String module = traceMsg.producer;
            StatisticSchema.MysqlSchema mysqlSchema = new StatisticSchema.MysqlSchema();
            mysqlSchema.setModule(module);
            mysqlSchema.setVersionId(traceMsg.version);
            mysqlSchema.setErrorCode(s);
            String dateStr = Instant.ofEpochMilli(traceMsg.end_time).atZone(ZoneId.systemDefault()).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"));
            mysqlSchema.setDateStr(dateStr);
            mysqlSchema.setSource("test");
            list.add(mysqlSchema);
        }
        return list;
    }
}
