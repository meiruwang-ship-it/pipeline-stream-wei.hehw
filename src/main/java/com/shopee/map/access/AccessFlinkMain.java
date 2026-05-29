package com.shopee.map.access;


import com.shopee.map.utils.AccessUtil;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class AccessFlinkMain {
    private static final Logger logger= LoggerFactory.getLogger(AccessFlinkMain.class);
    public static void main(String[] args) throws Exception {
        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties properties = parameterTool.getProperties();
        boolean isTestEnv = Objects.equals(properties.getProperty("isTestEnv"), "true");

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getConfig().setGlobalJobParameters(parameterTool);
        // 检查点间隔时间为1min
        env.getCheckpointConfig().setCheckpointInterval(1*60*1000);
        // 检查点超时时间为20min
        env.getCheckpointConfig().setCheckpointTimeout(20*60*1000);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));
        env.setParallelism(180);

        AccessConfig accessConfig = AccessConfig.getInstance(isTestEnv);
        GetFlinkKafkaInteractor flinkKafkaInter = new GetFlinkKafkaInteractor(accessConfig);

        // access 输入
        FlinkKafkaConsumer<String> accessHighKafka = flinkKafkaInter.getInputHighKafka();
        FlinkKafkaConsumer<String> accessMidKafka = flinkKafkaInter.getInputMidKafka();
        FlinkKafkaConsumer<String> accessLowKafka = flinkKafkaInter.getInputLowKafka();

        accessHighKafka.setStartFromLatest();
        accessMidKafka.setStartFromLatest();
        accessLowKafka.setStartFromLatest();

        // 给accessHighKafka增加kafka消费限速功能，每秒钟只处理800
        // 通过rebalance后加RateLimiter实现
        SingleOutputStreamOperator<InputMessage> standardHigh = env
                .addSource(accessHighKafka)
                .flatMap(new RichFlatMapFunction<String, String>() {
                    // Guava RateLimiter
                    private transient com.google.common.util.concurrent.RateLimiter rateLimiter;
                    @Override
                    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
                        // 每秒800条，200*4
                        rateLimiter = com.google.common.util.concurrent.RateLimiter.create(4.0);
                    }
                    @Override
                    public void flatMap(String value, Collector<String> out) throws Exception {
                        rateLimiter.acquire();
                        out.collect(value);
                    }
                })
                .flatMap(new ODSInputProcessFunction(AccessUtil.highLabel, isTestEnv))
                .name("accessHighKafka_rate_limit");

        // 给accessMidKafka增加kafka消费限速功能，每秒钟只处理800
        SingleOutputStreamOperator<InputMessage> standardMid = env
                .addSource(accessMidKafka)
                .flatMap(new RichFlatMapFunction<String, String>() {
                    // Guava RateLimiter
                    private transient com.google.common.util.concurrent.RateLimiter rateLimiter;
                    @Override
                    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
                        // 每秒800条，200*4
                        rateLimiter = com.google.common.util.concurrent.RateLimiter.create(4.0);
                    }
                    @Override
                    public void flatMap(String value, Collector<String> out) throws Exception {
                        rateLimiter.acquire();
                        out.collect(value);
                    }
                })
                .flatMap(new ODSInputProcessFunction(AccessUtil.midLabel, isTestEnv))
                .name("accessMidKafka_rate_limit");

        // 给accessLowKafka增加kafka消费限速功能，每秒钟只处理800
        SingleOutputStreamOperator<InputMessage> standardLow = env
                .addSource(accessLowKafka)
                .flatMap(new RichFlatMapFunction<String, String>() {
                    // Guava RateLimiter
                    private transient com.google.common.util.concurrent.RateLimiter rateLimiter;
                    @Override
                    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
                        // 每秒100条
                        rateLimiter = com.google.common.util.concurrent.RateLimiter.create(4.0);
                    }
                    @Override
                    public void flatMap(String value, Collector<String> out) throws Exception {
                        rateLimiter.acquire();
                        out.collect(value);
                    }
                })
                .flatMap(new ODSInputProcessFunction(AccessUtil.lowLable, isTestEnv))
                .name("accessLowKafka_rate_limit");

        DataStream<InputMessage> sourceDataFrame = standardHigh.union(standardMid, standardLow);
        // union()：适合合并相同类型的流，简单高效，但不保证处理顺序。
        SingleOutputStreamOperator<com.shopee.map.access.InputMessage> sourceDataFrame1 = sourceDataFrame.flatMap(new RichFlatMapFunction<com.shopee.map.access.InputMessage, com.shopee.map.access.InputMessage>() {
            @Override
            public void open(Configuration parameters) throws Exception {
                ODSHbase.Init(isTestEnv);
            }
            @Override
            public void flatMap(com.shopee.map.access.InputMessage inputMessage, Collector<com.shopee.map.access.InputMessage> collector) throws Exception {
                collector.collect(inputMessage);
            }
            @Override
            public void close() throws Exception {
                super.close();
            }
        }).name("Init");

        DataStream<MsgInfo> odsMQSchemaSingleOutputStreamOperator = sourceDataFrame1
                .process(new AccessProcessFunction())
                .name("connect hbase and write to hbase");

        DataStream<String> highKafkaOutputStream = odsMQSchemaSingleOutputStreamOperator.flatMap(new ODSOutputKafkaProcessFunction(AccessUtil.highLabel));
        DataStream<String> midKafkaOutputStream = odsMQSchemaSingleOutputStreamOperator.flatMap(new ODSOutputKafkaProcessFunction(AccessUtil.midLabel));
        DataStream<String> lowKafkaOutputStream = odsMQSchemaSingleOutputStreamOperator.flatMap(new ODSOutputKafkaProcessFunction(AccessUtil.lowLable));

        FlinkKafkaProducer<String> kafkaProducerHigh = flinkKafkaInter.getOutputHighKafka();
        highKafkaOutputStream.addSink(kafkaProducerHigh).name("sink to high kafka").setParallelism(100);
        FlinkKafkaProducer<String> kafkaProducerMid = flinkKafkaInter.getOutputMidKafka();
        midKafkaOutputStream.addSink(kafkaProducerMid).name("sink to mid kafka").setParallelism(100);
        FlinkKafkaProducer<String> kafkaProducerLow = flinkKafkaInter.getOutputLowKafka();
        lowKafkaOutputStream.addSink(kafkaProducerLow).name("sink to low kafka").setParallelism(100);

        env.execute("access start");
    }
}
