package com.shopee.map.demo;

import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;

import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class FlinkKafkaConsummDemo {
    public static void main(String[] args) throws Exception {
        // datastream env建立
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 开启checkpoint，使用AT_LEAST_ONCE语义
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.AT_LEAST_ONCE);
        env.enableCheckpointing(30000l);
        // 基于checkpoint进行重启，制定重启策略
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));
//        env.setParallelism();


        // source

        Properties properties = new Properties();
        // kafka bootstrap.servers
        properties.setProperty("bootstrap.servers", "di-kafkatest01-bg0-bootstrap01-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap02-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap03-telin-sg.data-infra.shopee.io:9093");
        // consummer 配置
        properties.setProperty("group.id","map_doi_data_ingest_test_group_v0");
        properties.setProperty("max.poll.records","20");
        // 公司鉴权参数配置
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");

        final String topic1 = "map.poi_real_time_process_test";
        FlinkKafkaConsumer<String> kafkaConsummer = new FlinkKafkaConsumer<>(topic1, new SimpleStringSchema(), properties);
        // 初次生效，开启checkpoint后重启由state恢复
        kafkaConsummer.setStartFromEarliest();

        DataStream<String> sourceDatastream = env.addSource(kafkaConsummer)
                .name("connnect kafka")
                .setParallelism(10);

        // transform
        DataStream<UserDemo> res = sourceDatastream.flatMap((FlatMapFunction<String, UserDemo>) (s, collector) -> {
            JSONObject jsonUserDemo = JSONObject.parseObject(s);
            Integer userid = (Integer) jsonUserDemo.getOrDefault("userid",1001);

            Double cost = Double.parseDouble(jsonUserDemo.getOrDefault("cost", 0.01d).toString());
            collector.collect(new UserDemo(userid, cost));
        }).returns(UserDemo.class)
                .name("convert to UserDemo")
                .setParallelism(6)
                .filter(t -> t.getUserid() > 1000)
                .name("fliter");

        // sink
        res.print();

        // execute
        env.execute();






    }
}
