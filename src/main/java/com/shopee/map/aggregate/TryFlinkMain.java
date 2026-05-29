package com.shopee.map.aggregate;

import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.flink.table.api.Table;

import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class TryFlinkMain {
    private static final Logger logger= LoggerFactory.getLogger(TryFlinkMain.class);
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.AT_LEAST_ONCE);
        env.enableCheckpointing(30000l);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));
        Properties properties = new Properties();

        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tabEnv = StreamTableEnvironment.create(env,bsSettings);
        Configuration config = tabEnv.getConfig().getConfiguration();
        config.setString("python.archives", "hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/pipeline_venv.tgz");
        config.setString("python.executable", "pipeline_venv.tgz/pipeline_venv/bin/python");
        config.setString("python.client.executable", "pipeline_venv.tgz/pipeline_venv/bin/python");
        final String topic1 = "map.poi_real_time_process_test";

//        list
        DataStream<String> sourceDatastream = env.fromElements("1", "1", "1", "1", "1", "1", "1", "1")
                .name("connnect kafka");
        Table table = tabEnv.fromDataStream(sourceDatastream);

        env.execute();


    }
}
