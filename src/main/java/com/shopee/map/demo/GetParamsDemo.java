package com.shopee.map.demo;

import com.shopee.map.control.ControlConfig;
import com.shopee.map.control.ControlConst;
import com.shopee.map.control.GetFlinkKafkaInteractor;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;

import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class GetParamsDemo {
    public static void main(String[] args) throws Exception {
        /*
        flink获取外部参数demo
        参数模版：--isTestEnv true   --job.name control   --job.region ID
         */
        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties properties = parameterTool.getProperties();
        System.out.println(properties.toString());
        String istestEnvParamter = properties.getProperty("isTestEnv");
        String model = properties.getProperty("job.name");
        String region = properties.getProperty("job.region");
        System.out.println(istestEnvParamter);
        System.out.println(model);
        System.out.println(region);

        boolean isTestEnv = Objects.equals(istestEnvParamter,"true");
        System.out.println(isTestEnv);
        ControlConfig controlConfig = ControlConfig.getInstance(isTestEnv);
        System.out.println(controlConfig.toString());
        String flink_checkpoint_intervel = controlConfig.getFlink_checkpoint_intervel();

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.enableCheckpointing(Long.parseLong(flink_checkpoint_intervel));
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));
        env.getConfig().setGlobalJobParameters(controlConfig);
        GetFlinkKafkaInteractor getFlinkKafkaInteractor = new GetFlinkKafkaInteractor(controlConfig);
        // standard 输入
        FlinkKafkaConsumer<String> stanardlowKafka = getFlinkKafkaInteractor.getLowKafka(ControlConst.standardLabel);
        env.addSource(stanardlowKafka).print();

        env.execute();




    }
}
