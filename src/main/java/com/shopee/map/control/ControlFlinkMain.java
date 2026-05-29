package com.shopee.map.control;

import com.shopee.map.demo.UserDemo;
import com.shopee.map.schema.ControlMQSchema;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

public class ControlFlinkMain {
    private static final Logger logger= LoggerFactory.getLogger(ControlFlinkMain.class);
    public static void main(String[] args) throws Exception {
        ControlConfig controlConfig = ControlConfig.getInstance(false);
        String flink_checkpoint_intervel = controlConfig.getFlink_checkpoint_intervel();

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.AT_LEAST_ONCE);
        env.enableCheckpointing(Long.parseLong(flink_checkpoint_intervel));
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));
        env.getConfig().setGlobalJobParameters(controlConfig);

        GetFlinkKafkaInteractor getFlinkKafkaInteractor = new GetFlinkKafkaInteractor(controlConfig);
        FlinkKafkaConsumer<String> highKafka = getFlinkKafkaInteractor.getHighKafka(ControlConst.standardLabel);
        highKafka.setStartFromLatest();

        DataStream<String> sourceDatastream = env.addSource(highKafka)
                .name("connnect kafka");
        SingleOutputStreamOperator<ControlMQSchema> process = sourceDatastream.flatMap((FlatMapFunction<String, UserDemo>) (s, collector) -> {
                    logger.info(s);
                    UserDemo userDemo = GsonUtil.GsonToBean(s, UserDemo.class);
                    collector.collect(userDemo);
                }).returns(UserDemo.class)
                .name("convert to UserDemo")
                .process(new ProcessFunction<UserDemo, ControlMQSchema>() {
                    @Override
                    public void processElement(UserDemo userDemo, ProcessFunction<UserDemo, ControlMQSchema>.Context context, Collector<ControlMQSchema> collector) throws Exception {
                        Integer userid = userDemo.getUserid();
                        if (userid == 1) {
                            context.output(new OutputTag<Integer>("low"){}, userid);
                        } else if (userid > 1 && userid < 10) {
                            context.output(new OutputTag<UserDemo>("mid"){}, userDemo);
                        } else {
                            context.output(new OutputTag<ControlMQSchema>("high"){}, new ControlMQSchema(new ControlMQSchema.ControlAggregateSchema(String.valueOf(userid), null)));
                        }

                    }
                });


        process.getSideOutput(new OutputTag<Integer>("low"){}).print("low");
        process.getSideOutput(new OutputTag<UserDemo>("mid"){}).print("mid");
        process.getSideOutput(new OutputTag<ControlMQSchema>("high"){}).print("high");



        env.execute();

//        测试flink分流功能


    }
}
