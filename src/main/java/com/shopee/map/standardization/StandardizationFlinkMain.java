package com.shopee.map.standardization;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.StdMQSchema;
import com.shopee.map.utils.AccessUtil;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

public class StandardizationFlinkMain {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 使用EXACTLY_ONCE语义后需在advacned properties里配 execution.checkpointing.unaligned=true，使用无需对齐checkpoint
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));
        env.setParallelism(200);
        env.getCheckpointConfig().setCheckpointInterval(3*60*1000);
        env.getCheckpointConfig().setCheckpointTimeout(30*60*1000);

        StandardizationConfig stdConfig = StandardizationConfig.getInstance(true);
        GetFlinkKafkaInteractor flinkKafkaInter = new GetFlinkKafkaInteractor(stdConfig);

        FlinkKafkaConsumer<String> stdHighKafka = flinkKafkaInter.getInputHighKafka();
        FlinkKafkaConsumer<String> stdMidKafka = flinkKafkaInter.getInputMidKafka();
        FlinkKafkaConsumer<String> stdLowKafka = flinkKafkaInter.getInputLowKafka();

        stdHighKafka.setStartFromLatest();
        stdMidKafka.setStartFromLatest();
        stdLowKafka.setStartFromLatest();

        SingleOutputStreamOperator<InputMessage> standardHigh = env.addSource(stdHighKafka).flatMap(new InputProcessFunction(AccessUtil.highLabel, true));
        SingleOutputStreamOperator<InputMessage> standardMid = env.addSource(stdMidKafka).flatMap(new InputProcessFunction(AccessUtil.midLabel, true));
        SingleOutputStreamOperator<InputMessage> standardLow = env.addSource(stdLowKafka).flatMap(new InputProcessFunction(AccessUtil.lowLable, true));

        DataStream<InputMessage> sourceDataFrame = standardHigh.union(standardMid, standardLow);;

        DataStream<MQSchema> stdStream = sourceDataFrame.process(new StandardizationProcessFunction(true))
                .name("connect hbase and write to hbase");



        DataStream<String> highKafkaOutputStream = stdStream.flatMap(new OutputKafkaProcessFunction(AccessUtil.highLabel));
        DataStream<String> midKafkaOutputStream = stdStream.flatMap(new OutputKafkaProcessFunction(AccessUtil.midLabel));
        DataStream<String> lowKafkaOutputStream = stdStream.flatMap(new OutputKafkaProcessFunction(AccessUtil.lowLable));

        FlinkKafkaProducer<String> kafkaProducerHigh = flinkKafkaInter.getOutputHighKafka();
        highKafkaOutputStream.addSink(kafkaProducerHigh).name("sink to high kafka").setParallelism(5);
        FlinkKafkaProducer<String> kafkaProducerMid = flinkKafkaInter.getOutputMidKafka();
        midKafkaOutputStream.addSink(kafkaProducerMid).name("sink to mid kafka").setParallelism(5);
        FlinkKafkaProducer<String> kafkaProducerLow = flinkKafkaInter.getOutputLowKafka();
        lowKafkaOutputStream.addSink(kafkaProducerLow).name("sink to low kafka").setParallelism(5);


        env.execute("std start");


    }
}
