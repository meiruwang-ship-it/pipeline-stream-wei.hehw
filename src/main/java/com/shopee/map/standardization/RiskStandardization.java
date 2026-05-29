package com.shopee.map.standardization;


import com.shopee.map.schema.*;
import com.shopee.map.standardization.IDProcess.*;
import com.shopee.map.standardization.RiskProcess.TransformPPSchema;
import com.shopee.map.standardization.THProcess.*;
import com.shopee.map.standardization.VNProcess.FillPPSchemaVN;
import com.shopee.map.standardization.VNProcess.GetODSContentVN;
import com.shopee.map.standardization.VNProcess.NerProcessVN;
import com.shopee.map.standardization.VNProcess.StandarlizeComponentsVN;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;


import java.util.*;
import java.util.concurrent.TimeUnit;

import static com.shopee.map.schema.Region.*;
import static com.shopee.map.utils.AccessUtil.*;

public class RiskStandardization {
    public static String RISKINVALIDADDRESS = "INVALID ADDRESSS";

    public static void main(String[] args) throws Exception {
        ParameterTool parameterTool = ParameterTool.fromArgs(args); //从args数组中获取参数
        Properties properties = parameterTool.getProperties(); //打包成properties对象
        boolean isTestEnv = Objects.equals(properties.getProperty("isTestEnv"), "true"); //判断是否是测试环境，是则返回true
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 使用EXACTLY_ONCE语义后需在advanced properties里配 execution.checkpointing.unaligned=true，使用无需对齐checkpoint
        env.getConfig().setGlobalJobParameters(parameterTool); //将ParameterTool设置为全局参数（来自于args数组）
        // 在Java编程中，args数组通常指的是main方法的参数String[] args，它用于接收程序启动时从命令行传递过来的参数
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));// 设置重启策略（仅在异常时生效，次数太少可能会因为偶然性导致失败，时间太短会导致重启负担）
        env.setParallelism(10);// 设置flink并行度为10
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.AT_LEAST_ONCE);// 检查点设置为“至少一次”（吞吐大，精度不是特别高）
        env.enableCheckpointing(3*60*1000);// 检查点间隔3*60*1000ms（3min）
        env.getCheckpointConfig().setCheckpointTimeout(10*60*1000);// 超时时间10min
        StandardizationConfig stdConfig = StandardizationConfig.getInstance(isTestEnv);// 判断是否是测试环境载入不同的config方案
        GetFlinkKafkaInteractor flinkKafkaInter = new GetFlinkKafkaInteractor(stdConfig);// kafka配置函数

        FlinkKafkaConsumer<String> inputStdRiskKafka = flinkKafkaInter.getInputStdRiskKafka();// 载入需要的kafka队列，此处为input_risk队列
        inputStdRiskKafka.setStartFromLatest();
        // 功能：setStartFromLatest() 方法会将 Flink Kafka 消费者的起始消费位置设置为 Kafka 主题中当前最新的消息位置。
        // 也就是说，当 Flink 作业启动时，它不会从 Kafka 主题的开头开始消费消息，而是从作业启动时刻 Kafka 主题中最新的消息处开始消费后续产生的新消息。
        // 应用场景：当你只关心 Kafka 主题中最新产生的数据，而不需要处理历史数据时，可以使用该方法。
        SingleOutputStreamOperator<InputMessage> standardRisk = env.addSource(inputStdRiskKafka)
                .flatMap(new InputProcessFunction(riskLabel, isTestEnv));
        // SingleOutputStreamOperator是DataStream 的子类，继承了DataStream 的所有功能
        // 使用场景
        // 复杂数据处理：当需要对数据流进行一系列复杂的转换操作时，可以使用SingleOutputStreamOperator将这些操作链式调用，形成一个完整的数据处理管道。
        // 数据分流：在处理数据流时，可能需要将一部分数据分离出来进行单独处理，这时可以使用SingleOutputStreamOperator的侧输出流功能实现数据的分流。
        // 性能优化：通过Flink的操作符链优化机制，使用SingleOutputStreamOperator可以减少数据在不同任务之间的传输开销，提高数据处理的性能
        // public InputProcessFunction(String priority, boolean isTestEnv) {
        //        this.priority = priority;
        //        this.isTestEnv = isTestEnv;
        //    }
        SingleOutputStreamOperator<InputMessage> sourceDataFrame = standardRisk
                .flatMap(new RichFlatMapFunction<InputMessage, InputMessage>() {
            public void open(Configuration parameters) throws Exception {
                PPHbase.Init(isTestEnv);
                // 初始化PPHbase
            }
            @Override
            public void flatMap(InputMessage inputMessage, Collector<InputMessage> collector) throws Exception {
                collector.collect(inputMessage);
                //将输入数据原封不动的输出
            }
            @Override
            public void close() throws Exception {
                PPHbase.close();
                super.close();
            }
        }).name("Init");
        // 定义名字为“Init”的flatmap操作
        OutputTag<InputMessage> thriskTag = new OutputTag<InputMessage>(TH_RISK) {};
        OutputTag<InputMessage> idriskTag = new OutputTag<InputMessage>(ID_RISK) {};
        OutputTag<InputMessage> vnriskTag = new OutputTag<InputMessage>(VN_RISK) {};
        OutputTag<InputMessage> idrisk_sellerTag = new OutputTag<InputMessage>(ID_RISK_SELLER) {};
        // 定义了一个名为idRiskSeller的侧输出标签，该标签关联的数据类型是InputMessage，标签的名称由变量ID_RISK_SELLER指定
        SingleOutputStreamOperator<InputMessage> riskStream = sourceDataFrame
                .process(new ProcessFunction<InputMessage, InputMessage>() {
            @Override
            public void processElement(InputMessage inputMessage, ProcessFunction<InputMessage, InputMessage>.Context context, Collector<InputMessage> collector) throws Exception {
                // Context类型是ProcessFunction中定义的内部抽象类，表示当前运行的上下文，主要有三个用途：
                // 获取当前的时间戳
                // 提供用于查询时间和注册定时器的定时服务
                // 提供将数据发送到侧输出流的方法output（）——public abstract <X> void output(outputTag<X> outputTag, X value)
                switch (inputMessage.region) {
                    case TH_RISK:
                        context.output(thriskTag,inputMessage);
                        break;
                    case ID_RISK:
                        context.output(idriskTag,inputMessage);
                        break;
                    case VN_RISK:
                        context.output(vnriskTag,inputMessage);
                        break;
                    case ID_RISK_SELLER:
                        context.output(idrisk_sellerTag,inputMessage);
                        break;
                }
            }
        });
        DataStream<InputMessage> thriskStream = riskStream.getSideOutput(thriskTag);
        DataStream<InputMessage> idriskStream = riskStream.getSideOutput(idriskTag);
        DataStream<InputMessage> vnriskStream = riskStream.getSideOutput(vnriskTag);
        DataStream<InputMessage> idrisk_sellerStream = riskStream.getSideOutput(idrisk_sellerTag);
        // 从riskStream这个流中提取出由idrisk_sellerStream标识的侧输出流，并将其赋值给vnrisk_sellerStream变量。

        DataStream<String> thRiskStdStream = thRiskProcess(thriskStream);
        DataStream<String> idRiskStdStream = idRiskProcess(idriskStream);
        DataStream<String> vnRiskStdStream = vnRiskProcess(vnriskStream);
        DataStream<String> idRisk_sellerStdStream = idRisk_sellerProcess(idrisk_sellerStream);
        FlinkKafkaProducer<String> kafkaProducerLow = flinkKafkaInter.getOutputStdRiskKafka();
        thRiskStdStream.addSink(kafkaProducerLow).name("sink to kafka");
        idRiskStdStream.addSink(kafkaProducerLow).name("sink to kafka");
        vnRiskStdStream.addSink(kafkaProducerLow).name("sink to kafka");
        idRisk_sellerStdStream.addSink(kafkaProducerLow).name("sink to kafka");
        // name 方法用于为这个 addSink 操作指定一个名称。在 Flink 的监控界面和日志中，这个名称可以帮助开发者更清晰地识别和调试不同的操作。
        // 例如，当你在 Flink 的 Web UI 中查看作业的执行情况时，就可以看到这个名为 "sink to kafka" 的操作，方便你了解数据是如何流向 Kafka 的。
        env.execute("std risk start");
    }

    private static DataStream<String> vnRiskProcess(DataStream<InputMessage> vnStream) {
        SingleOutputStreamOperator<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = vnStream
                .flatMap(new GetODSContentVN()).name("get ODS content");
        SingleOutputStreamOperator<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = get_ods_content
                .flatMap(new NerProcessVN()).name("ner_parsing");
        SingleOutputStreamOperator<Tuple3<InputMessage, Map<String, String>, TraceMsg>> std = parsed_result
                .flatMap(new StandarlizeComponentsVN()).name("standarlize");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = std
                .flatMap(new FillPPSchemaVN(false)).name("fill pp schema");
        SingleOutputStreamOperator<String> distribute_result = standardPP
                .process(new TransformPPSchema()).name("covert to DistributeSchema");
        return distribute_result;
    }

    private static DataStream<String> idRiskProcess(DataStream<InputMessage> idStream) {
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = idStream
                .flatMap(new GetODSContentID()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = get_ods_content
                .flatMap(new NerProcessID()).name("ner_parsing");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> std = parsed_result
                .flatMap(new StandarlizeComponentsID()).name("standarlize");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = std
                .flatMap(new FillPPSchemaID(false)).name("fill pp schema");
        SingleOutputStreamOperator<String> distribute_result = standardPP
                .process(new TransformPPSchema()).name("covert to DistributeSchema");
        return distribute_result;
    }

    private static DataStream<String> thRiskProcess(DataStream<InputMessage> thStream){
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = thStream
                .flatMap(new GetODSContentTH()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = get_ods_content
                .flatMap(new NerProcessTH()).name("ner_parsing");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = parsed_result
                .flatMap(new FillPPSchemaTH(false)).name("fill pp schema");
        SingleOutputStreamOperator<String> distribute_result = standardPP
                .process(new TransformPPSchema()).name("covert to DistributeSchema");
        return distribute_result;
    }

    private static DataStream<String> idRisk_sellerProcess(DataStream<InputMessage> id_sellerStream) {
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = id_sellerStream
                .flatMap(new GetODSContentID()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = get_ods_content
                .flatMap(new NerProcessID()).name("ner_parsing");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> std = parsed_result
                .flatMap(new StandarlizeComponentsID()).name("standarlize");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = std
                .flatMap(new FillPPSchemaID(false)).name("fill pp schema");
        SingleOutputStreamOperator<String> distribute_result = standardPP
                .process(new TransformPPSchema()).name("covert to DistributeSchema");
        return distribute_result;
    }
}

