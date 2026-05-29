package com.shopee.map.standardization;

import com.shopee.map.schema.*;
import com.shopee.map.standardization.SGProcess.FillPPSchemaSG;
import com.shopee.map.standardization.SGProcess.GetODSContentSG;
import com.shopee.map.standardization.BRProcess.FillPPSchemaBR;
import com.shopee.map.standardization.BRProcess.GetODSContentBR;
import com.shopee.map.standardization.BRProcess.NerProcessBR;
import com.shopee.map.standardization.BRProcess.StandarlizeComponentsBR;
import com.shopee.map.standardization.IDProcess.FillPPSchemaID;
import com.shopee.map.standardization.IDProcess.GetODSContentID;
import com.shopee.map.standardization.IDProcess.NerProcessID;
import com.shopee.map.standardization.IDProcess.StandarlizeComponentsID;
import com.shopee.map.standardization.MYProcess.FillPPSchemaMY;
import com.shopee.map.standardization.MYProcess.GetODSContentMY;
import com.shopee.map.standardization.MYProcess.NerProcessMY;
import com.shopee.map.standardization.MYProcess.StandarlizeComponentsMY;
import com.shopee.map.standardization.PHProcess.FillPPSchemaPH;
import com.shopee.map.standardization.PHProcess.GetODSContentPH;
import com.shopee.map.standardization.PHProcess.NerProcessPH;
import com.shopee.map.standardization.PHProcess.StandarlizeComponentsPH;
import com.shopee.map.standardization.SGProcess.NerProcessSG;
import com.shopee.map.standardization.SGProcess.StandarlizeComponentsSG;
import com.shopee.map.standardization.THProcess.*;
import com.shopee.map.standardization.TWProcess.FillPPSchemaTW;
import com.shopee.map.standardization.TWProcess.GetODSContentTW;
import com.shopee.map.standardization.TWProcess.NerProcessTW;
import com.shopee.map.standardization.TWProcess.StandarlizeComponentsTW;
import com.shopee.map.standardization.UnivasalOperator.DealMessageTypeAndSave;
import com.shopee.map.standardization.UnivasalOperator.RgcProcess;
import com.shopee.map.standardization.VNProcess.FillPPSchemaVN;
import com.shopee.map.standardization.VNProcess.GetODSContentVN;
import com.shopee.map.standardization.VNProcess.NerProcessVN;
import com.shopee.map.standardization.VNProcess.StandarlizeComponentsVN;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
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
import org.apache.kafka.common.protocol.types.Field.Str;

import java.util.*;
import java.util.concurrent.TimeUnit;

import static com.shopee.map.schema.Region.*;
import static com.shopee.map.utils.AccessUtil.*;

public class StandardizationFlinkMainTH {
    public static void main(String[] args) throws Exception {
        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties properties = parameterTool.getProperties();
        boolean isTestEnv = Objects.equals(properties.getProperty("isTestEnv"), "true");
        TraceMsg.InitTrace(isTestEnv);

//        Configuration config = GlobalConfiguration.loadConfiguration();
//        config.setString("execution.hadoop-user-name", "jamestao.yang");
//        ExecutionEnvironment env = ExecutionEnvironment.createLocalEnvironmentWithWebUI(config);
//        StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(config)

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 使用EXACTLY_ONCE语义后需在advacned properties里配 execution.checkpointing.unaligned=true，使用无需对齐checkpoint
        env.getConfig().setGlobalJobParameters(parameterTool);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));
        if (isTestEnv) {
            env.setParallelism(100);
        } else {
            env.setParallelism(500);
        }
        // 关闭checkpoint功能
        // env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        // env.enableCheckpointing(5*60*1000);
        // env.getCheckpointConfig().setCheckpointTimeout(10*60*1000);
        StandardizationConfig stdConfig = StandardizationConfig.getInstance(isTestEnv);
        GetFlinkKafkaInteractor flinkKafkaInter = new GetFlinkKafkaInteractor(stdConfig);
        FlinkKafkaConsumer<String> stdHighKafka = flinkKafkaInter.getInputHighKafka();
        FlinkKafkaConsumer<String> stdMidKafka = flinkKafkaInter.getInputMidKafka();
        FlinkKafkaConsumer<String> stdLowKafka = flinkKafkaInter.getInputLowKafka();
        FlinkKafkaConsumer<String> stdExtentKafka = flinkKafkaInter.getInputStdExtentKafka();

        stdHighKafka.setStartFromLatest();
        stdMidKafka.setStartFromLatest();
        stdLowKafka.setStartFromLatest();
        stdExtentKafka.setStartFromLatest();

        SingleOutputStreamOperator<InputMessage> standardHigh = env.addSource(stdHighKafka).setParallelism(100).flatMap(new InputProcessFunction(AccessUtil.highLabel, isTestEnv));
        SingleOutputStreamOperator<InputMessage> standardMid = env.addSource(stdMidKafka).setParallelism(100).flatMap(new InputProcessFunction(AccessUtil.midLabel, isTestEnv));
        SingleOutputStreamOperator<InputMessage> standardLow = env.addSource(stdLowKafka).setParallelism(100).flatMap(new InputProcessFunction(AccessUtil.lowLable, isTestEnv));
        // 给stdExtentKafka增加kafka消费限速功能，每秒钟只处理200个卡夫卡消息
        // 通过rebalance后加RateLimiter实现
        SingleOutputStreamOperator<InputMessage> standardExtentLimit = env
                .addSource(stdExtentKafka)
                .setParallelism(10)
                .rebalance()
                // INSERT_YOUR_CODE
                // 换用自实现的限速方式（如基于System.nanoTime()的分发限速）
                .flatMap(new RichFlatMapFunction<String, String>() {
                    // 限速相关字段
                    private static final long serialVersionUID = 1L;
                    // 每秒允许的消息数
                    private final int ratePerSec = 2;
                    // 记录当前窗口的起始时间
                    private transient long windowStartNanos;
                    // 当前窗口计数
                    private transient int windowCount;

                    @Override
                    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
                        windowStartNanos = System.nanoTime();
                        windowCount = 0;
                    }

                    @Override
                    public void flatMap(String value, Collector<String> out) throws Exception {
                        long now = System.nanoTime();
                        long windowNanos = 1_000_000_000L;
                        if (now - windowStartNanos > windowNanos) {
                            // 新的窗口
                            windowStartNanos = now;
                            windowCount = 0;
                        }
                        windowCount++;
                        if (windowCount > ratePerSec) {
                            // 超出限速，需等待窗口更新
                            long sleepNanos = windowNanos - (now - windowStartNanos);
                            if (sleepNanos > 0) {
                                Thread.sleep(sleepNanos / 1_000_000, (int) (sleepNanos % 1_000_000));
                            }
                            windowStartNanos = System.nanoTime();
                            windowCount = 1;
                        }
                        out.collect(value);
                    }
                })
                .flatMap(new InputProcessFunction(statLable, isTestEnv))
                .name("stdExtentKafka_rate_limit");
        SingleOutputStreamOperator<InputMessage> standardExtent = standardExtentLimit;

        DataStream<InputMessage> sourceDataFrame = standardHigh.union(standardMid, standardLow, standardExtent);

        SingleOutputStreamOperator<InputMessage> sourceDataFrame1 = sourceDataFrame.flatMap(new RichFlatMapFunction<InputMessage, InputMessage>() {
            @Override
            public void open(Configuration parameters) throws Exception {
                PPHbase.Init(isTestEnv);
            }
            @Override
            public void flatMap(InputMessage inputMessage, Collector<InputMessage> collector) throws Exception {
                collector.collect(inputMessage);
            }
            @Override
            public void close() throws Exception {
                PPHbase.close();
                super.close();
            }
        }).name("Init");
        OutputTag<InputMessage> hotfixTag = new OutputTag<InputMessage>("hotfix") {};
        OutputTag<InputMessage> operationTag = new OutputTag<InputMessage>("operation") {};
        OutputTag<InputMessage> normalTag = new OutputTag<InputMessage>("normal") {};

        SingleOutputStreamOperator<InputMessage> splitStream1 = sourceDataFrame1.process(new ProcessFunction<InputMessage, InputMessage>() {
            @Override
            public void processElement(InputMessage inputMessage, ProcessFunction<InputMessage, InputMessage>.Context context, Collector<InputMessage> collector) throws Exception {
                try {
                    switch (inputMessage.messageType) {
                        case HotFixNew:
                        case HotFixUpdate:
                        case HotFixDelete:
                            context.output(hotfixTag, inputMessage);
                            break;
                        case OperationMerge:
                        case OperationSplit:
                        case OperationSplitSpecifiedCluster:
                        case OperationSplitIndependentCluster:
                        case OperationSplitNoReverse:
                        case OperartionMultiMerge:
                            context.output(operationTag, inputMessage);
                            break;
                        default:
                            context.output(normalTag, inputMessage);
                    }
                }
                catch (Exception e) {
                    TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_STANDARD);
                    traceMsg.addEvent("std_exception", CommonUtil.getStackTrace(e));
                    traceMsg.addEvent("inputMessage", GsonUtil.BeanToJson(inputMessage));
                    traceMsg.has_error = true;
                    traceMsg.addErrorCode("STD_EXCEPTION");
                    traceMsg.writeEvents();
                }

            }
        });

        DataStream<InputMessage> hotFixStream = splitStream1.getSideOutput(hotfixTag);
        DataStream<InputMessage> operationStream = splitStream1.getSideOutput(operationTag);
        DataStream<InputMessage> normalStream = splitStream1.getSideOutput(normalTag);

        DataStream<MQSchema> hotFix = hotFixStream.flatMap(new HotFix()).name("hot fix process");
        DataStream<MQSchema> operation = operationStream.flatMap(new Operation()).name("operation process");
        OutputTag<InputMessage> idTag = new OutputTag<InputMessage>("ID") {};
        OutputTag<InputMessage> thTag = new OutputTag<InputMessage>("TH") {};
        OutputTag<InputMessage> vnTag = new OutputTag<InputMessage>("VN") {};
        OutputTag<InputMessage> phTag = new OutputTag<InputMessage>("PH") {};
        OutputTag<InputMessage> myTag = new OutputTag<InputMessage>("MY") {};
        OutputTag<InputMessage> phriskTag = new OutputTag<InputMessage>("PH_RISK") {};

        OutputTag<InputMessage> brTag = new OutputTag<InputMessage>("BR") {};
        OutputTag<InputMessage> twTag = new OutputTag<InputMessage>("TW") {};
        OutputTag<InputMessage> sgTag = new OutputTag<InputMessage>("SG") {};

        SingleOutputStreamOperator<InputMessage> splitStream2 = normalStream.process(new ProcessFunction<InputMessage, InputMessage>() {
            @Override
            public void processElement(InputMessage inputMessage, ProcessFunction<InputMessage, InputMessage>.Context context, Collector<InputMessage> collector) throws Exception {
                switch (inputMessage.region) {
                    case ID:
                        context.output(idTag, inputMessage);
                        break;
                    case TH:
                        context.output(thTag, inputMessage);
                        break;
                    case VN:
                        context.output(vnTag,inputMessage);
                        break;
                    case PH:
                        context.output(phTag,inputMessage);
                        break;
                    case MY:
                        context.output(myTag,inputMessage);
                        break;
                    case PH_RISK:
                        context.output(phriskTag,inputMessage);
                        break;
                    case BR:
                        context.output(brTag,inputMessage);
                        break;
                    case TW:
                        context.output(twTag,inputMessage);
                        break;
                    case SG:
                        context.output(sgTag, inputMessage);
                        break;
                }
            }
        });
        DataStream<InputMessage> idStream = splitStream2.getSideOutput(idTag);
        DataStream<InputMessage> thStream = splitStream2.getSideOutput(thTag);
        DataStream<InputMessage> vnStream = splitStream2.getSideOutput(vnTag);
        DataStream<InputMessage> phStream = splitStream2.getSideOutput(phTag);
        DataStream<InputMessage> myStream = splitStream2.getSideOutput(myTag);
        DataStream<InputMessage> brStream = splitStream2.getSideOutput(brTag);
        DataStream<InputMessage> twStream = splitStream2.getSideOutput(twTag);
        DataStream<InputMessage> sgStream = splitStream2.getSideOutput(sgTag);
        DataStream<InputMessage> phriskStream = splitStream2.getSideOutput(phriskTag);

//        DataStream<MQSchema> idStdStream = idStream.process(new StandardizationProcessFunction(isTestEnv))
//                .name("id process");

        DataStream<MQSchema> thStdStream = thProcess(thStream, isTestEnv);
        DataStream<MQSchema> vnStdStream = vnProcess(vnStream, isTestEnv);
        DataStream<MQSchema> phStdStream = phProcess(phStream, isTestEnv);
        DataStream<MQSchema> myStdStream = myProcess(myStream, isTestEnv);
        DataStream<MQSchema> phriskStdStream = phriskProcess(phriskStream);
        DataStream<MQSchema> idStdStream = idProcess(idStream, isTestEnv);
        DataStream<MQSchema> brStdStream = brProcess(brStream);
        DataStream<MQSchema> twStdStream = twProcess(twStream);
        DataStream<MQSchema> sgStdStream = sgProcess(sgStream);

        DataStream<MQSchema> stdStream = idStdStream.union(thStdStream).union(vnStdStream).union(phStdStream).union(myStdStream).union(hotFix).union(operation).union(phriskStdStream).union(brStdStream).union(twStdStream).union(sgStdStream);



        DataStream<String> highKafkaOutputStream = stdStream.flatMap(new OutputKafkaProcessFunction(AccessUtil.highLabel));
        DataStream<String> midKafkaOutputStream = stdStream.flatMap(new OutputKafkaProcessFunction(AccessUtil.midLabel));
        DataStream<String> lowKafkaOutputStream = stdStream.flatMap(new OutputKafkaProcessFunction(AccessUtil.lowLable));
        
        // 只用std
        DataStream<String> stdExtentKafkaOutputStream = stdStream.flatMap(new OutputKafkaProcessFunction(AccessUtil.statLable, "yes"));
        // 需要发送给聚合模块
        DataStream<String> aggExtentKafkaOutputStream = stdStream.flatMap(new OutputKafkaProcessFunction(AccessUtil.statLable, "no"));

        FlinkKafkaProducer<String> kafkaProducerHigh = flinkKafkaInter.getOutputHighKafka();
        highKafkaOutputStream.addSink(kafkaProducerHigh).name("sink to high kafka").setParallelism(100);
        FlinkKafkaProducer<String> kafkaProducerMid = flinkKafkaInter.getOutputMidKafka();
        midKafkaOutputStream.addSink(kafkaProducerMid).name("sink to mid kafka").setParallelism(100);
        FlinkKafkaProducer<String> kafkaProducerLow = flinkKafkaInter.getOutputLowKafka();
        lowKafkaOutputStream.addSink(kafkaProducerLow).name("sink to low kafka").setParallelism(100);

        // 需要发送给聚合
        FlinkKafkaProducer<String> kafkaProducerStdExtent = flinkKafkaInter.getOutputStdExtentKafka();
        aggExtentKafkaOutputStream.addSink(kafkaProducerStdExtent).name("sink to std extent kafka").setParallelism(60);

        // 只用std， 发给聚合的输出kafka，以便于复用落盘的任务
        FlinkKafkaProducer<String> kafkaProducerAggExtent = flinkKafkaInter.getOutputAggExtentKafka();
        stdExtentKafkaOutputStream.addSink(kafkaProducerAggExtent).name("sink to agg extent kafka").setParallelism(60);


        env.execute("std start");
    }

    private static DataStream<MQSchema> brProcess(DataStream<InputMessage> brStream) {
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = brStream.flatMap(new GetODSContentBR()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> rgc_process = get_ods_content.flatMap(new RgcProcess()).name("rgc process");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = rgc_process.flatMap(new NerProcessBR(true)).name("ner_parsing");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> standarlized = parsed_result.flatMap(new StandarlizeComponentsBR()).name("Standarlize Admin");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = standarlized.flatMap(new FillPPSchemaBR(false)).name("fill pp schema");
        DataStream<MQSchema> vnStdStream = standardPP.flatMap(new DealMessageTypeAndSave()).name("filter data -> deal message save ods -> pp save hbase transStmMQSchema");
        return vnStdStream;
    }

    private static DataStream<MQSchema> twProcess(DataStream<InputMessage> twStream) {
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = twStream.flatMap(new GetODSContentTW()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> rgc_process = get_ods_content.flatMap(new RgcProcess()).name("rgc process");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = rgc_process.flatMap(new NerProcessTW(true)).name("ner_parsing");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> standarlized = parsed_result.flatMap(new StandarlizeComponentsTW()).name("Standarlize Admin");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = standarlized.flatMap(new FillPPSchemaTW(false)).name("fill pp schema");
        DataStream<MQSchema> vnStdStream = standardPP.flatMap(new DealMessageTypeAndSave()).name("filter data -> deal message save ods -> pp save hbase transStmMQSchema");
        return vnStdStream;
    }

    private static DataStream<MQSchema> sgProcess(DataStream<InputMessage> sgStream) {
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = sgStream.flatMap(new GetODSContentSG()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> rgc_process = get_ods_content.flatMap(new RgcProcess()).name("rgc process");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = rgc_process.flatMap(new NerProcessSG(true)).name("ner_parsing");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> standarlized = parsed_result.flatMap(new StandarlizeComponentsSG()).name("Standarlize Admin");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = standarlized.flatMap(new FillPPSchemaSG(false)).name("fill pp schema");
        DataStream<MQSchema> vnStdStream = standardPP.flatMap(new DealMessageTypeAndSave()).name("filter data -> deal message save ods -> pp save hbase transStmMQSchema");
        return vnStdStream;
    }

    private static DataStream<MQSchema> myProcess(DataStream<InputMessage> myStream, boolean isTestEnv) {
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = myStream.flatMap(new GetODSContentMY()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> rgc_process = get_ods_content.flatMap(new RgcProcess()).name("rgc process");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = rgc_process.flatMap(new NerProcessMY(true)).name("ner_parsing");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> standarlized = parsed_result.flatMap(new StandarlizeComponentsMY()).name("Standarlize Admin");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = standarlized.flatMap(new FillPPSchemaMY(false)).name("fill pp schema");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> vectorPP = standardPP.flatMap(new VectorGen(isTestEnv)).name("update pp vector");
        DataStream<MQSchema> vnStdStream = vectorPP.flatMap(new DealMessageTypeAndSave()).name("filter data -> deal message save ods -> pp save hbase transStmMQSchema");
        return vnStdStream;
    }


    private static DataStream<MQSchema> thProcess(DataStream<InputMessage> thStream, boolean isTestEnv){
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = thStream.flatMap(new GetODSContentTH()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> rgc_process = get_ods_content.flatMap(new RgcProcess()).name("rgc process");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = rgc_process.flatMap(new NerProcessTH()).name("ner_parsing");
//        if (use_parsing_tool) {
//            EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
//            StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, bsSettings);
//            TableConfig tableConfig = tableEnv.getConfig();
//            tableConfig.getConfiguration().setString("python.archives", "hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/pipeline_venv_v5.tar.gz");
//            tableConfig.getConfiguration().setString("python.client.executable", "pipeline_venv_v5.tar.gz/bin/python");
//            tableConfig.getConfiguration().setString("python.executable", "pipeline_venv_v5.tar.gz/bin/python");
//            tableEnv.executeSql("create temporary function th_parsing_tool as 'shopee_poi_parsing_tool.shopee_parsing_tool_udf.th_parsing_tool' language python");
//            DataStream<Tuple4<InputMessage, Map<String, String>, TraceMsg, String>> ready2parse = rgc_process.flatMap(new FlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple4<InputMessage, Map<String, String>, TraceMsg, String>>() {
//                @Override
//                public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple4<InputMessage, Map<String, String>, TraceMsg, String>> collector) throws Exception {
//                    collector.collect(Tuple4.of(input.f0, input.f1, input.f2, input.f1.get("raw_address")));
//                }
//            }).name("add raw_address");
//            Table table = tableEnv.fromDataStream(ready2parse);
//            tableEnv.createTemporaryView("ready2parse", table);
//
//            Table resultTable = tableEnv.sqlQuery("SELECT f0,f1,f2,th_parsing_tool(f3) as f3 FROM ready2parse");
//            DataStream<Row> parsedStream = tableEnv.toDataStream(resultTable);
//
//            parsed_result = parsedStream.flatMap(new FlatMapFunction<Row, Tuple3<InputMessage, Map<String, String>, TraceMsg>>() {
//                @Override
//                public void flatMap(Row row, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) {
//                    InputMessage inputMessage = row.getFieldAs(0);
//                    Map<String, String> ods_result = row.getFieldAs(1);
//                    TraceMsg traceMsg = row.getFieldAs(2);
//                    Map<String, String> parse_result = null;
//                    try {
//                        parse_result = gson.fromJson((String) row.getFieldAs(3), mapType);
//                        traceMsg.addEvent("PARSE RESULT", GsonUtil.BeanToJson(parse_result));
//                    } catch (JsonSyntaxException e) {
//                        traceMsg.has_error = true;
//                        traceMsg.addEvent("parse error", "parse result = " + row.getFieldAs(3) + " raw_address = " + ods_result.get("raw_address"));
//                        traceMsg.addErrorCode("parse error");
//                        traceMsg.writeEvents();
//                        return;
//                    }
//                    Map<String, String> renamed_parsed_result = new HashMap<>();
//                    parse_result.entrySet().forEach((entry -> renamed_parsed_result.put(entry.getKey() + "_parsed", entry.getValue())));
//                    ods_result.putAll(renamed_parsed_result);
//                    traceMsg.addEvent("add_parse_result", GsonUtil.BeanToJson(ods_result));
//                    collector.collect(Tuple3.of(inputMessage, ods_result, traceMsg));
//                }
//            }).name("rename parsed field");
//        } else {
//
//        }
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = parsed_result.flatMap(new FillPPSchemaTH(false)).name("fill pp schema");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> vectorPP = standardPP.flatMap(new VectorGen(isTestEnv)).name("update pp vector");
        DataStream<MQSchema> thStdStream = vectorPP.flatMap(new DealMessageTypeAndSave()).name("filter data -> deal message save ods -> pp save hbase transStmMQSchema");
        return thStdStream;
    }
    private static DataStream<MQSchema> vnProcess(DataStream<InputMessage> vnStream, boolean isTestEnv){
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = vnStream.flatMap(new GetODSContentVN()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> rgc_process = get_ods_content.flatMap(new RgcProcess()).name("rgc process");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = rgc_process.flatMap(new NerProcessVN(false)).name("ner_parsing");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> standarlize_admin = parsed_result.flatMap(new StandarlizeComponentsVN()).name("Standarlize Admin");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = standarlize_admin.flatMap(new FillPPSchemaVN(false)).name("fill pp schema");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> vectorPP = standardPP.flatMap(new VectorGen(isTestEnv)).name("update pp vector");
        DataStream<MQSchema> vnStdStream = vectorPP.flatMap(new DealMessageTypeAndSave()).name("filter data -> deal message save ods -> pp save hbase transStmMQSchema");
        return vnStdStream;
    }

    private static DataStream<MQSchema> phProcess(DataStream<InputMessage> phStream, boolean isTestEnv) {
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = phStream.flatMap(new GetODSContentPH()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> rgc_process = get_ods_content.flatMap(new RgcProcess()).name("rgc process");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = rgc_process.flatMap(new NerProcessPH()).name("ner_parsing");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> standarlize_admin = parsed_result.flatMap(new StandarlizeComponentsPH()).name("Standarlize Admin");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = standarlize_admin.flatMap(new FillPPSchemaPH(false)).name("fill pp schema");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> vectorPP = standardPP.flatMap(new VectorGen(isTestEnv)).name("update pp vector");
        DataStream<MQSchema> phStdStream = vectorPP.flatMap(new DealMessageTypeAndSave()).name("filter data -> deal message save ods -> pp save hbase transStmMQSchema");
        return phStdStream;
    }

    private static DataStream<MQSchema> phriskProcess(DataStream<InputMessage> phriskStream) {
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = phriskStream.flatMap(new GetODSContentPH()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = get_ods_content.flatMap(new NerProcessPH()).name("ner_parsing");
//        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> standarlize_admin = parsed_result.flatMap(new StandarlizeComponentsVN()).name("Standarlize Admin");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = parsed_result.flatMap(new FillPPSchemaPH(false)).name("fill pp schema");
        DataStream<MQSchema> phStdStream = standardPP.flatMap(new DealMessageTypeAndSave()).name("filter data -> deal message save ods -> pp save hbase transStmMQSchema");
        return phStdStream;
    }

    private static DataStream<MQSchema> idProcess(DataStream<InputMessage> idStream, boolean isTestEnv) {
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> get_ods_content = idStream.flatMap(new GetODSContentID()).name("get ODS content");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> rgc_process = get_ods_content.flatMap(new RgcProcess()).name("rgc process");
        // 根据坐标进行地址信息映射（rgc接口）
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> parsed_result = rgc_process.flatMap(new NerProcessID()).name("ner_parsing");
        DataStream<Tuple3<InputMessage, Map<String, String>, TraceMsg>> std = parsed_result.flatMap(new StandarlizeComponentsID()).name("standarlize");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> standardPP = std.flatMap(new FillPPSchemaID(false)).name("fill pp schema");
        DataStream<Tuple3<InputMessage, PPSchema, TraceMsg>> vectorPP = standardPP.flatMap(new VectorGen(isTestEnv)).name("update pp vector");
        DataStream<MQSchema> idStdStream = vectorPP.flatMap(new DealMessageTypeAndSave()).name("filter data -> deal message save ods -> pp save hbase transStmMQSchema");
        return idStdStream;
        // 原始数据->rgc得到ad123->ner切词->standarlize处理->填充为ppschema
    }

}
