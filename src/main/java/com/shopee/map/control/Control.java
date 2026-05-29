package com.shopee.map.control;

import com.shopee.map.aggregate.Init;
import com.shopee.map.control.hbaseprocessfunction.*;
import com.shopee.map.control.hbaseprocessfunction.Index2PPReadFunction;
import com.shopee.map.control.hbaseprocessfunction.PP2IndexPosReadFunction;
import com.shopee.map.control.hbaseprocessfunction.PP2IndexReverseReadFunction;
import com.shopee.map.fusion.FusionRichMapFunction;
import com.shopee.map.schema.*;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaSinkBuilder;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class Control {
    // tmp
    public final static Logger LOGGER = LoggerFactory.getLogger("control");
    public static void main(String[] args) throws Exception {
        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties properties = parameterTool.getProperties();
        String istestEnvParamter = properties.getProperty("isTestEnv");
        String globalParallelism = properties.getProperty("global_parallelism");
        boolean isTestEnv = Objects.equals(istestEnvParamter,"true");
        ControlConfig controlConfig = ControlConfig.getInstance(isTestEnv);
        System.out.println("contro_config: " + controlConfig);
//        String traceConfigFile = properties.getProperty("traceConfigFile");
//        Init.initTraceConfig(traceConfigFile);

        String flink_checkpoint_intervel = controlConfig.getFlink_checkpoint_intervel();

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.AT_LEAST_ONCE);
        env.enableCheckpointing(60 * 5 * 1000);
        env.getCheckpointConfig().setCheckpointTimeout( 60 * 5 * 1000);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(30, TimeUnit.SECONDS) // 间隔时间
        ));
        env.getConfig().setGlobalJobParameters(controlConfig);
        env.setParallelism(Integer.parseInt(globalParallelism));

        GetFlinkKafkaInteractor getFlinkKafkaInteractor = new GetFlinkKafkaInteractor(controlConfig);
        // standard 输入
        FlinkKafkaConsumer<String> stanardhighKafka = getFlinkKafkaInteractor.getHighKafka(ControlConst.standardLabel);
        FlinkKafkaConsumer<String> standardmidKafka = getFlinkKafkaInteractor.getMidKafka(ControlConst.standardLabel);
        FlinkKafkaConsumer<String> standardlowKafka = getFlinkKafkaInteractor.getLowKafka(ControlConst.standardLabel);
        // aggregate 输入
        FlinkKafkaConsumer<String> aggregatehighKafka = getFlinkKafkaInteractor.getHighKafka(ControlConst.aggregateLabel);
        FlinkKafkaConsumer<String> aggregatemidKafka = getFlinkKafkaInteractor.getMidKafka(ControlConst.aggregateLabel);
        FlinkKafkaConsumer<String> aggregatelowKafka = getFlinkKafkaInteractor.getLowKafka(ControlConst.aggregateLabel);
        // 输出到 aggregate
        FlinkKafkaProducer<String> highKafkaOut = getFlinkKafkaInteractor.getHighKafkaOut();
        FlinkKafkaProducer<String> midKafkaOut = getFlinkKafkaInteractor.getMidKafkaOut();
        FlinkKafkaProducer<String> lowKafkaOut = getFlinkKafkaInteractor.getLowKafkaOut();


        stanardhighKafka.setStartFromLatest();
        standardmidKafka.setStartFromLatest();
        standardlowKafka.setStartFromLatest();
        aggregatehighKafka.setStartFromLatest();
        aggregatemidKafka.setStartFromLatest();
        aggregatelowKafka.setStartFromLatest();


        // 标准化输入
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> standardHigh = env.addSource(stanardhighKafka).setParallelism(100).flatMap(new PriorityFunction(ControlConst.highLabel,ControlConst.standardLabel, isTestEnv)).setParallelism(100);
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> standardMid = env.addSource(standardmidKafka).setParallelism(100).flatMap(new PriorityFunction(ControlConst.midLabel,ControlConst.standardLabel, isTestEnv)).setParallelism(100);
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> standardLow = env.addSource(standardlowKafka).setParallelism(100).flatMap(new PriorityFunction(ControlConst.lowLable,ControlConst.standardLabel,isTestEnv)).setParallelism(100);

        // 标准化输入分场景处理
        DataStream<Tuple2<ControlMessage, String>> standDataStream = standardHigh.union(standardMid, standardLow).rebalance();

        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> standTagDataStream = standDataStream.process(new StandardOutputTag()).name("standard input tag");
        // new poi处理场景->传聚合
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> newpoiStreamOperator = standTagDataStream
                .getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("new_poi") {
                })
                .flatMap(new FlatMapFunction<Tuple2<ControlMessage, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public void flatMap(Tuple2<ControlMessage, String> mqSchemaStringTuple2, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        ControlMessage controlMessage = mqSchemaStringTuple2.f0;
                        MQSchema originMq = controlMessage.getMqInfo();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();
                        String ppId = originMq.getStandard_info().getPp_id();
                        if (ppId != null && !ppId.equals("")){
                            // 增加日志模块
                            traceMsg.addEvent("standard new_poi","valid input message");
                            // new_poi意味着为新pp，无关系存在
                            ControlMQSchema controlMQSchema = new ControlMQSchema(new ControlMQSchema.ControlAggregateSchema(ppId, new ArrayList<>()));
                            originMq.setControl_info(controlMQSchema);
                            controlMessage.setMqInfo(originMq);
                            controlMessage.setTraceMsg(traceMsg);
                            collector.collect(new Tuple2<>(controlMessage, mqSchemaStringTuple2.f1));
                        }
                        else {
                            ControlConst.traceLog(traceMsg,"standard new_poi error","invalid pp_id",ControlConst.NEW_POI_NVALID_PPID_ERROR);
                        };
                    }
                })
                .name("standard new_poi flatmap");
        // update aggregate处理场景->传聚合
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> updateaggregateStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("update_aggregate"){})
                .process(new PP2IndexReverseReadFunction("update_aggregate"))
                .name("standard update_aggregate hbase read_pp2index_rev")
                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        List<String> reverseIndexIds;
                        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
                        MQSchema originMqSchema = controlMessage.getMqInfo();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();
                        String ppId = originMqSchema.getPp_id();
                        String hbaseInfo = controlMessageStringStringTuple3.f2;
                        if (hbaseInfo != null) {
                            PP2IndexNegRelSchema pp2IndexNegRelInfo = GsonUtil.GsonToBean(hbaseInfo, PP2IndexNegRelSchema.class);
                            reverseIndexIds = pp2IndexNegRelInfo.getReverse_index_ids();
                        }
                        else reverseIndexIds = new ArrayList<>();
                        ControlMQSchema controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlAggregateSchema(ppId, reverseIndexIds));
                        traceMsg.addEvent("standard update_aggregate","hbase_info:"+hbaseInfo);
                        originMqSchema.setControl_info(controlMQInfo);
                        controlMessage.setMqInfo(originMqSchema);
                        controlMessage.setTraceMsg(traceMsg);
                        collector.collect(new Tuple2<>(controlMessage,controlMessageStringStringTuple3.f1));
                    }
                })
                .name("standard update_aggregate flatmap");

        // refresh 处理场景-> 传聚合
        
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> refreshStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("refresh"){})
                .process(new PP2IndexReverseReadFunction("refresh"))
                .name("standard refresh hbase read_pp2index_rev")
                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        List<String> reverseIndexIds;
                        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
                        MQSchema originMqSchema = controlMessage.getMqInfo();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();
                        String ppId = originMqSchema.getPp_id();
                        String hbaseInfo = controlMessageStringStringTuple3.f2;
                        if (hbaseInfo != null) {
                            PP2IndexNegRelSchema pp2IndexNegRelInfo = GsonUtil.GsonToBean(hbaseInfo, PP2IndexNegRelSchema.class);
                            reverseIndexIds = pp2IndexNegRelInfo.getReverse_index_ids();
                        }
                        else reverseIndexIds = new ArrayList<>();
                        ControlMQSchema controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlAggregateSchema(ppId, reverseIndexIds));
                        traceMsg.addEvent("standard refresh","hbaseInfo:"+hbaseInfo);
                        originMqSchema.setControl_info(controlMQInfo);
                        controlMessage.setMqInfo(originMqSchema);
                        controlMessage.setTraceMsg(traceMsg);
                        collector.collect(new Tuple2<>(controlMessage,controlMessageStringStringTuple3.f1));
                    }
                })
                .name("standard refresh flatmap");

        // update_no_aggregate处理场景->传融合
//        SingleOutputStreamOperator<Tuple2<ControlMessage,String>> updateNoAggregateStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("update_no_aggregate") {})
//                .map(new MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage,String,String>>() {
//                    @Override
//                    public Tuple3<ControlMessage, String, String> map(Tuple2<ControlMessage, String> mqSchemaStringTuple2) throws Exception {
//                        TraceMsg traceMsg = mqSchemaStringTuple2.f0.getTraceMsg();
//                        traceMsg.addEvent("standard update_no_aggregate","");
//                        return new Tuple3<>(mqSchemaStringTuple2.f0, mqSchemaStringTuple2.f1, "update_no_aggregate");
//                    }
//                })
//                .process(new PP2IndexPosReadFunction())
//                .name("standard update_no_aggregate hbase read_pp2index_pos")
//                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>>() {
//                    @Override
//                    public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple3<ControlMessage, String, String>> collector) throws Exception {
//                        MQSchema mqInfo = controlMessageStringStringTuple3.f0.getMqInfo();
//                        TraceMsg traceMsg = controlMessageStringStringTuple3.f0.getTraceMsg();
//                        String hbaseInfo = controlMessageStringStringTuple3.f2;
//                        PP2IndexPosRelSchema pp2IndexPosRel = GsonUtil.GsonToBean(hbaseInfo, PP2IndexPosRelSchema.class);
//                        String index_id = pp2IndexPosRel.getIndex_id();
//                        if (index_id != null) {
//                            ControlMQSchema controlMQSchema = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(index_id, null, null, null, null));
//                            mqInfo.setControl_info(controlMQSchema);
//                            controlMessageStringStringTuple3.f0.setMqInfo(mqInfo);
//                            collector.collect(new Tuple3<>(controlMessageStringStringTuple3.f0,controlMessageStringStringTuple3.f1,"update_no_aggregate"));
//                        }
//                        else {
//                            ControlConst.traceLog(traceMsg,"standard update_no_aggregate index_id null error","index_id is null",ControlConst.UPDATE_AGGREGATE_FIND_INDEXID_ERROR);
//                        }
//                    }
//                })
//                .process(new Index2PPReadFunction())
//                .name("standard update_no_aggregate hbase read_index2pps")
//                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage,String>>() {
//                    @Override
//                    public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
//                        ControlMQSchema controlMQInfo;
//                        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
//                        MQSchema originMq = controlMessage.getMqInfo();
//                        TraceMsg traceMsg = controlMessage.getTraceMsg();
//                        String priority = controlMessageStringStringTuple3.f1;
//                        String hbaseInfo = controlMessageStringStringTuple3.f2;
//                        String ppId = originMq.getStandard_info().getPp_id();
//                        String indexId = originMq.getControl_info().getFirstControlFusionSchema().getIndex_id();
//                        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(hbaseInfo, Index2PPSchema.class);
//                        List<String> ppIdList = index2PPInfo.getPp_id_list().stream().distinct().collect(Collectors.toList());
//                        if (ppIdList.contains(ppId)) {
//                            controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId, ppIdList, null, null, null));
//                        } else {
//                            ppIdList.add(ppId);
//                            controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId, ppIdList, null, null, ppId));
//                        }
//                        traceMsg.addEvent("standard update_no_aggregate pp_id_list",ppIdList.toString());
//                        originMq.setControl_info(controlMQInfo);
//                        controlMessage.setMqInfo(originMq);
//                        controlMessage.setTraceMsg(traceMsg);
//                        collector.collect(new Tuple2<>(controlMessage,priority));
//                    }
//                });


        //update_no_aggregate场景逻辑改造，增加兜底逻辑，
        // 1 可以在关系库中找到，将关系数据直接传融合
        // 2 对于未能在关系库中找到的数据，重新聚合，再走融合
        
        SingleOutputStreamOperator<Tuple3<ControlMessage, String, String>> updateNoAggregateSourceStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("update_no_aggregate") {
                })
                .map(new MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public Tuple3<ControlMessage, String, String> map(Tuple2<ControlMessage, String> mqSchemaStringTuple2) throws Exception {
                        TraceMsg traceMsg = mqSchemaStringTuple2.f0.getTraceMsg();
                        MQSchema mqInfo = mqSchemaStringTuple2.f0.getMqInfo();
                        traceMsg.addEvent("standard update_no_aggregate", "raw_msg:"+GsonUtil.BeanToJson(mqInfo));
                        return new Tuple3<>(mqSchemaStringTuple2.f0, mqSchemaStringTuple2.f1, "update_no_aggregate");
                    }
                })
                .process(new PP2IndexPosReadFunction())
                .name("standard update_no_aggregate hbase read_pp2index_pos")
                .process(new ProcessFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public void processElement(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, ProcessFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>>.Context context, Collector<Tuple3<ControlMessage, String, String>> collector) throws Exception {
                        String hbaseInfo = controlMessageStringStringTuple3.f2;
                        if (hbaseInfo == null) {
                            context.output(new OutputTag<Tuple3<ControlMessage, String, String>>("update_no_aggregate hbaseInfo null"){}, controlMessageStringStringTuple3);
                        } else
                            context.output(new OutputTag<Tuple3<ControlMessage, String, String>>("update_no_aggregate hbaseInfo not null"){}, controlMessageStringStringTuple3);
                    }
                });
        //update_no_aggregate场景逻辑改造
        // 可以从关系库中找到，直接融合
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> updateNoAggregateStreamOperator = updateNoAggregateSourceStreamOperator.getSideOutput(new OutputTag<Tuple3<ControlMessage, String, String>>("update_no_aggregate hbaseInfo not null") {
                })
                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple3<ControlMessage, String, String>> collector) throws Exception {
                        MQSchema mqInfo = controlMessageStringStringTuple3.f0.getMqInfo();
                        TraceMsg traceMsg = controlMessageStringStringTuple3.f0.getTraceMsg();
                        String hbaseInfo = controlMessageStringStringTuple3.f2;
                        PP2IndexPosRelSchema pp2IndexPosRel = GsonUtil.GsonToBean(hbaseInfo, PP2IndexPosRelSchema.class);
                        String index_id = pp2IndexPosRel.getIndex_id();
                        if (index_id != null) {
                            ControlMQSchema controlMQSchema = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(index_id, null, null, null, null));
                            mqInfo.setControl_info(controlMQSchema);
                            controlMessageStringStringTuple3.f0.setMqInfo(mqInfo);
                            collector.collect(new Tuple3<>(controlMessageStringStringTuple3.f0, controlMessageStringStringTuple3.f1, "update_no_aggregate"));
                        } else {
                            ControlConst.traceLog(traceMsg, "standard update_no_aggregate index_id null error", "index_id is null", ControlConst.UPDATE_AGGREGATE_FIND_INDEXID_ERROR);
                        }
                    }
                })
                .process(new Index2PPReadFunction())
                .name("standard update_no_aggregate hbase read_index2pps")
                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        ControlMQSchema controlMQInfo;
                        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
                        MQSchema originMq = controlMessage.getMqInfo();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();
                        String priority = controlMessageStringStringTuple3.f1;
                        String hbaseInfo = controlMessageStringStringTuple3.f2;
                        String ppId = originMq.getStandard_info().getPp_id();
                        String indexId = originMq.getControl_info().getFirstControlFusionSchema().getIndex_id();
                        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(hbaseInfo, Index2PPSchema.class);
                        List<String> ppIdList = index2PPInfo.getPp_id_list().stream().distinct().collect(Collectors.toList());
                        if (ppIdList.contains(ppId)) {
                            controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId, ppIdList, null, null, null));
                        } else {
                            ppIdList.add(ppId);
                            controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId, ppIdList, null, null, ppId));
                        }
                        traceMsg.addEvent("standard update_no_aggregate pp_id_list", ppIdList.toString());
                        originMq.setControl_info(controlMQInfo);
                        controlMessage.setMqInfo(originMq);
                        controlMessage.setTraceMsg(traceMsg);
                        collector.collect(new Tuple2<>(controlMessage, priority));
                    }
                });
        //update_no_aggregate场景逻辑改造
        // 无法在关系库中找到，重走聚合融合
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> updateNoAggregateConverAggregateStreamOperator = updateNoAggregateSourceStreamOperator.getSideOutput(new OutputTag<Tuple3<ControlMessage, String, String>>("update_no_aggregate hbaseInfo null") {
                })
                .map(new MapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public Tuple2<ControlMessage, String> map(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) throws Exception {
                        return new Tuple2<>(controlMessageStringStringTuple3.f0, controlMessageStringStringTuple3.f1);
                    }
                })
                .process(new PP2IndexReverseReadFunction("update_no_aggregate_to_aggregate"))
                .name("standard update_no_aggregate convert to aggregate hbase read_pp2index_rev")
                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        List<String> reverseIndexIds;
                        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
                        MQSchema originMqSchema = controlMessage.getMqInfo();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();
                        String ppId = originMqSchema.getPp_id();
                        String hbaseInfo = controlMessageStringStringTuple3.f2;
                        if (hbaseInfo != null) {
                            PP2IndexNegRelSchema pp2IndexNegRelInfo = GsonUtil.GsonToBean(hbaseInfo, PP2IndexNegRelSchema.class);
                            reverseIndexIds = pp2IndexNegRelInfo.getReverse_index_ids();
                        } else reverseIndexIds = new ArrayList<>();
                        ControlMQSchema controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlAggregateSchema(ppId, reverseIndexIds));
                        traceMsg.addEvent("standard update_no_aggregate_to_aggregate", "hbase_info:" + hbaseInfo);
                        originMqSchema.setControl_info(controlMQInfo);
                        controlMessage.setMqInfo(originMqSchema);
                        controlMessage.setTraceMsg(traceMsg);
                        collector.collect(new Tuple2<>(controlMessage, controlMessageStringStringTuple3.f1));
                    }
                })
                .name("standard update_no_aggregate flatmap");


        // hot_fix_update场景->传融合
        SingleOutputStreamOperator<Tuple2<ControlMessage,String>> hotFixUpdateStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("hot_fix_update") {})
                .map(new MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public Tuple3<ControlMessage, String, String> map(Tuple2<ControlMessage, String> controlMessageStringTuple2) throws Exception {
                        return new Tuple3<>(controlMessageStringTuple2.f0,controlMessageStringTuple2.f1,"hot_fix_update");
                    }
                })
                .process(new Index2PPReadFunction())
                .process(new PP2IndexPosReadFunction())
                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage,String>>() {
                    @Override
                    public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        collector.collect(collectToFussion(controlMessageStringStringTuple3));
                    }
                });

        // hot_fix_delete场景->传融合
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> hotFixDeleteStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("hot_fix_delete") {
                })
                .map((MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>) mqSchemaStringTuple2 -> new Tuple3<>(mqSchemaStringTuple2.f0, mqSchemaStringTuple2.f1, "hot_fix_delete"))
                .returns(TypeInformation.of(new TypeHint<Tuple3<ControlMessage, String, String>>() {}))
                .process(new Index2PPReadFunction())
                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        ControlMQSchema controlMQInfo;
                        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
                        MQSchema originMq = controlMessage.getMqInfo();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();
                        String priority = controlMessageStringStringTuple3.f1;
                        String hbaseInfo = controlMessageStringStringTuple3.f2;
                        String ppId = originMq.getStandard_info().getPp_id();
                        String indexId = originMq.getStandard_info().getIndex_id();
                        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(hbaseInfo, Index2PPSchema.class);
                        List<String> ppIdList = index2PPInfo.getPp_id_list();
                        // 记录：热修删除，母库index_id需软删除，置于secondControlFusionSchema中,用以删除使用
                        if (ppIdList.contains(ppId)) {
                            // 将add_pp_id加上，避免重刷等场景导致的关系异常
                            controlMQInfo = new ControlMQSchema(null, new ControlMQSchema.ControlFusionSchema(indexId, ppIdList, null, null, ppId));
                        } else {
                            ppIdList.add(ppId);
                            controlMQInfo = new ControlMQSchema(null, new ControlMQSchema.ControlFusionSchema(indexId, ppIdList, null, null, ppId));
                        }
                        traceMsg.addEvent("standard hot_fix_delete","controlMQInfo:"+GsonUtil.BeanToJson(controlMQInfo));
                        originMq.setControl_info(controlMQInfo);
                        controlMessage.setMqInfo(originMq);
                        collector.collect(new Tuple2<>(controlMessage, priority));
                    }
                });

        //split 场景->传融合->分拆后的pp_id传聚合
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> splitStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("split") {
                })
                .map(new MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public Tuple3<ControlMessage, String, String> map(Tuple2<ControlMessage, String> controlMessageStringTuple2) throws Exception {
                        return new Tuple3<>(controlMessageStringTuple2.f0, controlMessageStringTuple2.f1, "split");
                    }
                })
                .process(new Index2PPReadFunction())
                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        ControlMQSchema controlMQInfo;
                        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
                        MQSchema originMq = controlMessage.getMqInfo();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();
                        String priority = controlMessageStringStringTuple3.f1;
                        String hbaseInfo = controlMessageStringStringTuple3.f2;

                        String indexId = originMq.getStandard_info().getIndex_id();
                        String ppId = originMq.getStandard_info().getPp_id();
                        String messageType = originMq.getMessage_type();

                        if (ppId.endsWith(AccessUtil.ParentChild)){
                            traceMsg.addEvent("can't "+ messageType + " "+ AccessUtil.ParentChild+" ppid","ppid:"+ppId);
                            traceMsg.addErrorCode(ControlConst.UPDATE_RELATIONSHIP_FINISHED);
                            traceMsg.writeEvents();
                            return;
                        }

                        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(hbaseInfo, Index2PPSchema.class);
                        List<String> ppIdList = index2PPInfo.getPp_id_list();
                        if (ppIdList.contains(ppId)){
                            ppIdList.remove(ppId);    //明确ppid是否会为新ppid
                            if (ppIdList.size()>0){
                                controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId, ppIdList,null,ppId,null));
                            }
                            //分拆后的index_id不再包含pp数据，删除关系库中index_id数据，并增加反关系
                            else controlMQInfo = new ControlMQSchema(null,new ControlMQSchema.ControlFusionSchema(indexId, ppIdList,null,ppId,null));
                            traceMsg.addEvent("standard split","controlMQInfo:"+GsonUtil.BeanToJson(controlMQInfo));
                            originMq.setControl_info(controlMQInfo);
                            controlMessage.setMqInfo(originMq);
                            controlMessage.setTraceMsg(traceMsg);
                            collector.collect(new Tuple2<>(controlMessage, priority));
                        }
                        else {
                            ControlConst.traceLog(traceMsg,"standard split pp_id error","pp_id:"+ppId,ControlConst.SPLIT_PPID_NOTEXIST_ERROR);
                        }

                    }
                });

        //merge场景->传融合
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> mergeStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("merge"){})
                .map(new MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public Tuple3<ControlMessage, String, String> map(Tuple2<ControlMessage, String> mqSchemaStringTuple2) throws Exception {
                        return new Tuple3<>(mqSchemaStringTuple2.f0, mqSchemaStringTuple2.f1, ControlConst.MERGE);
                    }
                })
                .process(new IndexReadFunction())
                .process(new Index2PPReadFunction())
                .map((MapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>) mqSchemaStringStringTuple3 -> new Tuple2<>(mqSchemaStringStringTuple3.f0, mqSchemaStringStringTuple3.f1))
                .returns(TypeInformation.of(new TypeHint<Tuple2<ControlMessage, String>>(){}));

        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> multimergeStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>(ControlConst.MULTI_MERGE){})
                .map(new MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public Tuple3<ControlMessage, String, String> map(Tuple2<ControlMessage, String> controlMessageStringTuple2) throws Exception {
                        return new Tuple3<>(controlMessageStringTuple2.f0, controlMessageStringTuple2.f1, ControlConst.MULTI_MERGE);
                    }
                })
                .process(new IndexReadFunction())
                .process(new Index2PPReadFunction())
                .map(new MapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public Tuple2<ControlMessage, String> map(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) throws Exception {
                        return new Tuple2<>(controlMessageStringStringTuple3.f0, controlMessageStringStringTuple3.f1);
                    }
                });


        // Todo: 零件解绑 > 流入指定簇 开发
        // split-specified-cluster-传融合
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> splitspecifiedclusterStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("split_specified_cluster") {
                })
                .map(new MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public Tuple3<ControlMessage, String, String> map(Tuple2<ControlMessage, String> controlMessageStringTuple2) throws Exception {
                        return new Tuple3<>(controlMessageStringTuple2.f0, controlMessageStringTuple2.f1, "split-specified-cluster");
                    }
                })
                .uid("split-specified-cluster-init")
                .process(new Index2PPReadFunction())
                .uid("split-specified-cluster-joinhbase")
                .map(new MapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public Tuple2<ControlMessage, String> map(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) throws Exception {
                        return new Tuple2<>(controlMessageStringStringTuple3.f0, controlMessageStringStringTuple3.f1);
                    }
                })
                .uid("split-specified-cluster-etl");


        // Todo: 零件解绑->新增簇 开发
        // split-independent-cluster:零件解绑，解绑后的ppid需要独立成簇，不走聚合
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> splitindependentclusterStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("split_independent_cluster") {
                })
                .map((MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>) controlMessageStringTuple2 -> new Tuple3<>(controlMessageStringTuple2.f0, controlMessageStringTuple2.f1, "split-independent-cluster")).uid("split-independent-cluster-init")
                .returns(TypeInformation.of(new TypeHint<Tuple3<ControlMessage, String, String>>() {}))
                .process(new Index2PPReadFunction())
                .uid("split-independent-cluster-joinhbase")
                .map(new MapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public Tuple2<ControlMessage, String> map(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) throws Exception {
                        return new Tuple2<>(controlMessageStringStringTuple3.f0, controlMessageStringStringTuple3.f1);
                    }
                }).uid("split-independent-cluster-etl");

        // Todo: 零件解绑->自然流 开发
        // split-no-reverse:零件解绑，解绑后的ppid不写反关系，走聚合
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> splitnoreverseStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("split_no_reverse") {
                })
                .map((MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>) controlMessageStringTuple2 -> new Tuple3<>(controlMessageStringTuple2.f0, controlMessageStringTuple2.f1, "split-no-reverse"))
                .returns(TypeInformation.of(new TypeHint<Tuple3<ControlMessage, String, String>>() {}))
                .uid("split-no-reverse-init")
                .process(new Index2PPReadFunction())
                .uid("split-no-reverse-joinhbase")
                .map(new MapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public Tuple2<ControlMessage, String> map(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) throws Exception {
                        return new Tuple2<>(controlMessageStringStringTuple3.f0, controlMessageStringStringTuple3.f1);
                    }
                })
                .uid("split-no-reverse-etl");

        //todo:重刷零件删除->解绑 开发
        /*
        refresh_delete:零件解绑，解绑后的ppid不走聚合，直接删除；
        触发场景：pp之前可能正常准入，但在进行数据重刷时，由于ner或准入规则调整，可能由正常准入转变为准入失败，而对于这样的pp数据已经在关系数据、母库数据中存在，需要进行分拆。
        * */

        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> refreshDeleteStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>(ControlConst.REFRESH_DELETE) {
                })
                .map(new MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public Tuple3<ControlMessage, String, String> map(Tuple2<ControlMessage, String> controlMessageStringTuple2) throws Exception {
                        return new Tuple3<>(controlMessageStringTuple2.f0, controlMessageStringTuple2.f1, ControlConst.REFRESH_DELETE);
                    }
                })
                .uid("refresh_delete_init")
                .process(new PP2IndexPosReadFunction())
                .uid("refresh_delete_joinhbase_getpp")
                .map(new MapFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public Tuple3<ControlMessage, String, String> map(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) throws Exception {
                        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
                        String priority = controlMessageStringStringTuple3.f1;
                        String pp2IdnexhbaseInfo = controlMessageStringStringTuple3.f2;

                        PP2IndexPosRelSchema pp2IndexInfo = GsonUtil.GsonToBean(pp2IdnexhbaseInfo, PP2IndexPosRelSchema.class);
                        String indexId = pp2IndexInfo.getIndex_id();
                        // 对应的indexId临时存储到ControlFusionSchema中，不对外使用，control自行内部使用
                        ControlMQSchema controlMQSchema = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId, null, null, null, null));
                        controlMessage.getTraceMsg().addEvent("refresh_delete pp2index etl", "controlMQSchema:" + GsonUtil.BeanToJson(controlMQSchema));
                        controlMessage.getMqInfo().setControl_info(controlMQSchema);
                        return new Tuple3<>(controlMessage, priority, ControlConst.REFRESH_DELETE);
                    }
                }).uid("refresh_delete_pp2index_etl")
                .process(new Index2PPReadFunction())
                .uid("refresh_delete_index2pps_etl")
                .map((MapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>) res -> new Tuple2<>(res.f0, res.f1))
                .returns(TypeInformation.of(new TypeHint<Tuple2<ControlMessage, String>>() {}))
                .uid("refresh_delete_etl");

        /*
        poi_platform_new_poi:运营平台 new_poi，不流经聚合，独立成簇；
         */
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> poiPlaiformNewStreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>(ControlConst.PoiPlatformNewPoi) {
                })
                .flatMap(new FlatMapFunction<Tuple2<ControlMessage, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public void flatMap(Tuple2<ControlMessage, String> controlMessageStringTuple2, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {

                        ControlMessage input = controlMessageStringTuple2.f0;
                        TraceMsg traceMsg = input.getTraceMsg();
                        //  需要的input
                        String pp_id = input.getMqInfo().getStandard_info().getPp_id();
                        List<String> pp_ids = new ArrayList<>();
                        pp_ids.add(pp_id);
                        String operation_type = input.getMqInfo().getStandard_info().getMessage_type();
                        ControlMQSchema controlMQSchema = new ControlMQSchema();
                        ControlMQSchema.ControlFusionSchema firstFusionSchema = new ControlMQSchema.ControlFusionSchema();

                        traceMsg.addEvent("msg_type_from_std", operation_type);

                        firstFusionSchema.setAdd_pp_id(pp_id);
                        firstFusionSchema.setPp_ids(pp_ids);

                        controlMQSchema.setFirstControlFusionSchema(firstFusionSchema);
                        input.getMqInfo().setControl_info(controlMQSchema);
                        collector.collect(controlMessageStringTuple2);
                    }
                });

        /*
        poi_platform_add_child：运营平台，新增父子点关系，不产生真正零件，父子点关系写入
        */
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> poiplatformAddRelationstreamOperator = standTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>(ControlConst.PoiPlatformUpdateParentchildRelationship) {
                })
                .process(new ProcessFunction<Tuple2<ControlMessage, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public void processElement(Tuple2<ControlMessage, String> controlMessageStringTuple2, ProcessFunction<Tuple2<ControlMessage, String>, Tuple2<ControlMessage, String>>.Context context, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        ControlMessage controlMessage = controlMessageStringTuple2.f0;
                        ControlMQSchema controlInfo = controlMessage.getMqInfo().getControl_info();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();

                        ControlMQSchema.ControlAddParentchildRelationSchema controlAddParentchildRelationSchema = controlInfo.getControlAddParentchildRelationSchema();
                        if (controlAddParentchildRelationSchema == null) {
                            ControlConst.traceLog(traceMsg, "poi_platform add parentchild relationship error", "controlAddParentchildRelationSchema is null", ControlConst.POIPLATFORM_PARENTCHILD_RELATIONSHIP_FAILED_ERROR);
                        } else {
                            String node_tp = controlAddParentchildRelationSchema.getNode_tp();
                            HashMap<String, String> parentInfo = controlAddParentchildRelationSchema.getParentInfo();
                            ArrayList<String> childInfo = controlAddParentchildRelationSchema.getChildInfo();
                            if (!node_tp.equals("parent") && !node_tp.equals("child")) {
                                ControlConst.traceLog(traceMsg, "poi_platform add parentchild relationship error", "data_tp incorrect", ControlConst.POIPLATFORM_PARENTCHILD_RELATIONSHIP_FAILED_ERROR);
                            } else if (node_tp.equals("parent") && parentInfo == null) {
                                ControlConst.traceLog(traceMsg, "poi_platform add parentchild relationship error", "parentInfo incorrect", ControlConst.POIPLATFORM_PARENTCHILD_RELATIONSHIP_FAILED_ERROR);
                            } else if (node_tp.equals("child") && childInfo == null) {
                                ControlConst.traceLog(traceMsg, "poi_platform add parentchild relationship error", "childInfo incorrect", ControlConst.POIPLATFORM_PARENTCHILD_RELATIONSHIP_FAILED_ERROR);
                            } else {
                                traceMsg.addEvent("poi_platform add parentchild relationship", GsonUtil.BeanToJson(controlAddParentchildRelationSchema));
                                collector.collect(controlMessageStringTuple2);
                            }
                        }
                    }
                });

        // 聚合输入分场景处理
        ControlAggregateProcess controlAggregateProcess = new ControlAggregateProcess(aggregatehighKafka, aggregatemidKafka, aggregatelowKafka, isTestEnv);
        DataStream<Tuple2<ControlMessage, String>> aggregatetoFusionDataStream = controlAggregateProcess.aggregateProcess(env);

        // data mining算法挖掘打标流入
        ControlDataminingProcess controlDataminingProcess = new ControlDataminingProcess(controlConfig,env);
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> dataminingtoFusionStream = controlDataminingProcess.dataminingProcess(getFlinkKafkaInteractor);

        //融合模块调用
        DataStream<Tuple2<ControlMessage, String>> standardtoFusionDataStream = updateNoAggregateStreamOperator.union(hotFixUpdateStreamOperator,hotFixDeleteStreamOperator,mergeStreamOperator,splitspecifiedclusterStreamOperator,splitindependentclusterStreamOperator,refreshDeleteStreamOperator,multimergeStreamOperator,poiPlaiformNewStreamOperator,poiplatformAddRelationstreamOperator);
        /*
        * 这里需注意，调用融合模块后返还的并不仅仅为融合成功的，也包含融合失败的数据，需要先做判断。
        * */
        SingleOutputStreamOperator<Tuple4<Boolean, ControlMessage, String,Boolean>> fussionSuccessDataStreamPart1 = standardtoFusionDataStream.union(aggregatetoFusionDataStream).union(dataminingtoFusionStream)
                .flatMap(new FlatMapFunction<Tuple2<ControlMessage, String>, Tuple2<ControlMessage,String>>() {
                    @Override
                    public void flatMap(Tuple2<ControlMessage, String> controlMessageStringTuple2, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        ControlMessage controlMessage = controlMessageStringTuple2.f0;
                        MQSchema mqInfo = controlMessage.getMqInfo();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();
                        traceMsg.addEvent("before fusion",GsonUtil.BeanToJson(mqInfo));
                        controlMessage.setTraceMsg(traceMsg);
                        collector.collect(new Tuple2<>(controlMessage,controlMessageStringTuple2.f1));
                    }
                })
                .flatMap(new FusionRichMapFunction(isTestEnv))
                .name("interact with fusion");
        fussionSuccessDataStreamPart1.process(new HbaseWriteFunction());
        //splitStreamOperator  特殊处理:splitStreamOperator需在分拆写入关系库后发到聚合重新自聚
        //splitnoreverseStreamOperator 特殊处理：splitnoreverseStreamOperator需在分拆写入关系库后（不写反关系）发到聚合重新自聚
        DataStream<Tuple2<ControlMessage, String>> splitNeedAggUnionStreamOperator = splitStreamOperator.union(splitnoreverseStreamOperator);
        SingleOutputStreamOperator<Tuple4<Boolean, ControlMessage, String,Boolean>> fussionSuccessDataStreamPart2 = splitNeedAggUnionStreamOperator
                .flatMap(new FlatMapFunction<Tuple2<ControlMessage, String>, Tuple2<ControlMessage,String>>() {
                    @Override
                    public void flatMap(Tuple2<ControlMessage, String> controlMessageStringTuple2, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        ControlMessage controlMessage = controlMessageStringTuple2.f0;
                        MQSchema mqInfo = controlMessage.getMqInfo();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();
                        traceMsg.addEvent("before fusion",GsonUtil.BeanToJson(mqInfo));
                        controlMessage.setTraceMsg(traceMsg);
                        collector.collect(new Tuple2<>(controlMessage,controlMessageStringTuple2.f1));
                    }
                })
                .flatMap(new FusionRichMapFunction(isTestEnv));
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> splittoAggregateDataStream = fussionSuccessDataStreamPart2.process(new HbaseWriteFunction());
        // 写入分发,分发只需要区分两个：高优先级与正常优先级
        DataStream<Tuple4<Boolean, ControlMessage, String,Boolean>> fussionSuccessDataStream = fussionSuccessDataStreamPart1.union(fussionSuccessDataStreamPart2);
        SingleOutputStreamOperator<String> toDistributeTagDataStream = fussionSuccessDataStream
                .filter(t -> t.f0).name("filter fussion sucess and index change")
                .process(new OutputToDistributeTag())
                .name("output to distribute tag");
        // 分发只需要区分两个：高优先级与正常优先级
        DataStream<String> toDistributeHighOutput = toDistributeTagDataStream.getSideOutput(new OutputTag<String>(ControlConst.highLabel) {});
        DataStream<String> toDistributeLowOutput = toDistributeTagDataStream.getSideOutput(new OutputTag<String>(ControlConst.lowLable){});

        // TODO:分发模块临时人工指定，后续需配置后解析
        String highDistributeTopic = controlConfig.getKafka_output_distribute_topic_high();
        String normalDistributeTopic = controlConfig.getKafka_output_distribute_topic_low();
        String kafkaOutputDistributeBootstrapServers = controlConfig.getKafka_output_distribute_bootstrap_servers_high();

//        String highDistributeTopic = "map_poi.distribute_high_priority_test";
//        String normalDistributeTopic = "map_poi.distribute_low_priority_test";

        Properties distributeProperties = new Properties();
        distributeProperties.setProperty("bootstrap.servers", kafkaOutputDistributeBootstrapServers);
        distributeProperties.setProperty("security.protocol", "SASL_PLAINTEXT");
        distributeProperties.setProperty("sasl.mechanism", "PLAIN");
        distributeProperties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");
        distributeProperties.setProperty("max.request.size","10485760");
        KafkaSink<String> highDistributeOutputbuild = KafkaSink.<String>builder().setRecordSerializer(new KafkaRecordSerializationSchema<String>() {
                    @Override
                    public ProducerRecord<byte[], byte[]> serialize(String s, KafkaSinkContext kafkaSinkContext, Long aLong) {
                        return new ProducerRecord<>(highDistributeTopic, s.getBytes(StandardCharsets.UTF_8));
                    }
                }).setKafkaProducerConfig(distributeProperties)
                .setDeliverGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
        KafkaSink<String> normalDistributeOutputbulid = KafkaSink.<String>builder().setRecordSerializer(new KafkaRecordSerializationSchema<String>() {
                    @Override
                    public ProducerRecord<byte[], byte[]> serialize(String s, KafkaSinkContext kafkaSinkContext, Long aLong) {
                        return new ProducerRecord<>(normalDistributeTopic, s.getBytes(StandardCharsets.UTF_8));
                    }
                }).setKafkaProducerConfig(distributeProperties)
                .setDeliverGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
        toDistributeHighOutput.sinkTo(highDistributeOutputbuild);
        toDistributeLowOutput.sinkTo(normalDistributeOutputbulid);


        // 写入聚合
        DataStream<Tuple2<ControlMessage, String>> toAggregateDataStream = newpoiStreamOperator.union(updateaggregateStreamOperator, refreshStreamOperator,splittoAggregateDataStream,updateNoAggregateConverAggregateStreamOperator);
        SingleOutputStreamOperator<String> toAggregateTagDataStream = toAggregateDataStream.process(new OutputToAggregateTag()).name("output to aggregate tag");

        toAggregateTagDataStream.getSideOutput(new OutputTag<String>(ControlConst.highLabel){}).addSink(highKafkaOut);
        toAggregateTagDataStream.getSideOutput(new OutputTag<String>(ControlConst.midLabel){}).addSink(midKafkaOut);
        toAggregateTagDataStream.getSideOutput(new OutputTag<String>(ControlConst.lowLable){}).addSink(lowKafkaOut);

        env.execute("control start");
    }

    public static Tuple2<ControlMessage,String> collectToFussion(Tuple3<ControlMessage, String, String> mqSchemaStringStringTuple3){
        ControlMQSchema controlMQInfo;
        ControlMessage controlMessage = mqSchemaStringStringTuple3.f0;
        MQSchema originMq = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        String priority = mqSchemaStringStringTuple3.f1;
        String hbaseInfo = mqSchemaStringStringTuple3.f2;
        String ppId = originMq.getStandard_info().getPp_id();
        String indexId = originMq.getStandard_info().getIndex_id();
        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(hbaseInfo, Index2PPSchema.class);
        List<String> ppIdList = index2PPInfo.getPp_id_list();
        if (ppIdList.contains(ppId)){
            // 将add_pp_id加上，避免重刷等场景导致的关系异常
            controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId, ppIdList, null, null, ppId));
        }
        else {
            ppIdList.add(ppId);
            controlMQInfo=new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId,ppIdList,null,null,ppId));
        }
        traceMsg.addEvent("stanard hot_fix_update","controlMQInfo:"+GsonUtil.BeanToJson(controlMQInfo));
        originMq.setControl_info(controlMQInfo);
        controlMessage.setMqInfo(originMq);
        controlMessage.setTraceMsg(traceMsg);
        return new Tuple2<>(controlMessage,priority);
    }

    public static MQSchema changeProducer(MQSchema mqInfo){
        mqInfo.setProducer(Producer.CONTROL);
        return mqInfo;
    }
}

class PriorityFunction implements FlatMapFunction<String, Tuple2<ControlMessage, String>> {
    String priority;
    String source;
    boolean isTestEnv;

    public PriorityFunction(String priority,String source, boolean isTestEnv) {
        this.priority = priority;
        this.source = source;
        this.isTestEnv = isTestEnv;
    }

    @Override
    public void flatMap(String s, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
        String errCode;
        TraceMsg.InitTrace(this.isTestEnv);
        TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_CONTROL);
        traceMsg.is_test_env = this.isTestEnv;
        traceMsg.priority = priority;
        traceMsg.raw_message = s;
        try {
            MQSchema mqSchema = GsonUtil.GsonToBean(s, MQSchema.class);
            traceMsg.addEvent("origin control message",GsonUtil.BeanToJson(mqSchema.getControl_info()));
            mqSchema.setProducer(Producer.CONTROL);
            if (mqSchema.getControl_info() != null && mqSchema.getControl_info().getControlAddParentchildRelationSchema() != null){
                ControlMQSchema.ControlAddParentchildRelationSchema controlAddParentchildRelationSchema = mqSchema.getControl_info().getControlAddParentchildRelationSchema();
                mqSchema.setControl_info(new ControlMQSchema(controlAddParentchildRelationSchema));
            }
            else mqSchema.setControl_info(new ControlMQSchema());
            traceMsg.addEvent("init control message",GsonUtil.BeanToJson(mqSchema.getControl_info()));
            String ppId = mqSchema.getStandard_info().getPp_id();
            String traceId = mqSchema.getDebug_info().getTrace_id();
            String version = mqSchema.getDebug_info().getVersion();
            String region = mqSchema.getRegion();
            traceMsg.trace_id = traceId;
            traceMsg.pp_id = ppId;
            traceMsg.version = version;
            traceMsg.region = region;
            traceMsg.source = mqSchema.getStandard_info().getSource();
            traceMsg.addEvent(source+" PriorityFunction","data init succeed");
            ControlMessage controlMessage = new ControlMessage(mqSchema, traceMsg);
            collector.collect(new Tuple2<>(controlMessage,priority));
        }
        catch (Exception e){
            String messageType = "invalid message parse error";
            if (Objects.equals(source, ControlConst.standardLabel)) errCode = ControlConst.STANDARD_INVALID_MESSAGE_ERROR;
            else errCode = ControlConst.AGGREGATE_INVALID_MESSAGE_ERROR;
            ControlConst.traceLog(traceMsg,messageType, CommonUtil.getStackTrace(e),errCode);

        }
    }
}




