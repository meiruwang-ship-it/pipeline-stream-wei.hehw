package com.shopee.map.control;

import com.shopee.map.control.hbaseprocessfunction.Index2PPReadFunction;
import com.shopee.map.control.hbaseprocessfunction.PP2IndexPosReadFunction;
import com.shopee.map.schema.*;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Objects;

public class ControlAggregateProcess {
    private FlinkKafkaConsumer<String> aggregatehighKafka;
    private FlinkKafkaConsumer<String> aggregatemidKafka;
    private FlinkKafkaConsumer<String> aggregatelowKafka;
    boolean isTestEnv;

    private final static Logger LOGGER = LoggerFactory.getLogger("control");


    public ControlAggregateProcess(FlinkKafkaConsumer<String> aggregatehighKafka,FlinkKafkaConsumer<String> aggregatemidKafka,FlinkKafkaConsumer<String> aggregatelowKafka, boolean isTestEnv){
        this.aggregatehighKafka = aggregatehighKafka;
        this.aggregatemidKafka = aggregatemidKafka;
        this.aggregatelowKafka = aggregatelowKafka;
        this.isTestEnv = isTestEnv;
    }

    public DataStream<Tuple2<ControlMessage, String>> aggregateProcess(StreamExecutionEnvironment env){
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> aggregateHigh = env.addSource(aggregatehighKafka).setParallelism(100).flatMap(new PriorityFunction(ControlConst.highLabel,ControlConst.aggregateLabel, this.isTestEnv)).setParallelism(100);
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> aggregateMid = env.addSource(aggregatemidKafka).setParallelism(100).flatMap(new PriorityFunction(ControlConst.midLabel,ControlConst.aggregateLabel, this.isTestEnv)).setParallelism(100);
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> aggregateLow = env.addSource(aggregatelowKafka).setParallelism(100).flatMap(new PriorityFunction(ControlConst.lowLable,ControlConst.aggregateLabel, this.isTestEnv)).setParallelism(100);

        DataStream<Tuple2<ControlMessage, String>> aggregateDataStream = aggregateHigh.union(aggregateMid, aggregateLow).rebalance();

        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> aggregateTagDataStream = aggregateDataStream.process(new AggregteOutputTag()).name("aggregate input tag");
        // 聚合后无indexid输出场景处理
        // TODO:无indexid输出场景，需要用pp去关系库中关联,看此pp在关系库中是否有关系存在。
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> aggregateWithoutIndexDataStream   =
            aggregateTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("aggregate without indexid") {
            })
            .flatMap(new AggregateWithoutIndexProcess())
            .map(new MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String,String>>() {
                @Override
                public Tuple3<ControlMessage, String, String> map(Tuple2<ControlMessage, String> controlMessageStringTuple2) throws Exception {
                    return new Tuple3<>(controlMessageStringTuple2.f0,controlMessageStringTuple2.f1,"aggregate");
                }
            })
            .process(new PP2IndexPosReadFunction())
            .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>>() {
                @Override
                public void flatMap(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple3<ControlMessage, String, String>> collector) throws Exception {
                    ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
                    MQSchema mqInfo = controlMessage.getMqInfo();
                    TraceMsg traceMsg = controlMessage.getTraceMsg();
                    String priority = controlMessageStringStringTuple3.f1;
                    String hbaseInfo = controlMessageStringStringTuple3.f2;
                    if (hbaseInfo == null){

                        traceMsg.addEvent("aggregate without indexid relation first","hbaseInfo:"+hbaseInfo);
                        // 关系库中检索不到，表明此pp_id之前未在关系库中有记录，自己独立成簇
                        controlMessage.setTraceMsg(traceMsg);
                        // aggregate_without_indexid_relation_first:聚合无indexid输出且初次形成关系
                        collector.collect(new Tuple3<>(controlMessage,priority,"aggregate_without_indexid_relation_first"));
                    }
                    else {
                        // hbaseInfo not null:关系库中检索到，需要依据index查找对应的pp_ids信息，根据pp_ids判断是否要继承关系or拆删除关系
                        /*继承关系：index下只有一个pp，那pp直接继承此index，透传给融合，关系库无需更新；
                        * 拆删关系：一个index包含多个pp，此时pp需要独立成簇，将pp从pps中拆出来，原先的pps进行重融；
                        * */
                        // 本身就有source，
                        traceMsg.addEvent("aggregate without indexid relation before","hbaseInfo:"+hbaseInfo);
                        PP2IndexPosRelSchema pp2IndexPosRelInfo = GsonUtil.GsonToBean(hbaseInfo, PP2IndexPosRelSchema.class);
                        String indexId = pp2IndexPosRelInfo.getIndex_id();
                        // 关系库中的indexid放于controlinfo中
                        ControlMQSchema controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId, null, null, null, null));
                        mqInfo.setControl_info(controlMQInfo);
                        controlMessage.setMqInfo(mqInfo);
                        controlMessage.setTraceMsg(traceMsg);
                        //aggregate_without_indexid_relation_before:聚合无indexid输出且绑定过关系
                        collector.collect(new Tuple3<>(controlMessage,priority,"aggregate_without_indexid_relation_before"));
                    }
                }
            })
            .process(new Index2PPReadFunction())
            .map(new MapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                @Override
                public Tuple2<ControlMessage, String> map(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) throws Exception {
                    return new Tuple2<>(controlMessageStringStringTuple3.f0, controlMessageStringStringTuple3.f1);
                }
            });



        // 聚合后有index_id输出场景处理
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> aggregateWithIndexDataStream = aggregateTagDataStream.getSideOutput(new OutputTag<Tuple2<ControlMessage, String>>("aggregate with indexid") {
                })
                .map(new MapFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public Tuple3<ControlMessage, String, String> map(Tuple2<ControlMessage, String> mqSchemaStringTuple2) throws Exception {
                        return new Tuple3<>(mqSchemaStringTuple2.f0, mqSchemaStringTuple2.f1, "aggregate");
                    }
                })
                .process(new PP2IndexPosReadFunction())
                .flatMap(new FlatMapFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>>() {
                    @Override
                    public void flatMap(Tuple3<ControlMessage, String, String> mqSchemaStringStringTuple3, Collector<Tuple3<ControlMessage, String, String>> collector) throws Exception {
                        ControlMessage controlMessage = mqSchemaStringStringTuple3.f0;
                        MQSchema mqSchema = controlMessage.getMqInfo();
                        TraceMsg traceMsg = controlMessage.getTraceMsg();
                        String hbaseInfo = mqSchemaStringStringTuple3.f2;
                        String priority = mqSchemaStringStringTuple3.f1;
                        if (hbaseInfo == null) {
                            // 关系库中检索不到，表明此ppid与index_id是初次绑定
                            traceMsg.addEvent("aggregate first","hbaseInfo:"+hbaseInfo);
                            controlMessage.setTraceMsg(traceMsg);
                            collector.collect(new Tuple3<>(controlMessage, priority, "aggregate_first"));
                        } else {
                            PP2IndexPosRelSchema pp2IndexPosInfo = GsonUtil.GsonToBean(hbaseInfo, PP2IndexPosRelSchema.class);
                            String aggregateIndexid = mqSchema.getAggregate_info().getIndex_id();
                            String pp2IndexPosInfoIndex_id = pp2IndexPosInfo.getIndex_id();
                            if (aggregateIndexid != null){
                                if (Objects.equals(aggregateIndexid, pp2IndexPosInfoIndex_id)) {
                                    // 聚合与关系库中的indexid一致
                                    traceMsg.addEvent("aggregate with same index","hbaseInfo:"+hbaseInfo);
                                    controlMessage.setTraceMsg(traceMsg);
                                    collector.collect(new Tuple3<>(controlMessage, priority, "aggregate_with_same_index"));
                                }
                                // 聚合和关系库中的index_id不一致,关系库中的indexid放于controlinfo中
                                else {
                                    ControlMQSchema controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(pp2IndexPosInfoIndex_id, null, null, null, null));
                                    traceMsg.addEvent("aggregate with different index","hbaseInfo:"+hbaseInfo);
                                    mqSchema.setControl_info(controlMQInfo);
                                    controlMessage.setTraceMsg(traceMsg);
                                    controlMessage.setMqInfo(mqSchema);
                                    collector.collect(new Tuple3<>(controlMessage, priority, "aggregate_with_diff_index"));
                                }
                            }
                            else ControlConst.traceLog(traceMsg,"aggregate with indexid aggregateIndexid error","aggregateIndexid is null",ControlConst.AGGREGATE_INVALID_INDEXID_ERROR);

                        }
                    }
                }).process(new Index2PPReadFunction())
                .map(new MapFunction<Tuple3<ControlMessage, String, String>, Tuple2<ControlMessage, String>>() {
                    @Override
                    public Tuple2<ControlMessage, String> map(Tuple3<ControlMessage, String, String> mqSchemaStringStringTuple3) throws Exception {
                        return new Tuple2<>(mqSchemaStringStringTuple3.f0, mqSchemaStringStringTuple3.f1);
                    }
                });
        DataStream<Tuple2<ControlMessage, String>> aggregate2fusionDataStream = aggregateWithIndexDataStream.union(aggregateWithoutIndexDataStream);
        return aggregate2fusionDataStream;



    }
}
