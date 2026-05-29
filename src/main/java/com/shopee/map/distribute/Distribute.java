package com.shopee.map.distribute;

import com.shopee.map.schema.DistributeSchema;
import com.shopee.map.schema.InfoSchema;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedList;
import java.util.List;
import java.util.Objects;
import java.util.Properties;

public class Distribute {
    public final static Logger LOGGER = LoggerFactory.getLogger(Distribute.class);
    public static void main(String[] args) throws Exception {
        // TODO:完善整体trace信息
        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties properties = parameterTool.getProperties();
        String istestEnvParamter = properties.getProperty("isTestEnv");
        // System.out.println("istestEnvParamter:"+istestEnvParamter);
        boolean isTestEnv = Objects.equals(istestEnvParamter,"true");
        // System.out.println("isTestEnv:"+isTestEnv);
        DistributeCofig distributeCofig = DistributeCofig.init(isTestEnv);
        System.out.println("distributeCofig:"+GsonUtil.BeanToJson(distributeCofig));
        System.out.println(distributeCofig);


        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        EnvironmentSettings tabSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tabEnv = StreamTableEnvironment.create(env, tabSettings);

        env.getConfig().setGlobalJobParameters(distributeCofig);

        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointInterval(10*60* 1000L);
        env.getCheckpointConfig().setCheckpointTimeout(10*60*1000L);

        env.setParallelism(100);
//        TODO: 增加配置化模块-输入
        String highTopic1 = distributeCofig.kafka_input_control_topic_high;
        String highTopic = distributeCofig.getKafka_input_control_topic_high();
        String highServers = distributeCofig.getKafka_input_control_bootstrap_servers_high();
        String highCg = distributeCofig.getKafka_input_control_cg_high();

        String normalTopic = distributeCofig.getKafka_input_control_topic_low();
        String normalServers = distributeCofig.getKafka_input_control_bootstrap_servers_low();
        String normalCg = distributeCofig.getKafka_input_control_cg_low();
        // 分发模块只区分两个优先级：高优、正常优先级
        DataStreamSource<Tuple3<MQSchema,String, TraceMsg>> highDataStreamSource = env.fromSource(DistributeUtil.getKfkSource(highTopic, highCg, DistributeConst.highLabel,highServers), WatermarkStrategy.noWatermarks(), "source-high");
        DataStreamSource<Tuple3<MQSchema,String,TraceMsg>> normalDataStreamSource = env.fromSource(DistributeUtil.getKfkSource(normalTopic, normalCg,DistributeConst.lowLable,normalServers), WatermarkStrategy.noWatermarks(), "source-low");

        DataStream<Tuple3<MQSchema, String,TraceMsg>> dataStreamSource = highDataStreamSource.union(normalDataStreamSource).rebalance().process(new TraceInit(isTestEnv));

        SingleOutputStreamOperator<Tuple4<DistributeSchema, String, TraceMsg, String>> indexEtlStreamOperator = dataStreamSource
                .process(new ProcessFunction<Tuple3<MQSchema, String, TraceMsg>, Tuple3<MQSchema, String, TraceMsg>>() {
                    @Override
                    public void processElement(Tuple3<MQSchema, String, TraceMsg> mqSchemaStringTraceMsgTuple3, ProcessFunction<Tuple3<MQSchema, String, TraceMsg>, Tuple3<MQSchema, String, TraceMsg>>.Context context, Collector<Tuple3<MQSchema, String, TraceMsg>> collector) throws Exception {
                        String source = mqSchemaStringTraceMsgTuple3.f0.getStandard_info().getSource();
                        Boolean isNeedDistribute = mqSchemaStringTraceMsgTuple3.f0.getIs_need_distribute();
                        TraceMsg traceMsg = mqSchemaStringTraceMsgTuple3.f2;

                        if (source.equals(AccessUtil.PoiPlatform) || (isNeedDistribute != null && isNeedDistribute)){
                            collector.collect(mqSchemaStringTraceMsgTuple3);
                        }
                        else {
                            Distribute.LOGGER.error("not poi_platform,don't need distribute","source:"+source);
                            traceMsg.addEvent("not poi_platform,don't need distribute","source:"+source);
                            traceMsg.addErrorCode(DistributeConst.NO_NEED_DISTRIBUTE);
                            traceMsg.writeEvents();
                        }
                    }
                })
                .process(new IndexHbaseJoin())
                .process(new RegionAdaptProcess())
                .flatMap(new FlatMapFunction<Tuple3<DistributeSchema, String, TraceMsg>, Tuple4<DistributeSchema, String, TraceMsg, String>>() {
                    @Override
                    public void flatMap(Tuple3<DistributeSchema, String, TraceMsg> distributeSchemaStringTraceMsgTuple3, Collector<Tuple4<DistributeSchema, String, TraceMsg, String>> collector) throws Exception {
                        DistributeSchema distributeInfo = distributeSchemaStringTraceMsgTuple3.f0;
                        String priority = distributeSchemaStringTraceMsgTuple3.f1;
                        TraceMsg traceMsg = distributeSchemaStringTraceMsgTuple3.f2;

                        /*当list中存有null值，写入parquet格式不允许，所以在此增加兜底逻辑，转换处理
                        *目前已发现zipcode中存在null值
                        * */
                        InfoSchema.AdminInfo adminInfo = distributeInfo.getAdmin_info();
                        List<String> zipcodeList = adminInfo.getZipcode();
                        LinkedList<String> newzipcodeList = new LinkedList<>();
                        for (String ele:zipcodeList){
                            if (ele != null){
                                newzipcodeList.add(ele);
                            }
                            else {
                                newzipcodeList.add("");
                            }
                        }
                        adminInfo.setZipcode(newzipcodeList);
                        distributeInfo.setAdmin_info(adminInfo);

                        try {
                            String region = distributeInfo.getRegion();
                            collector.collect(new Tuple4<>(distributeInfo, priority, traceMsg, region));
                        } catch (Exception e) {
                            DistributeConst.traceLog(traceMsg,"get region error",CommonUtil.getStackTrace(e),DistributeConst.GET_REGION_ERROR);
                        }
                    }
                });
        // 高优数据
        SingleOutputStreamOperator<Tuple2<String, String>> highOutputStreamOperator = indexEtlStreamOperator.filter(t -> Objects.equals(t.f1, DistributeConst.highLabel))
                .flatMap(new FlatMapFunction<Tuple4<DistributeSchema, String, TraceMsg, String>, Tuple2<String, String>>() {
                    @Override
                    public void flatMap(Tuple4<DistributeSchema, String, TraceMsg, String> distributeSchemaStringTraceMsgStringTuple4, Collector<Tuple2<String, String>> collector) throws Exception {
                        DistributeSchema distributeInfo = distributeSchemaStringTraceMsgStringTuple4.f0;
                        TraceMsg traceMsg = distributeSchemaStringTraceMsgStringTuple4.f2;
                        // boolean is_sink_to_kafka_success = false;
                        // if(!is_sink_to_kafka_success){
                        //     is_sink_to_kafka_success = true;
                        //     traceMsg.notifyPoiPlatformPipelineDistributeSucceed("sink into kafka success");
                        // }
                        String indexId = distributeInfo.getIndex_id();
                        traceMsg.addEvent("sink into kafka","distributeInfo:"+GsonUtil.BeanToJson(distributeInfo));
                        traceMsg.addErrorCode(DistributeConst.SINK_TO_KFK_SUCCESS);


                        boolean is_sink_to_kafka_success = false;
                        if(!is_sink_to_kafka_success){
                            is_sink_to_kafka_success = true;
                            traceMsg.notifyPoiPlatformPipelineDistributeSucceed("sink into kafka success");
                        }

                        traceMsg.writeEvents();

                        collector.collect(new Tuple2<>(indexId, GsonUtil.BeanToJson(distributeInfo)));
                    }
                });
        // 高优数据写入kafka
        String outputKfkTopic = distributeCofig.getKafka_output_search_topic_high();
        String outputKfkServers = distributeCofig.getKafka_output_search_bootstrap_servers_high();
        KafkaSink<Tuple2<String, String>> kfkSink = DistributeUtil.getKfkSink(outputKfkTopic,outputKfkServers);
        // 经与检索侧对齐，kafka topic仅有一个partition
        highOutputStreamOperator.setParallelism(1).sinkTo(kfkSink).setParallelism(1).name("sink to high topic");



        // 全部增量数据写入到hdfs中
//        String path = "hdfs://R2/projects/map_poi/hive/dev_map_poi/app_pipeline_parse_map_poi_index_hourly";
        String path = distributeCofig.getHourly_distribute_hdfs_path();


        indexEtlStreamOperator.map(new MapFunction<Tuple4<DistributeSchema, String, TraceMsg, String>, DistributeSchema>() {
            @Override
            public DistributeSchema map(Tuple4<DistributeSchema, String, TraceMsg, String> distributeSchemaStringTraceMsgStringTuple4) throws Exception {
                DistributeSchema distributeInfo = distributeSchemaStringTraceMsgStringTuple4.f0;
                TraceMsg traceMsg = distributeSchemaStringTraceMsgStringTuple4.f2;
                // 注意：这里不一定成功，具体看invoke的日志
                traceMsg.addEvent("sink into hdfs","distributeInfo:"+GsonUtil.BeanToJson(distributeInfo));
                traceMsg.addErrorCode(DistributeConst.SINK_TO_HDFS_SUCCESS);
                traceMsg.writeEvents();
                return distributeInfo;
            }
        }).returns(TypeInformation.of(DistributeSchema.class))
            .addSink(new DistributeFileSink(path))
            .setParallelism(1)
            .name("sink to hdfs");
        
        env.execute();

    }
}
