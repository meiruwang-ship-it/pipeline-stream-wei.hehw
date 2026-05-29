package com.shopee.map.control;

import com.google.gson.JsonSyntaxException;
import com.shopee.map.schema.*;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ControlDataminingProcess {
    private ControlConfig controlConfig;
    private StreamExecutionEnvironment env;


    public SingleOutputStreamOperator<Tuple2<ControlMessage, String>> dataminingProcess(GetFlinkKafkaInteractor getFlinkKafkaInteractor){
        KafkaSource<String> dataminingKafka = getFlinkKafkaInteractor.getDataminingKafka();
        SingleOutputStreamOperator<Tuple2<ControlMessage, String>> process = env.fromSource(dataminingKafka, WatermarkStrategy.noWatermarks(), "dataminingKafka")
                .setParallelism(100)
                .rebalance()
                .process(new ControlDataminingProcessFunction(controlConfig)).setParallelism(100)
                .name("dataminingKafka process")
                .process(new ProcessFunction<ControlMessage, Tuple2<ControlMessage, String>>() {
                    @Override
                    public void processElement(ControlMessage controlMessage, ProcessFunction<ControlMessage, Tuple2<ControlMessage, String>>.Context context, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
                        collector.collect(Tuple2.of(controlMessage, ControlConst.lowLable));
                    }
                })
                .name("dataminingKafka schema adapt").setParallelism(100);
        return process;


    }
}

class ControlDataminingProcessFunction extends ProcessFunction<String,ControlMessage>{

    private static final ArrayList<String> REGIONLIST = new ArrayList<>(Arrays.asList("ID","MY","VN","PH","TH","BR","SG","TW"));
    private static final String source = "label";

    private ControlConfig controlConfig;

    public ControlDataminingProcessFunction(ControlConfig controlConfig){
        this.controlConfig = controlConfig;
    }

    @Override
    public void processElement(String s, ProcessFunction<String, ControlMessage>.Context context, Collector<ControlMessage> collector) throws Exception {
        String trace_id = UUID.randomUUID().toString();
        TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_CONTROL);
        traceMsg.raw_message = s;
        traceMsg.setTrace_id(trace_id);
        try{
            DataMiningSchema dataMiningSchema = GsonUtil.GsonToBean(s, DataMiningSchema.class);
            traceMsg.index_id = dataMiningSchema.getIndex_id();
            traceMsg.version = dataMiningSchema.getVersion();
            if (dataMiningSchema.getOperation_type() != null){
                if (REGIONLIST.contains(dataMiningSchema.getRegion().toUpperCase(Locale.ROOT))){
                    traceMsg.region = dataMiningSchema.getRegion().toUpperCase(Locale.ROOT);
                    AtomicBoolean status = new AtomicBoolean(true);
                    ArrayList<String> datamingLabelmapKeys = this.controlConfig.getDataming_labelmap_keys();
                    if (dataMiningSchema.getLabel_map() != null){
                        dataMiningSchema.getLabel_map().keySet().forEach(key->{
                            if (!datamingLabelmapKeys.contains(key) || !key.startsWith("data_mining")){
                                status.set(false);
                            }
                        });
                    }
                    else status.set(false);

                    if (status.get()){
                        String region = dataMiningSchema.getRegion().toUpperCase(Locale.ROOT);

                        // 构造StandardSchema
                        StandardSchema standardSchema = new StandardSchema();
                        standardSchema.setSource(source);
                        standardSchema.setIndex_id(dataMiningSchema.getIndex_id());

                        // 构造ControlMQSchema
                        ControlMQSchema.ControlFusionSchema controlFusionSchema = new ControlMQSchema.ControlFusionSchema();
                        controlFusionSchema.setIndex_id(dataMiningSchema.getIndex_id());
                        controlFusionSchema.setOperationType(dataMiningSchema.getOperation_type());
                        controlFusionSchema.setLabel_map(dataMiningSchema.getLabel_map());
                        ControlMQSchema controlMQSchema = new ControlMQSchema(controlFusionSchema);

                        // 构造DebugSchema
                        DebugSchema debugSchema = new DebugSchema(trace_id, dataMiningSchema.getVersion());


                        // 构造MQSchema
                        MQSchema mqSchema = new MQSchema();
                        mqSchema.setProducer(Producer.CONTROL);
                        mqSchema.setRaw_msg(s);
                        mqSchema.setRegion(region);
                        mqSchema.setSend_time(System.currentTimeMillis()/1000);
                        mqSchema.setControl_info(controlMQSchema);
                        mqSchema.setStandard_info(standardSchema);
                        mqSchema.setDebug_info(debugSchema);

                        traceMsg.addEvent("control mq info",GsonUtil.BeanToJson(mqSchema));

                        // 构造ControlMessage
                        ControlMessage controlMessage = new ControlMessage(mqSchema, traceMsg);

                        collector.collect(controlMessage);
                    }
                    else {
                        ControlConst.traceLog(traceMsg,"datamining label_map keys exception","label_map key invalid",ControlConst.DATAMINING_LABEL_KEY_INVALID_ERROR);
                    }
                }
                else {
                    ControlConst.traceLog(traceMsg,"datamining region exception","region invalid",ControlConst.DATAMINING_REGION_INVALID_ERROR);
                }
            }
            else {
                ControlConst.traceLog(traceMsg,"datamining operation_type exception", "operation_type invalid",ControlConst.DATAMINING_OPERATIONTYPE_INVALID_ERROR);
            }


        }catch (JsonSyntaxException jsonSyntaxException){
            ControlConst.traceLog(traceMsg,"datamining origin info schema exception", CommonUtil.getStackTrace(jsonSyntaxException),ControlConst.DATAMINING_SCHEMA_ERROR);
        }

    }
}

