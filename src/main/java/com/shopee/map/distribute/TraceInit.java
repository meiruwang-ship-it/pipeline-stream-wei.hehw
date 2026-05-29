package com.shopee.map.distribute;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceMsg;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

public class TraceInit extends ProcessFunction<Tuple3<MQSchema,String, TraceMsg>,Tuple3<MQSchema,String, TraceMsg>> {
    public boolean isTestEnv;

    public TraceInit(boolean isTestEnv){
        this.isTestEnv = isTestEnv;

    }

    @Override
    public void open(Configuration parameters) throws Exception {
        TraceMsg.InitTrace(this.isTestEnv);
        super.open(parameters);
    }

    @Override
    public void processElement(Tuple3<MQSchema, String, TraceMsg> mqSchemaStringTraceMsgTuple3, ProcessFunction<Tuple3<MQSchema, String, TraceMsg>, Tuple3<MQSchema, String, TraceMsg>>.Context context, Collector<Tuple3<MQSchema, String, TraceMsg>> collector) throws Exception {
        TraceMsg traceMsg = mqSchemaStringTraceMsgTuple3.f2;

        try{
            traceMsg.addEvent("init trace for platform","isTestEnv:"+this.isTestEnv);
        }
        catch (Exception ex){
            traceMsg.addEvent("init trace for platform failed","isTestEnv:"+this.isTestEnv);


        }
        collector.collect(mqSchemaStringTraceMsgTuple3);
    }
}
