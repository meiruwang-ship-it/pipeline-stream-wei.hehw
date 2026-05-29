package com.shopee.map.standardization;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.StdMQSchema;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StandardizationProcessFunction extends ProcessFunction<InputMessage,MQSchema> {
    static StandardizationConfig config;
    static PPHbase ppHbase;
    boolean is_test_env;

    public StandardizationProcessFunction(boolean is_test_env){
        this.is_test_env = is_test_env;
    }

    @Override
    public void processElement(InputMessage inputMessage, ProcessFunction<InputMessage, MQSchema>.Context context, Collector<MQSchema> collector) throws Exception {
        MQSchema msgInfo = Core.processPP(inputMessage,ppHbase);
        if (msgInfo != null) {
            collector.collect(msgInfo);
        }
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        config = StandardizationConfig.getInstance(is_test_env);
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }
}
