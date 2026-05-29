package com.shopee.map.access;

import com.shopee.map.utils.GsonUtil;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;


public class AccessProcessFunction extends ProcessFunction<InputMessage, MsgInfo> {
    private static final Logger logger = LoggerFactory.getLogger(AccessProcessFunction.class);
    static AccessConfig config;
    static com.shopee.map.fusion.HbaseUtil hbase;


    @Override
    public void processElement(InputMessage inputMessage, ProcessFunction<InputMessage, MsgInfo>.Context context, Collector<MsgInfo> collector) throws Exception {
        MsgInfo msgInfo = Core.processODS(inputMessage);
        if (msgInfo != null) {
            if (inputMessage.is_need_distribute) {
                msgInfo.is_need_distribute = true;
            }
            collector.collect(msgInfo);
        }
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }
}
