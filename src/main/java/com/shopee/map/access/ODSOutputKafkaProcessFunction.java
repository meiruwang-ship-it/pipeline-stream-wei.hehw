package com.shopee.map.access;

import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ODSOutputKafkaProcessFunction implements FlatMapFunction<MsgInfo, String> {

    private static final Logger logger= LoggerFactory.getLogger(ODSOutputKafkaProcessFunction.class);

    String priority;

    public ODSOutputKafkaProcessFunction(String priority) {
        this.priority = priority;
    }

    @Override
    public void flatMap(MsgInfo msgInfo, Collector<String> collector) {
        if (this.priority.equals(msgInfo.priority)) {
            String msgStr = GsonUtil.BeanToJson(msgInfo);
            collector.collect(msgStr);
        }

    }
}
