package com.shopee.map.aggregate;

import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

public class TraceInitFunction implements FlatMapFunction<String, String> {

    private static final Logger logger= LoggerFactory.getLogger(TraceInitFunction.class);
    AggregateConfig config;

    public TraceInitFunction(AggregateConfig config) {
        this.config = config;
        TraceMsg.config = config;
    }

    @Override
    public void flatMap(String inputMsg, Collector<String> collector) {
        collector.collect(inputMsg);
    }

}
