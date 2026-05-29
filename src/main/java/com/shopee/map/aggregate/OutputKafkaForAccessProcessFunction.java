package com.shopee.map.aggregate;

import com.shopee.map.schema.IndexESSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;

public class OutputKafkaForAccessProcessFunction implements FlatMapFunction<AggregateMessage, String> {

    private static final Logger logger= LoggerFactory.getLogger(OutputKafkaForAccessProcessFunction.class);

    String config_json;
    String priority;

    public OutputKafkaForAccessProcessFunction(String priority, AggregateConfig conf) {
        this.priority = priority;
        AggregateConfig config = conf;
        this.config_json = GsonUtil.BeanToJson(config);
    }

    @Override
    public void flatMap(AggregateMessage aggregateMessage, Collector<String> collector) {
        if (this.priority.equals(aggregateMessage.priority)
                && !aggregateMessage.traceMessage.has_error
                && aggregateMessage.outputMessageToAccessJson != null)
        {
            String output = aggregateMessage.outputMessageToAccessJson;
            collector.collect(output);
        }
    }
}
