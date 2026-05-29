package com.shopee.map.standardization;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Locale;

public class OutputKafkaProcessFunction implements FlatMapFunction<MQSchema, String> {

    private static final Logger logger= LoggerFactory.getLogger(OutputKafkaProcessFunction.class);

    String priority;
    String extent_only_need_std = ""; // yes, 只使用std； no， 需要发生给聚合模块


    public OutputKafkaProcessFunction(String priority) {
        this.priority = priority;
    }

    public OutputKafkaProcessFunction(String priority, String extent_only_need_std) {
        this.priority = priority;
        this.extent_only_need_std = extent_only_need_std.toLowerCase(Locale.ROOT);
    }

    @Override
    public void flatMap(MQSchema msgInfo, Collector<String> collector) {
        if (msgInfo.getPriority().equals(this.priority)) {
            String msgStr = GsonUtil.BeanToJson(msgInfo);
            if (this.extent_only_need_std.equals("")) {
                collector.collect(msgStr);
                return;
            }
            String tag = msgInfo.getDebug_info().extra_info.getOrDefault("extent_only_need_std", "no").toLowerCase(Locale.ROOT);
            if (tag.equals(this.extent_only_need_std)) {
                collector.collect(msgStr);
            }
        }
    }
}
