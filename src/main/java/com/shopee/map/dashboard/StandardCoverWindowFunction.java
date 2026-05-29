package com.shopee.map.dashboard;

import com.shopee.map.schema.StatisticSchema;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/12/28 11:24
 */
public class StandardCoverWindowFunction implements WindowFunction<StatisticSchema.StandardCoverSchema, StatisticSchema.StandardCoverSchema, StatisticSchema.StandCoverKey, TimeWindow> {
    @Override
    public void apply(StatisticSchema.StandCoverKey key, TimeWindow timeWindow, Iterable<StatisticSchema.StandardCoverSchema> iterable, Collector<StatisticSchema.StandardCoverSchema> collector) throws Exception {
        StatisticSchema.StandardCoverSchema result = iterable.iterator().next();
        result.setVersion_id(key.getVersion_id());
        result.setRegion(key.getRegion());
        result.setSource(key.getSource());
        collector.collect(result);
    }

}
