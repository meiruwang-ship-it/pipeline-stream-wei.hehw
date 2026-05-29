package com.shopee.map.dashboard;

import com.shopee.map.schema.StatisticSchema;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/12/27 18:05
 */
public class ProduceNumWindowFunction implements WindowFunction<Long, StatisticSchema.MysqlSchema, StatisticSchema.Key, TimeWindow> {
//    @Override
//    public void apply(String key, TimeWindow window, Iterable<Long> input, Collector<String> out) throws Exception {
//        StatisticSchema.MysqlSchema mysqlSchema = GsonUtil.GsonToBean(key, StatisticSchema.MysqlSchema.class);
//        /*处理量统计输出*/
//        out.collect("----------------窗口时间：" + window.getEnd());
//        out.collect(
//                "数据源: " + mysqlSchema.getSource()
//                        + "  批次: " + mysqlSchema.getVersionId()
//                        + " 模块: " + mysqlSchema.getModule()
//                        + " 错误码: " + mysqlSchema.getErrorCodes()
//                        + " 分钟: " + mysqlSchema.getMinuteCode()
//                        + "  处理量: " + input.iterator().next()
//        );
//    }

    @Override
    public void apply(StatisticSchema.Key key, TimeWindow window, Iterable<Long> iterable, Collector<StatisticSchema.MysqlSchema> out) throws Exception {
        /*处理量统计输出*/
        out.collect(key.transMysqlSchema(iterable.iterator().next()));
    }
}
