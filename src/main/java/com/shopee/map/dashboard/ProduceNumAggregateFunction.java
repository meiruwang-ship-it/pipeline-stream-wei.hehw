package com.shopee.map.dashboard;

import com.shopee.map.schema.StatisticSchema;
import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * @Description 每分钟处理量聚合类
 * @Author wei.hehw
 * @Date 2022/12/27 17:06
 */
public class ProduceNumAggregateFunction implements AggregateFunction<StatisticSchema.MysqlSchema, Long, Long> {
    /**
     * @Author wei.hehw
     * @Description 创建累加器保存中间状态
     * @Date 2022/12/27 17:17
     **/
    @Override
    public Long createAccumulator() {
        return 0L;
    }

    /**
     * @Author wei.hehw
     * @Description 将元素添加到累加器并返回新的累加器
     * @Date 2022/12/27 17:25
     **/
    @Override
    public Long add(StatisticSchema.MysqlSchema value, Long accumulator) {
        return accumulator+1;
    }

    /**
     * @Author wei.hehw
     * @Description 从累加器提取结果
     * @Date 2022/12/27 17:27
     **/
    @Override
    public Long getResult(Long accumulator) {
        return accumulator;
    }

    /**
     * @Author wei.hehw
     * @Description 累加器合并
     * @Date 2022/12/27 17:27
     **/
    @Override
    public Long merge(Long a, Long b) {
        return a+b;
    }

}
