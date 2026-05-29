package com.shopee.map.schema;

import com.shopee.map.aggregate.AggregateConst;
import lombok.Data;

import java.util.Date;
import java.util.Map;

/**
 * 静态数据源的抽象类
 *
 * @Description
 * @Author wei.hehw
 * @Date 2022/11/16 23:39
 */
@Data
public abstract class ODSAbstractSource {

    protected TraceMsg traceMsg;

    /**
     * @Author wei.hehw
     * @Description 初始化TraceMsg对象
     * @Date 2022/11/28 12:29
     * @param msg
     * @param originalMsg
     * @return void
     **/
    public void initTraceMsg(TraceMsg msg, String originalMsg){
        traceMsg = msg;
        String priority;
        long timeMilli = (new Date()).getTime() / 1000;
        if (timeMilli % 2 == 0 ) {
            priority = AggregateConst.lowLable;

        } else {
            priority = AggregateConst.highLabel;
        }
        traceMsg.priority = priority;
        traceMsg.raw_message = originalMsg;
        traceMsg.pp_id = provideRawId();
    }

    //接入层：获取raw_id
    public abstract String provideRawId();

    //标准层：数据解析成PPSchema
    public abstract PPSchema transPP();

    //构建标准化地址转化的入参数
    public abstract Map<String, String> buildStandardParam();

    public abstract Double getLat();

    public abstract Double getLon();

    public abstract String getPlaceName();

}
