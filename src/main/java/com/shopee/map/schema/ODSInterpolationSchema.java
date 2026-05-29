package com.shopee.map.schema;

import com.shopee.map.aggregate.AggregateConst;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Date;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/5/8 16:03
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ODSInterpolationSchema extends PPSchema {
    protected TraceMsg traceMsg;

    public String provideRawId()
    {
        return pp_id;
    }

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

}
