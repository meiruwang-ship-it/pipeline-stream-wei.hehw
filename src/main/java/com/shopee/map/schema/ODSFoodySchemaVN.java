package com.shopee.map.schema;

import com.shopee.map.aggregate.AggregateConst;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Date;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/5/5 15:15
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ODSFoodySchemaVN {
    private TraceMsg traceMsg;

    private String id;
    private Double latitude;
    private Double longitude;
    private String address;
    private Long foody_uid;
    private String ods_id;
    private int version;
    private String unique_id;

    public String provideRawId()
    {
        return unique_id;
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
