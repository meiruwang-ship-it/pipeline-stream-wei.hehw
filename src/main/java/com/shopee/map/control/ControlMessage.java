package com.shopee.map.control;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceMsg;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public final class ControlMessage implements Cloneable {
    private MQSchema mqInfo;  //消息体信息
    private TraceMsg traceMsg; // trace信息

    public ControlMessage(TraceMsg traceMsg) {
        this.traceMsg = traceMsg;
    }

    public static TraceMsg inputtraceMsg(TraceMsg traceMsg){
        return traceMsg;
    }

    @Override
    public ControlMessage clone() throws CloneNotSupportedException {
        ControlMessage controlMessage = (ControlMessage) super.clone();
        MQSchema mqSchema = this.getMqInfo().clone();
        TraceMsg traceMsg = this.getTraceMsg().clone();
        controlMessage.setMqInfo(mqSchema);
        controlMessage.setTraceMsg(traceMsg);
        return controlMessage;
    }
}
