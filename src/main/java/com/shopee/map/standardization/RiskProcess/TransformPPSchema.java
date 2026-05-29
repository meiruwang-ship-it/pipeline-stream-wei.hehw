package com.shopee.map.standardization.RiskProcess;

import com.shopee.map.schema.DistributeSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

public class TransformPPSchema extends ProcessFunction<Tuple3<InputMessage, PPSchema, TraceMsg>, String> {

    @Override
    public void processElement(Tuple3<InputMessage, PPSchema, TraceMsg> inputMessagePPSchemaTraceMsgTuple3, ProcessFunction<Tuple3<InputMessage, PPSchema, TraceMsg>, String>.Context context, Collector<String> collector) throws Exception {

        InputMessage inputMessage = inputMessagePPSchemaTraceMsgTuple3.f0;
        PPSchema ppSchema = inputMessagePPSchemaTraceMsgTuple3.f1;
        TraceMsg traceMsg = inputMessagePPSchemaTraceMsgTuple3.f2;

        //反作弊：1 对应（代表新增或修改），0对应（代表删除）
        if (ppSchema.getExtra_info().containsKey("status") && (
                ppSchema.getExtra_info().get("status").equals("0") ||
                        ppSchema.getExtra_info().get("status").equals("1")
        )) {
            traceMsg.addEvent("risk status", ppSchema.getExtra_info().get("status"));
            DistributeSchema.DistributionState state;
            if (ppSchema.getExtra_info().get("status").equals("0")) {
                state = DistributeSchema.DistributionState.DELETE;
            } else state = DistributeSchema.DistributionState.UPDATE;
            DistributeSchema distributeInfo = new DistributeSchema(ppSchema, state);
            String res = GsonUtil.BeanToJson(distributeInfo);
            traceMsg.addEvent("risk final distribute info", res);
            traceMsg.addErrorCode("RISK SUCCESS");
            traceMsg.writeEvents();
            collector.collect(res);
        } else {
            traceMsg.addEvent("invalid status", "");
            traceMsg.addErrorCode("INVALID STATUS");
            traceMsg.has_error = true;
            traceMsg.writeEvents();
        }
    }
}
