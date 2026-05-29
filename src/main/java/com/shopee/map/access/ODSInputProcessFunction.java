package com.shopee.map.access;

import com.shopee.map.aggregate.AggregateConst;
import com.shopee.map.aggregate.AggregateMessage;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ODSInputProcessFunction implements FlatMapFunction<String, InputMessage> {

    private static final Logger logger= LoggerFactory.getLogger(ODSInputProcessFunction.class);

    String priority;
    boolean isTestEnv;

    public ODSInputProcessFunction(String priority, boolean isTestEnv) {
        String msg = "init_InputProcessFunctionNew: " + priority + ", address: " + this.hashCode();
        logger.error(msg);
        this.priority = priority;
        this.isTestEnv = isTestEnv;
    }

    @Override
    public void flatMap(String inputMsg, Collector<InputMessage> collector) {
        String msg = "receiver_msg: " + inputMsg;
        logger.error(msg);
        InputMessage inputMessage;
        try {
            inputMessage = GsonUtil.GsonToBean(inputMsg, InputMessage.class);
            inputMessage.setPriority(this.priority);
            TraceMsg.InitTrace(this.isTestEnv);
            inputMessage.traceMsg = TraceMsg.newAccessTraceMsg();
            if (inputMessage.trace_id != null && inputMessage.trace_id.length() > 0) {inputMessage.traceMsg.trace_id = inputMessage.trace_id;}
            collector.collect(inputMessage);
        } catch (Exception e) {
            logger.error("bad_input: \ninput: " + inputMsg + "\nexception: " + e.toString());
            TraceMsg traceMsg = TraceMsg.newAccessTraceMsg();
            traceMsg.raw_message = inputMsg;
            traceMsg.has_error = true;
            traceMsg.addErrorCode(AggregateConst.ECODE_INPUT_PROCESS_EXCEPTION);

            traceMsg.message_type = "transform_input_msg_exception";
            traceMsg.message_content = CommonUtil.getStackTrace(e);
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            traceMsg.writeEvents();
        }
    }
}
