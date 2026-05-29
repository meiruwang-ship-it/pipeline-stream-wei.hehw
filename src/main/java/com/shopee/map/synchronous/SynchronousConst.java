package com.shopee.map.synchronous;

import com.shopee.map.schema.SynIndexSchema;
import com.shopee.map.schema.SynPpSchema;
import com.shopee.map.schema.TraceMsg;
import org.apache.flink.util.OutputTag;

public class SynchronousConst {
    // 错误类别
    public static final String READ_KAFKA_MESSAGE_ERROR = "READ_KAFKA_MESSAGE_ERROR";
    public static final String BUILD_SYN_ERROR = "BUILD_SYN_ERROR";
    public static final String JSON_PARSE_ERROR = "JSON_PARSE_ERROR";
    public static final String INDEX_SUCCESS = "INDEX_SUCCESS";
    public static final String PP_SUCCESS = "PP_SUCCESS";

    // 私有，外部不能直接访问
    private static final OutputTag<SynIndexSchema> INDEX_OUTPUT_TAG = 
            new OutputTag<SynIndexSchema>("index-stream") {};
    private static final OutputTag<SynPpSchema> PP_OUTPUT_TAG = 
            new OutputTag<SynPpSchema>("pp-stream") {};

    // 提供公有getter方法
    public static OutputTag<SynIndexSchema> getIndexOutputTag() {
        return INDEX_OUTPUT_TAG;
    }
    public static OutputTag<SynPpSchema> getPpOutputTag() {
        return PP_OUTPUT_TAG;
    }
    // 需要同步的只有high优先级数据（SynchronousConst模块强制置为high）
    public static final String LABEL = "high";
    public static void traceLog(TraceMsg traceMsg, String messageType, String messageContent, String errCode){
        traceMsg.addEvent(messageType,messageContent);
        traceMsg.addErrorCode(errCode);
        traceMsg.has_error = Boolean.TRUE;
        traceMsg.writeEvents();
    }
    public static void traceIndexSuccess(TraceMsg traceMsg, String messageType, String messageContent){
        traceMsg.addEvent(messageType,messageContent);
        traceMsg.addErrorCode(INDEX_SUCCESS);
        traceMsg.has_error = Boolean.FALSE;
        traceMsg.writeEvents();
    }
    public static void tracePpSuccess(TraceMsg traceMsg, String messageType, String messageContent){
        traceMsg.addEvent(messageType,messageContent);
        traceMsg.addErrorCode(PP_SUCCESS);
        traceMsg.has_error = Boolean.FALSE;
        traceMsg.writeEvents();
    }
}
