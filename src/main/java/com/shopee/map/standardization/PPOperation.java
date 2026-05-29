package com.shopee.map.standardization;

import com.shopee.map.access.DebugInfo;
import com.shopee.map.access.ODSContent;
import com.shopee.map.access.ODSHbase;
import com.shopee.map.schema.*;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;


public class PPOperation {


    public static StdMQSchema processOperation(InputMessage inputMessage) {
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.region = inputMessage.getRegion();

        try {
            traceMsg.trace_id = inputMessage.getDebugInfo().getTrace_id();
            traceMsg.version = inputMessage.getDebugInfo().getVersion();

            String message_type = "operation_pp_start";
            String message_content = GsonUtil.BeanToJson(inputMessage);
            traceMsg.addEvent(message_type, message_content);

            // 取出 ods
            ODSContent odsContent = newOds(inputMessage, traceMsg);
            message_type = "operation_ods";
            message_content = GsonUtil.BeanToJson(odsContent);
            traceMsg.addEvent(message_type, message_content);

            return operationMQ(GsonUtil.GsonToBean(odsContent.getOriginContent(), OperationOdsSchema.class), odsContent.getDebugInfo(), inputMessage, traceMsg);
        }catch (Exception e) {
            traceMsg.addEvent("catch_error", CommonUtil.getStackTrace(e));
            traceMsg.has_error = true;
            return null;
        } finally {
            traceMsg.writeEvents();
        }
    }

    public static StdMQSchema operationMQ(OperationOdsSchema odsSchema, DebugInfo debugInfo, InputMessage inputMessage, TraceMsg traceMsg) {
        StdMQSchema mq = new StdMQSchema();

        String msgType = AccessUtil.OperationType(odsSchema.getFix_type());
        mq.setMessage_type(msgType);
        mq.setProducer(Producer.STANDARD);
        mq.setPp_id("");
        mq.setSend_time(System.currentTimeMillis() / 1000);
        DebugSchema dbs = new DebugSchema();
        dbs.setTrace_id(debugInfo.getTrace_id());
        mq.setDebug_info(dbs);

        StandardSchema ss = new StandardSchema();
        if (msgType.equals(AccessUtil.OperationMerge)) {
            ss.setPp_id("");
            ss.setIndex_id(odsSchema.getMerge_info().getMain_index());
            ss.setOther_index_id(odsSchema.getMerge_info().getOther_index());
            traceMsg.index_id = odsSchema.getMerge_info().getOther_index();
        } else if (msgType.equals(AccessUtil.OperationSplit)) {
            ss.setPp_id(odsSchema.getSplit_info().getPpid());
            ss.setIndex_id(odsSchema.getSplit_info().getIndex());
            traceMsg.index_id = odsSchema.getSplit_info().getIndex();
        }

        ss.setSource(AccessUtil.Operation);
        ss.setMessage_type(msgType);
        mq.setStandard_info(ss);
        mq.setPriority(inputMessage.getPriority());

        return mq;
    }

    public static ODSContent newOds(InputMessage inputMessage, TraceMsg traceMsg) {
        String value = PPHbase.getOds(inputMessage.ods_id, inputMessage.region, traceMsg);

        return ODSHbase.ODSContentFromJson(value);
    }
}
