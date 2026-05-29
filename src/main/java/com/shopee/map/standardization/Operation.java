package com.shopee.map.standardization;

import com.shopee.map.access.DebugInfo;
import com.shopee.map.access.ODSContent;
import com.shopee.map.schema.*;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.stream.Collectors;

public class Operation extends RichFlatMapFunction<InputMessage, MQSchema> {
    @Override
    public void close() throws Exception {
        super.close();
    }

    @Override
    public void flatMap(InputMessage inputMessage, Collector<MQSchema> collector) throws Exception {
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.version = inputMessage.getDebugInfo().getVersion();
        traceMsg.trace_id = inputMessage.getDebugInfo().getTrace_id();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.source = inputMessage.getSource();

        String message_type = "operation_pp_start";
        String message_content = GsonUtil.BeanToJson(inputMessage);
        traceMsg.addEvent(message_type, message_content);

        ODSContent odsContent  = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.ods_id, inputMessage.region, traceMsg), ODSContent.class);
        message_type = "hbase_query_result";
        message_content = GsonUtil.BeanToJson(odsContent);
        traceMsg.addEvent(message_type, message_content);

        OperationOdsSchema operationOds = GsonUtil.GsonToBean(odsContent.getOriginContent(), OperationOdsSchema.class);

        MQSchema stdMQSchema = operationMQ(operationOds, odsContent.getDebugInfo(), inputMessage,traceMsg);
        if (stdMQSchema != null){
            message_type = "mq_content";
            message_content = GsonUtil.BeanToJson(stdMQSchema);
            traceMsg.addEvent(message_type, message_content);

            traceMsg.pp_id = stdMQSchema.getPp_id();
            //traceMsg.index_id = stdMQSchema.getStandard_info().getIndex_id();

            traceMsg.writeEvents();
            collector.collect(stdMQSchema);
        }

    }

    public static MQSchema operationMQ(OperationOdsSchema odsSchema, DebugInfo debugInfo, InputMessage inputMessage,TraceMsg traceMsg) {
        MQSchema mq = new MQSchema();

        String msgType = AccessUtil.OperationType(odsSchema.getFix_type());
        mq.setMessage_type(msgType);
        mq.setProducer(Producer.STANDARD);
        mq.setPp_id("");
        mq.setSend_time(System.currentTimeMillis() / 1000);
        mq.setRegion(traceMsg.region);

        DebugSchema dbs = new DebugSchema();
        dbs.setTrace_id(debugInfo.getTrace_id());
        dbs.setVersion(debugInfo.getVersion());
        mq.setDebug_info(dbs);

        String message_type = "odsSchema";
        String message_content = GsonUtil.BeanToJson(odsSchema);
        traceMsg.addEvent(message_type, message_content);

        StandardSchema ss = new StandardSchema();
        if (msgType.equals(AccessUtil.OperationMerge)) {
            ss.setPp_id("");
            ss.setIndex_id(odsSchema.getMerge_info().getMain_index());
            ss.setOther_index_id(odsSchema.getMerge_info().getOther_index());
            traceMsg.setIndex_id(odsSchema.getMerge_info().getOther_index());
        } else if (msgType.equals(AccessUtil.OperationSplit)) {
            if (null != odsSchema.getSplit_info()) {
                ss.setPp_id(odsSchema.getSplit_info().getPpid());
                mq.setPp_id(odsSchema.getSplit_info().getPpid());
                ss.setIndex_id(odsSchema.getSplit_info().getIndex());
                traceMsg.setIndex_id(odsSchema.getSplit_info().getIndex());
            }
        } else if (msgType.equals(AccessUtil.OperationSplitSpecifiedCluster)) {
            if (null != odsSchema.getSplit_specified_cluster_info()) {
                ss.setPp_id(odsSchema.getSplit_specified_cluster_info().getPpid());
                ss.setIndex_id(odsSchema.getSplit_specified_cluster_info().getIndex());
                ss.setOther_index_id(odsSchema.getSplit_specified_cluster_info().getOther_index());
                mq.setPp_id(odsSchema.getSplit_specified_cluster_info().getPpid());
                traceMsg.setIndex_id(odsSchema.getSplit_specified_cluster_info().getPpid());
            }
        } else if (msgType.equals(AccessUtil.OperationSplitIndependentCluster)) {
            if (null != odsSchema.getSplit_independent_cluster_info()) {
                ss.setPp_id(odsSchema.getSplit_independent_cluster_info().getPpid());
                ss.setIndex_id(odsSchema.getSplit_independent_cluster_info().getIndex());
                mq.setPp_id(odsSchema.getSplit_independent_cluster_info().getPpid());
                traceMsg.setIndex_id(odsSchema.getSplit_independent_cluster_info().getIndex());
            }
        } else if (msgType.equals(AccessUtil.OperationSplitNoReverse)) {
            if (null != odsSchema.getSplit_no_reverse_info()) {
                ss.setPp_id(odsSchema.getSplit_no_reverse_info().getPpid());
                ss.setIndex_id(odsSchema.getSplit_no_reverse_info().getIndex());
                mq.setPp_id(odsSchema.getSplit_no_reverse_info().getPpid());
                traceMsg.setIndex_id(odsSchema.getSplit_no_reverse_info().getIndex());
            }
        } else if (msgType.equals(AccessUtil.OperartionMultiMerge)) {
            if (null != odsSchema.getMulti_merge_info()){
                ss.setPp_id("");
                ss.setIndex_id(odsSchema.getMulti_merge_info().getMain_index());
                List<String> otherIndexids = odsSchema.getMulti_merge_info().getOther_indexs().stream().distinct().collect(Collectors.toList());
                ss.setOther_index_ids((ArrayList<String>) otherIndexids);
                traceMsg.setIndex_id(odsSchema.getMulti_merge_info().getMain_index());
            }
            else {
                traceMsg.addEvent("multi_merge access_info error",GsonUtil.BeanToJson(odsSchema));
                traceMsg.addErrorCode("multi_merge access_info error");
                traceMsg.writeEvents();
                return null;
            }
        }
        ss.setSource(AccessUtil.Operation);
        ss.setMessage_type(msgType);
        mq.setStandard_info(ss);
        mq.setPriority(inputMessage.getPriority());

        return mq;
    }


}
