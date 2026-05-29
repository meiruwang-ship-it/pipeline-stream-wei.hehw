package com.shopee.map.access;

import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import com.google.gson.Gson;
import com.shopee.map.schema.OperationOdsSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.utils.GsonUtil;
import org.hashids.Hashids;

import java.util.Arrays;
import java.util.Collections;
import java.util.Random;
import java.util.UUID;

public class ODSOperation {
    private static String[] randomRegion = {"0","1","2","3","4","5","6","7","8","9","a","b","c","d","e","f"};
    private static String generateIndexId() {
        Hashids hashids = new Hashids("ID");
        return randomRegion[new Random().nextInt(16)] + hashids.encode(new Random().nextInt(100000),System.currentTimeMillis() - 1667232000000L);
    }

    // rowkey生成,避免倾斜
    private static String generateRowkey(String rawID) {
        String md5 = Hashing.md5().hashString(rawID, Charsets.UTF_8).toString().substring(0,5);
        String rowKey = md5 + "_" + rawID;
        return rowKey;
    }
    public static MsgInfo process(InputMessage inputMessage) {
        TraceMsg traceMsg = TraceMsg.newAccessTraceMsg();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.source = inputMessage.getSource();

        try {
            OperationOdsSchema operationOdsSchema = new Gson().fromJson(inputMessage.content_str, OperationOdsSchema.class);

            // 初始化traceMsg
            System.out.println(operationOdsSchema.toString());
            // trace_id
            UUID uuid = UUID.randomUUID();
            DebugInfo debugInfo = new DebugInfo(inputMessage.source, uuid.toString(), inputMessage.getVersion());
            traceMsg.trace_id = uuid.toString();
            traceMsg.version = inputMessage.getVersion();

            traceMsg.addEvent("operation_ods_start", "");

            // 检查过滤
            String msgType = AccessUtil.OperationType(operationOdsSchema.getFix_type());
            if (msgType.equals(AccessUtil.OperationMerge)) {
                traceMsg.index_id = operationOdsSchema.getMerge_info().getOther_index();
                if (operationOdsSchema.getMerge_info() == null ||
                        (operationOdsSchema.getMerge_info().getMain_index().length() == 0
                                || operationOdsSchema.getMerge_info().getOther_index().length() == 0)) {
                    traceMsg.addEvent("operation_merge_msg_format_error", GsonUtil.BeanToJson(operationOdsSchema));
                    traceMsg.addErrorCode(AccessUtil.AccessOperationMergeErr);
                    return null;
                }
            } else if (msgType.equals(AccessUtil.OperationSplit)) {
                traceMsg.index_id = operationOdsSchema.getSplit_info().getIndex();
                if (operationOdsSchema.getSplit_info() == null ||
                        (operationOdsSchema.getSplit_info().getIndex().length() == 0|| operationOdsSchema.getSplit_info().getPpid().length() == 0)) {
                    traceMsg.addEvent("operation_split_msg_format_error", GsonUtil.BeanToJson(operationOdsSchema));
                    traceMsg.addErrorCode(AccessUtil.AccessOperationSplitErr);
                    return null;
                }
            } else if(msgType.equals(AccessUtil.OperationSplitSpecifiedCluster)) {
                traceMsg.index_id = operationOdsSchema.getSplit_specified_cluster_info().getIndex();
                if (operationOdsSchema.getSplit_specified_cluster_info() == null ||
                        (operationOdsSchema.getSplit_specified_cluster_info().getIndex().length() == 0
                            || operationOdsSchema.getSplit_specified_cluster_info().getPpid().length() == 0
                            || operationOdsSchema.getSplit_specified_cluster_info().getOther_index().length() == 0)) {
                    traceMsg.addEvent("operation_split_specified_cluster_msg_format_error", GsonUtil.BeanToJson(operationOdsSchema));
                    traceMsg.addErrorCode(AccessUtil.AccessOperationSplitSpecifiedClusterErr);
                    return null;
                }
            } else if(msgType.equals(AccessUtil.OperationSplitIndependentCluster)) {
                traceMsg.index_id = operationOdsSchema.getSplit_independent_cluster_info().getIndex();
                if (operationOdsSchema.getSplit_independent_cluster_info() == null ||
                        (operationOdsSchema.getSplit_independent_cluster_info().getIndex().length() == 0
                                || operationOdsSchema.getSplit_independent_cluster_info().getPpid().length() == 0)) {
                    traceMsg.addEvent("operation_split_independent_cluster_msg_format_error", GsonUtil.BeanToJson(operationOdsSchema));
                    traceMsg.addErrorCode(AccessUtil.AccessOperationSplitIndependentClusterErr);
                    return null;
                }
            } else if(msgType.equals(AccessUtil.OperationSplitNoReverse)) {
                traceMsg.index_id = operationOdsSchema.getSplit_no_reverse_info().getIndex();
                if (operationOdsSchema.getSplit_no_reverse_info() == null ||
                        (operationOdsSchema.getSplit_no_reverse_info().getIndex().length() == 0
                                || operationOdsSchema.getSplit_no_reverse_info().getPpid().length() == 0)) {
                    traceMsg.addEvent("operation_split_no_reverse_msg_format_error", GsonUtil.BeanToJson(operationOdsSchema));
                    traceMsg.addErrorCode(AccessUtil.AccessOperationSplitNoReverseErr);
                    return null;
                }
            } else if (msgType.equals(AccessUtil.OperartionMultiMerge)) {
                traceMsg.index_id = operationOdsSchema.getMulti_merge_info().getMain_index();
                if (operationOdsSchema.getMulti_merge_info() == null ||
                        operationOdsSchema.getMulti_merge_info().getMain_index().length() == 0
                        || operationOdsSchema.getMulti_merge_info().getOther_indexs().size() == 0
                        || operationOdsSchema.getMulti_merge_info().getOther_indexs().stream().anyMatch(ele->ele.length() == 0)
                        ){
                    traceMsg.addEvent("operation_multi_merge_msg_format_error",GsonUtil.BeanToJson(operationOdsSchema));
                    traceMsg.addErrorCode(AccessUtil.AccessOperartionMultiMergeErr);
                    return null;
                }
            }

            // 存入 hbase
            //SnowFlakeGenerateIdWorker snowFlakeGenerateIdWorker = new SnowFlakeGenerateIdWorker(0L,0L);
            //String odsID = snowFlakeGenerateIdWorker.generateNextId();
            String odsID = GenerateID.generateIndexId(inputMessage.region);
            String rowKey = generateRowkey(odsID);
            traceMsg.addEvent("new_poi", "rowKey:" + rowKey);

            traceMsg.ods_id = rowKey;
            MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, msgType, debugInfo, inputMessage.getPriority(), inputMessage.region);
            traceMsg.addEvent("msg_info", GsonUtil.BeanToJson(msgInfo));

            ODSContent odsContent = new ODSContent(inputMessage.content_str, debugInfo, msgInfo);
            ODSHbase.putODS(rowKey,odsContent, inputMessage.region, traceMsg);

            String message_type = traceMsg.message_type + "_write_hbase_success";
            String message_content = GsonUtil.BeanToJson(odsContent);
            traceMsg.addEvent(message_type, message_content);

            return msgInfo;
        } catch (Exception e) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("catch_error");
            traceMsg.addEvent("catch_error", CommonUtil.getStackTrace(e));
            return null;
        } finally {
            AccessUtil.addErrcode(traceMsg);
            traceMsg.writeEvents();
        }
    }



}
