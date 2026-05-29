package com.shopee.map.control;

import com.shopee.map.schema.MsgToPoiPlatform;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import jodd.util.StringUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Table;

import java.io.IOException;
import java.util.Map;

import static com.shopee.map.utils.AccessUtil.PoiPlatform;

public class ControlConst {
    public static final String standardLabel = "standard";
    public static final String aggregateLabel = "aggregate";

    public static final String highLabel = "high";
    public static final String midLabel = "mid";
    public static final String lowLable = "low";

    //standard输入-分场景异常错误码
    public static final String STANDARD_INVALID_MESSAGE_ERROR = "STANDARD_INVALID_MESSAGE_ERROR";
    public static final String AGGREGATE_INVALID_MESSAGE_ERROR = "AGGREGATE_INVALID_MESSAGE_ERROR";

    public static final String FUSSION_INVALID_MESSAGE_ERROR = "FUSSION_INVALID_MESSAGE_ERROR";

    public static final String NEW_POI_NVALID_PPID_ERROR = "NEW_POI_NVALID_PPID_ERROR";
    public static final String UPDATE_NO_AGGREGATE_INVALID_PPID_ERROR = "UPDATE_NO_AGGREGATE_INVALID_PPID_ERROR";
    public static final String REFRESH_NVALID_PPID_ERROR = "REFRESH_NVALID_PPID_ERROR";

    public static final String UPDATE_AGGREGATE_NVALID_PPID_ERROR = "UPDATE_NO_AGGREGATE_NVALID_PPID_ERROR";
    public static final String UPDATE_AGGREGATE_FIND_INDEXID_ERROR = "UPDATE_AGGREGATE_FIND_INDEXID_ERROR";
    public static final String UPDATE_AGGREGATE_FIND_PPIDS_ERROR = "UPDATE_AGGREGATE_FIND_PPIDS_ERROR";

    public static final String HOT_FIX_UPDATE_FIND_PPIDS_ERROR = "HOT_FIX_UPDATE_FIND_PPIDS_ERROR";

    public static final String HOT_FIX_DELETE_FIND_PPIDS_ERROR = "HOT_FIX_DELETE_FIND_PPIDS_ERROR";

    public static final String SPLIT_FIND_PPIDS_ERROR = "SPLIT_FIND_PPIDS_ERROR";

    public static final String SPLIT_PPID_NOTEXIST_ERROR = "SPLIT_PPID_NOTEXIST_ERROR";

    public static final String MERGE_INDEXID_NOTEXIST_ERROR = "MERGE_INDEXID_NOTEXIST_ERROR";

    public static final String MERGE_INVALID_INDEXID_ERROR = "MERGE_INVALID_INDEXID_ERROR";


    // aggregate输入-异常错误码
    public static final String AGGREGATE_FIND_INDEXID_ERROR = "AGGREGATE_FIND_INDEXID_ERROR";
    public static final String AGGREGATE_FIND_PPIDS_ERROR = "AGGREGATE_FIND_PPIDS_ERROR";
    public static final String AGGREGATE_INVALID_PPID_ERROR = "AGGREGATE_INVALID_PPID_ERROR";
    public static final String AGGREGATE_INVALID_INDEXID_ERROR = "AGGREGATE_INVALID_INDEXID_ERROR";
    // 融合异常错误码
    public static final String FUSSION_FAILED_ERROR = "FUSSION_FAILED_ERROR";

    //更新关系库异常
    public static final String UPDATE_INDEX2PPS_ERROR = "UPDATE_INDEX2PPS_ERROR";
    public static final String UPDATE_PP2INDEXPOS_ERROR = "UPDATE_PP2INDEXPOS_ERROR";
    public static final String UPDATE_PP2INDEXSREV_ERROR = "UPDATE_PP2INDEXSREV_ERROR";
    public static final String UPDATE_INDEX2INDEX_ERROR = "UPDATE_INDEX2INDEX_ERROR";

    public static final String NOT_DEFIINED_CONTROL_MESSAGE_TYPE_ERROR = "NOT_DEFIINED_CONTROL_MESSAGE_TYPE_ERROR";

    //读取关系库异常
    public static final String PP2INDEXPOSREADFUNCTION_INVALID_TYPE_ERROR = "PP2INDEXPOSREADFUNCTION_INVALID_TYPE_ERROR";
    public static final String INDEX2PPREADFUNCTION_INVALID_TYPE_ERROR = "INDEX2PPREADFUNCTION_INVALID_TYPE_ERROR";

    public static final String INDEXREADFUNCTION_INVALID_TYPE_ERROR = "INDEXREADFUNCTION_INVALID_TYPE_ERROR";

    public static final String READ_INDEXID_ERROR = "READ_INDEXID_ERROR";
    public static final String READ_PPID_ERROR = "READ_PPID_ERROR";
    public static final String HOT_FIX_UPDATE_PARENTWITHCHILD_ERROR = "HOT_FIX_UPDATE_PARENTWITHCHILD_ERROR";

    // multi_merge场景下数据异常
    public static final String MULTI_MERGE_FAILED_ERROR = "MULTI_MERGE_FAILED_ERROR";

    // poi_platform_add_child场景下数据异常
    public static final String POIPLATFORM_PARENTCHILD_RELATIONSHIP_FAILED_ERROR = "POIPLATFORM_PARENTCHILD_RELATIONSHIP_FAILED_ERROR";


    //以下为状态码，非报错场景使用
    public static final String OUTPUT_TO_AGGREGATE = "OUTPUT_TO_AGGREGATE";
    public static final String UPDATE_RELATIONSHIP_FINISHED = "UPDATE_RELATIONSHIP_FINISHED";

    public static final String UPDATE_RELATIONSHIP_FAILED = "UPDATE_RELATIONSHIP_FAILED";

    public static final String MERGE_REFUSED = "MERGE_REFUSED";

    public static final String OUTPUT_TO_DISTRIBUTE = "OUTPUT_TO_DISTRIBUTE";

    public static final String DELETE_PPID_ERROR = "DELETE_PPID_ERROR";

    public static final String REFRESH_DELETE = "refresh_delete";

    public static final String HOT_FIX_UPDATE = "hot_fix_update";

    public static final String MERGE = "merge";

    public static final String MULTI_MERGE = "multi_merge";

    public static final String PoiPlatformNewPoi = AccessUtil.PoiPlatformNewPoi;
    public static final String PoiPlatformUpdatePoi = AccessUtil.PoiPlatformUpdatePoi;
    // TODO: 2025/6/10  明确新增父子关系消息体
    public static final String PoiPlatformUpdateParentchildRelationship = "poi_platform_add_child";

    // dataming直传总控异常标识

    public static final String DATAMINING_SCHEMA_ERROR = "datamining_schema_error";
    public static final String DATAMINING_OPERATIONTYPE_INVALID_ERROR = "datamining_operationtype_invalid_error";
    public static final String DATAMINING_REGION_INVALID_ERROR = "datamining_region_invalid_error";
    public static final String DATAMINING_LABEL_KEY_INVALID_ERROR = "datamining_label_key_invalid_error";





    public static void trcaeLog(String traceId,String ppId,String messageType,String messageContent,String rawMessage,Boolean hasError,String priority){
        TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_CONTROL);
        traceMsg.trace_id = traceId;
        traceMsg.pp_id = ppId;
        traceMsg.message_type = messageType;
        traceMsg.message_content = messageContent;
        traceMsg.raw_message = rawMessage;
        traceMsg.has_error = hasError;
        traceMsg.priority = priority;
        traceMsg.write();
    }

    public static void traceLog(TraceMsg traceMsg,String messageType,String messageContent,String rawMessage,Boolean hasError){
        traceMsg.message_type = messageType;
        traceMsg.message_content = messageContent;
        traceMsg.has_error = hasError;
        traceMsg.raw_message = rawMessage;
        traceMsg.write();

    }
    public static void traceLog(TraceMsg traceMsg,String messageType,String messageContent){
        traceMsg.addEvent(messageType,messageContent);
        traceMsg.has_error = Boolean.TRUE;
        traceMsg.writeEvents();
    }

    public static void traceLog(TraceMsg traceMsg,String messageType,String messageContent,String errCode){
        traceMsg.addEvent(messageType,messageContent);
        traceMsg.addErrorCode(errCode);
        traceMsg.has_error = Boolean.TRUE;
        traceMsg.writeEvents();
        

        // 因为支持parentwithchild， 所以，std生产的to control消息，会对pp进行转换，可能会复用parentchild的pp，因此不能只用PoiPlatform.equals(traceMsg.getSource())来判断
        if (traceMsg.trace_id.startsWith("poi_platform_task_")) {
            MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_CONTROL, TraceMsg.PROCESS_FAILED,
                    messageContent,
                    traceMsg.trace_id, ""
            );
            msgToPoiPlatform.pipeline_result = TraceMsg.PROCESS_FAILED;
            msgToPoiPlatform.pipeline_detail = messageContent + ", control module error code: " + errCode;
            traceMsg.sendMsgToPoiPlatform(msgToPoiPlatform);
        }
    }



}
