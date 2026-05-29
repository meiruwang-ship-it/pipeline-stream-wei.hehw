package com.shopee.map.distribute;

import com.shopee.map.schema.TraceMsg;

public class DistributeConst {
    public static final String highLabel = "high";
    public static final String midLabel = "mid";
    public static final String lowLable = "low";

    // 错误码

    public static final String INVALID_MSG_ERROR = "INVALID_MSG_ERROR";
    public static final String READ_HBASE_INDEX_ERROR = "READ_HBASE_INDEX_ERROR";

    public static final String GET_INDEX_COMPLETENESSTYPE_ERROR = "GET_INDEX_COMPLETENESSTYPE_ERROR";

    public static final String GET_REGION_ERROR = "GET_REGION_ERROR";

    public static final String INDEXID_CHANGE_ERROR = "INDEXID_CHANGE_ERROR";

    public static final String SINK_TO_HDFS_ERROR = "SINK_TO_HDFS_ERROR";

    public static final String SINK_TO_KFK_SUCCESS = "SINK_TO_KFK_SUCCESS";

    public static final String SINK_TO_HDFS_SUCCESS = "SINK_TO_HDFS_SUCCESS";

    public static final String NO_NEED_DISTRIBUTE = "NO_NEED_DISTRIBUTE";


    public static void traceLog(TraceMsg traceMsg, String messageType, String messageContent, String errCode){
        traceMsg.addEvent(messageType,messageContent);
        traceMsg.addErrorCode(errCode);
        traceMsg.has_error = Boolean.TRUE;
        traceMsg.writeEvents();
    }



}
