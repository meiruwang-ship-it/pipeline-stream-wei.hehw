package com.shopee.map.refresh;

import com.shopee.map.access.MsgInfo;
import com.shopee.map.access.ODSContent;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;

public class OdsCore {
    public static MsgInfo processODS(HbaseEvent hbaseEvent) {
        MsgInfo msgInfo = null;
        TraceMsg traceMsg = TraceMsg.newRefreshTrackMsg();
        try {
            String value = hbaseEvent.getValue();
            ODSContent odsContent = GsonUtil.GsonToBean(value, ODSContent.class);
            traceMsg.trace_id = odsContent.getDebugInfo().getTrace_id();
            traceMsg.version = odsContent.getDebugInfo().getVersion();

            msgInfo = odsContent.getMsgInfo();
        } catch (Exception e) {
            String message_type = "Refresh_module_error";
            String message_content = e.getMessage() + e.toString();;
            traceMsg.addEvent(message_type, message_content);
        } finally {
            traceMsg.writeEvents();
        }

        return msgInfo;

    }
}
