package com.shopee.map.refresh;

import com.shopee.map.schema.*;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;

public class PPCore {
    public static MQSchema processPP(HbaseEvent hbaseEvent) {
        MQSchema msgInfo = null;
        TraceMsg traceMsg = TraceMsg.newRefreshTrackMsg();
        try {
            String value = hbaseEvent.getValue();
            PPSchema pp = GsonUtil.GsonToBean(value, PPSchema.class);

            int len = pp.getDebug_info().getTrace_id().size() - 1;
            traceMsg.trace_id = pp.getDebug_info().getTrace_id().get(len);
            traceMsg.version = pp.getDebug_info().getVersion();

            msgInfo = transMQSchema(pp, pp.getDebug_info().getVersion());
        } catch (Exception e) {
            String message_type = "Refresh_module_error";
            String message_content = e.getMessage() + e.toString();;
            traceMsg.addEvent(message_type, message_content);
        } finally {
            traceMsg.writeEvents();
        }

        return msgInfo;

    }

    public static MQSchema transMQSchema(PPSchema ppSchema, String version) {
        MQSchema mqSchema = new MQSchema();
        //设置producer
        mqSchema.setProducer(Producer.STANDARD);
        //设置messageType
        mqSchema.setMessage_type(ppSchema.getDebug_info().getMessage_type());
        //设置ppid
        mqSchema.setPp_id(ppSchema.getPp_id());
        //发送时间 秒
        mqSchema.setSend_time(System.currentTimeMillis() / 1000);
        //设置trace_id
        mqSchema.setDebug_info(new DebugSchema(ppSchema.getDebug_info().getTrace_id().get(0), version));
        //设置结构体
        StandardSchema schema = new StandardSchema();
        schema.setSource(ppSchema.getCommon_info().getSource_name());
        schema.setMessage_type(AccessUtil.Refresh);
        schema.setPp_id(ppSchema.getPp_id());
        mqSchema.setStandard_info(schema);
        return mqSchema;
    }
}
