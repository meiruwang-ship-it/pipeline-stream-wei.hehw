package com.shopee.map.access;

import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import com.shopee.map.schema.ODSStvwSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;

import java.util.UUID;

/**
 * 街景（stvw）源接入。
 * <p>
 * 算法侧提供 unique_id（必填）、index_id（可选）、pp_schema。ods_id 由 unique_id 生成（md5 前缀防倾斜）；
 * index_id 不为空则绑定指定簇（HotFixUpdate），为空则自然入库（NewPOI）。本期仅支持 ID。
 */
public class ODSStvw {

    private static String generateRowkey(String rawID) {
        String md5 = Hashing.md5().hashString(rawID, Charsets.UTF_8).toString().substring(0, 5);
        return md5 + "_" + rawID;
    }

    public static MsgInfo process(InputMessage inputMessage) {
        TraceMsg traceMsg = TraceMsg.newAccessTraceMsg();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.source = inputMessage.getSource();

        try {
            ODSStvwSchema schema = GsonUtil.GsonToBean(inputMessage.content_str, ODSStvwSchema.class);
            if (schema == null) {
                traceMsg.has_error = true;
                traceMsg.addErrorCode("stvw_parse_failed");
                traceMsg.addEvent("stvw_parse_failed", "content is null or invalid");
                return null;
            }

            String uniqueId = schema.getUnique_id() != null ? schema.getUnique_id().trim() : "";
            if (StringUtils.isBlank(uniqueId)) {
                traceMsg.has_error = true;
                traceMsg.addErrorCode("stvw_unique_id_empty");
                traceMsg.addEvent("stvw_unique_id_empty", "stvw 需携带 unique_id");
                return null;
            }

            String odsId = generateRowkey(uniqueId);

            String indexId = schema.getIndex_id() != null ? schema.getIndex_id().trim() : "";
            String messageType;
            if (StringUtils.isNotBlank(indexId)) {
                messageType = AccessUtil.HotFixUpdate;
                traceMsg.addEvent("stvw_bind_to_index", indexId);
            } else {
                messageType = AccessUtil.NewPOI;
                traceMsg.addEvent("stvw_natural_ingest", odsId);
            }

            traceMsg.ods_id = odsId;
            traceMsg.addEvent("ods_id", odsId);

            UUID uuid = UUID.randomUUID();
            // 与其它源一致：优先使用上游传入的 trace_id，否则使用本次生成的 UUID
            String traceId = (inputMessage.getTrace_id() != null && !inputMessage.getTrace_id().isEmpty())
                    ? inputMessage.getTrace_id() : uuid.toString();
            traceMsg.trace_id = traceId;
            traceMsg.version = inputMessage.getVersion();
            traceMsg.addEvent("stvw_ods_start", "");

            DebugInfo debugInfo = new DebugInfo(inputMessage.source, traceId, inputMessage.getVersion());
            MsgInfo msgInfo = new MsgInfo(odsId, inputMessage.source, messageType, debugInfo, inputMessage.getPriority(), inputMessage.region);
            traceMsg.addEvent("msg_info", GsonUtil.BeanToJson(msgInfo));

            ODSContent odsContent = new ODSContent(inputMessage.content_str, debugInfo, msgInfo);
            ODSHbase.putODS(odsId, odsContent, inputMessage.region, traceMsg);

            traceMsg.addEvent("stvw_write_hbase_success", GsonUtil.BeanToJson(odsContent));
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
