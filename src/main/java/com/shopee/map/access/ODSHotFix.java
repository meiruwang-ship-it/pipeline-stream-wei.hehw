package com.shopee.map.access;

import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import com.google.gson.Gson;
import com.shopee.map.schema.HotFixOdsSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.hashids.Hashids;

import java.security.SecureRandom;
import java.util.Random;
import java.util.UUID;

public class ODSHotFix {
    // rowkey生成

    public static MsgInfo process(InputMessage inputMessage) {
        TraceMsg traceMsg = TraceMsg.newAccessTraceMsg();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.source = inputMessage.getSource();

        try {
            HotFixOdsSchema hotfix = new Gson().fromJson(inputMessage.content_str, HotFixOdsSchema.class);

            // trace_id
            UUID uuid = UUID.randomUUID();

            traceMsg.trace_id = uuid.toString();
            traceMsg.version = inputMessage.getVersion();

            String message_type = "hot_fix_ods_start";
            String message_content = "";
            traceMsg.addEvent(message_type, message_content);

            // 检查是否有 index
            String msgType = AccessUtil.hotFixType(hotfix.getFix_type());
            String odsID = GenerateID.generateIndexId(inputMessage.region);
            //DM VIA HOTFIX
            if (hotfix.getLocation_info() != null){
                inputMessage.source = AccessUtil.DataMining;
                traceMsg.source = AccessUtil.DataMining;
                odsID = hotfix.getLocation_info().getIndex_id() + "_dm";
            }
            //ADDRESS_STD VIA HOTFIX
            else if (hotfix.getAddress_info() != null){
                String source = StringUtils.isNotBlank(hotfix.getAddress_info().getZipcode()) ? AccessUtil.ZipcodeStd:AccessUtil.AddressStd;
                inputMessage.source = source;
                traceMsg.source = source;
                odsID = hotfix.getAddress_info().getIndex_id() + (StringUtils.isNotBlank(hotfix.getAddress_info().getZipcode())? "_zipcode_std" : "_std");
            }
            else if (hotfix.getPp_info() != null){
                inputMessage.source = AccessUtil.VipMining;
                traceMsg.source = AccessUtil.VipMining;
                odsID = hotfix.getIndex_id() + "_vip";
            }
            else if (hotfix.getPolygon() != null){
                if (hotfix.getId_info() == null) {
                    traceMsg.has_error = true;
                    traceMsg.addErrorCode("polygon_fill_missing_id_info");
                    traceMsg.addEvent("polygon_fill_requires_id_info", "");
                    return null;
                }
                inputMessage.source = AccessUtil.PolygonFill;
                traceMsg.source = AccessUtil.PolygonFill;
                odsID = hotfix.getId_info().getPp_id() + "_polygon";
            }
            else if (hotfix.getPolygon_data() != null){
                if (hotfix.getId_info() == null) {
                    traceMsg.has_error = true;
                    traceMsg.addErrorCode("polygon_data_missing_id_info");
                    traceMsg.addEvent("polygon_data_requires_id_info", "");
                    return null;
                }
                inputMessage.source = AccessUtil.PolygonData;
                traceMsg.source = AccessUtil.PolygonData;
                odsID = hotfix.getId_info().getPp_id() + "_polygonData";
            }
            //HOTFIX UPDATE
            else if (hotfix.getHotfix_info() != null && !hotfix.getHotfix_info().isEmpty()){
                inputMessage.source = AccessUtil.HotFix;
                traceMsg.source = AccessUtil.HotFix;
                odsID = hotfix.getIndex_id() + "_hotfix";
            }else if (msgType.equals(AccessUtil.HotFixNew)){
                inputMessage.source = AccessUtil.HotFix;
                traceMsg.source = AccessUtil.HotFix;
                odsID = hotfix.getIndex_id() + "_hotfix_new";
            }else if(msgType.equals(AccessUtil.HotFixDelete)){
                inputMessage.source = AccessUtil.HotFix;
                traceMsg.source = AccessUtil.HotFix;
                odsID = hotfix.getIndex_id() + "_hotfix_delete";
            }


            DebugInfo debugInfo = new DebugInfo(inputMessage.source, uuid.toString(), inputMessage.getVersion());


            traceMsg.addEvent("ODS ID", odsID);
            traceMsg.ods_id = odsID;
            MsgInfo msgInfo = new MsgInfo(odsID, inputMessage.source, msgType, debugInfo, inputMessage.getPriority(), inputMessage.region);
            message_type = "msg_info";
            message_content = GsonUtil.BeanToJson(msgInfo);
            traceMsg.addEvent(message_type, message_content);

            ODSContent odsContent = new ODSContent(inputMessage.content_str, debugInfo, msgInfo);
            ODSHbase.putODS(odsID,odsContent, inputMessage.region, traceMsg);

            message_type = traceMsg.message_type + "_write_hbase_success";
            message_content = GsonUtil.BeanToJson(odsContent);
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
