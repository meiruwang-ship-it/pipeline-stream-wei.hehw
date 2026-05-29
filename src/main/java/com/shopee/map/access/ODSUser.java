package com.shopee.map.access;

import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import com.google.gson.Gson;
import com.shopee.map.schema.ODSUserSchema;
import com.shopee.map.schema.ODSUserSchemaTH;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.utils.GsonUtil;
import org.hashids.Hashids;

import java.util.Random;
import java.util.UUID;

public class ODSUser {
    // rowkey生成
    // rowkey生成,避免倾斜
    private static String generateRowkey(String rawID) {
        String md5 = Hashing.md5().hashString(rawID, Charsets.UTF_8).toString().substring(0,5);
        String rowKey = md5 + "_" + rawID;
        return rowKey;
    }
    public static MsgInfo processUser(InputMessage inputMessage) {
        TraceMsg traceMsg = TraceMsg.newAccessTraceMsg();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.region = inputMessage.getRegion();

        try {
            ODSUserSchema userOds = new Gson().fromJson(inputMessage.content_str, ODSUserSchema.class);
            String rawID = String.format("%s_%s", userOds.getId(), userOds.getUserid());

            // trace_id
            UUID uuid = UUID.randomUUID();
            DebugInfo debugInfo = new DebugInfo(inputMessage.getSource(), uuid.toString(), inputMessage.getVersion());
            traceMsg.trace_id = uuid.toString();
            traceMsg.version = inputMessage.getVersion();




            // raw id 不存在
            if (userOds.getId() == 0 || userOds.getUserid() == 0) {
                // SnowFlakeGenerateIdWorker snowFlakeGenerateIdWorker = new SnowFlakeGenerateIdWorker(0L,0L);
                // rawID = snowFlakeGenerateIdWorker.generateNextId();
                rawID = GenerateID.generateIndexId(inputMessage.region);
                String rowKey = generateRowkey(rawID);
                MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, AccessUtil.NewPOI, debugInfo, inputMessage.getPriority(), inputMessage.region);


                String message_type = "raw_id_not_exist";
                String message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);

                ODSContent odsContent = new ODSContent(inputMessage.content_str, debugInfo, msgInfo);
                ODSHbase.putODS(rowKey,odsContent, inputMessage.region, traceMsg);

                message_type = traceMsg.message_type + "_write_hbase_success";
                message_content = GsonUtil.BeanToJson(odsContent);
                traceMsg.addEvent(message_type, message_content);

                return msgInfo;
            }

            // raw id 存在
            String rowKey = generateRowkey(rawID);
            //String value = ODSHbase.getOds(rowKey);
            String value = ODSHbase.getOds(rowKey, inputMessage.region, traceMsg);

            // 查不到对应的内容
            if (value == null) {


                String message_type = "raw_id_exist_value_null";
                String message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);

                MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, AccessUtil.NewPOI, debugInfo, inputMessage.getPriority(), inputMessage.region);
                ODSContent odsContent = new ODSContent(inputMessage.content_str, debugInfo, msgInfo);
                ODSHbase.putODS(rowKey,odsContent, inputMessage.region, traceMsg);

                message_type = traceMsg.message_type + "_write_hbase_success";
                message_content = GsonUtil.BeanToJson(odsContent);
                traceMsg.addEvent(message_type, message_content);

                return msgInfo;
            }

            // 有对应的内容
            ODSContent odsContent = ODSHbase.ODSContentFromJson(value);

            if (odsContent.originContent.equals(inputMessage.content_str)) {
                traceMsg.addErrorCode("same_content");
                String message_type = "content_same_no_write";
                String message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);

                // 内容相同, 就不会继续往下进行, 停止了
                return null;
            } else {

                MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, AccessUtil.Update, debugInfo, inputMessage.getPriority(), inputMessage.region);
                ODSContent odsContentNew = new ODSContent(inputMessage.content_str, debugInfo, msgInfo);
                ODSHbase.putODS(rowKey,odsContent, inputMessage.region, traceMsg);

                String message_type = AccessUtil.Update + "_write_hbase_success";
                String message_content = GsonUtil.BeanToJson(odsContentNew);
                traceMsg.addEvent(message_type, message_content);

                return msgInfo;
            }

        } catch (Exception e) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("catch_error");
            traceMsg.addEvent("catch_error", CommonUtil.getStackTrace(e));
            return null;
        } finally {
            traceMsg.writeEvents();
        }
    }

    public static MsgInfo processUserTH(InputMessage inputMessage) {
        TraceMsg traceMsg = TraceMsg.newAccessTraceMsg();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.source = inputMessage.getSource();

        try {
            ODSUserSchemaTH userOds = new Gson().fromJson(inputMessage.content_str, ODSUserSchemaTH.class);
            String rawID = userOds.getUnique_id() + "_" + userOds.getUserid();

            // trace_id
            UUID uuid = UUID.randomUUID();
            DebugInfo debugInfo = new DebugInfo(inputMessage.getSource(), uuid.toString(), inputMessage.getVersion());
            traceMsg.trace_id = uuid.toString();
            traceMsg.version = inputMessage.getVersion();



            // raw id 不存在
            if (null == userOds.getUserid()) {
                // SnowFlakeGenerateIdWorker snowFlakeGenerateIdWorker = new SnowFlakeGenerateIdWorker(0L,0L);
                // rawID = snowFlakeGenerateIdWorker.generateNextId();
                rawID = GenerateID.generateIndexId(inputMessage.region);
                String rowKey = generateRowkey(rawID);
                MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, AccessUtil.NewPOI, debugInfo, inputMessage.getPriority(), inputMessage.region);


                String message_type = "raw_id_not_exist";
                String message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);

                ODSContent odsContent = new ODSContent(inputMessage.content_str, debugInfo, msgInfo);
                ODSHbase.putODS(rowKey,odsContent, inputMessage.region, traceMsg);

                message_type = traceMsg.message_type + "_write_hbase_success";
                message_content = GsonUtil.BeanToJson(odsContent);
                traceMsg.addEvent(message_type, message_content);

                return msgInfo;
            }

            // raw id 存在
            String rowKey = generateRowkey(rawID);
            //String value = ODSHbase.getOds(rowKey);
            String value = ODSHbase.getOds(rowKey, inputMessage.region, traceMsg);
            traceMsg.ods_id = rowKey;

            // 查不到对应的内容
            if (value == null) {

                String message_type = "raw_id_exist_value_null";
                String message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);

                MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, AccessUtil.NewPOI, debugInfo, inputMessage.getPriority(), inputMessage.region);
                ODSContent odsContent = new ODSContent(inputMessage.content_str, debugInfo, msgInfo);
                ODSHbase.putODS(rowKey,odsContent, inputMessage.region, traceMsg);

                message_type = traceMsg.message_type + "_write_hbase_success";
                message_content = GsonUtil.BeanToJson(odsContent);
                traceMsg.addEvent(message_type, message_content);

                return msgInfo;
            }

            // 有对应的内容
            ODSContent odsContent = ODSHbase.ODSContentFromJson(value);

            if (odsContent.originContent.equals(inputMessage.content_str)) {
                traceMsg.addErrorCode("same_content");
                String message_type = "content_same_no_write";
                String message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);

                // 内容相同, 就不会继续往下进行, 停止了
                return null;
            } else {
//
                MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, AccessUtil.Update, debugInfo, inputMessage.getPriority(), inputMessage.region);
                ODSContent odsContentNew = new ODSContent(inputMessage.content_str, debugInfo, msgInfo);
                ODSHbase.putODS(rowKey,odsContent, inputMessage.region, traceMsg);

                String message_type = AccessUtil.Update + "_write_hbase_success";
                String message_content = GsonUtil.BeanToJson(odsContentNew);
                traceMsg.addEvent(message_type, message_content);

                return msgInfo;
            }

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
