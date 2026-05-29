package com.shopee.map.access;

import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import com.shopee.map.schema.ODSOldIndexSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.hashids.Hashids;

import java.util.Random;
import java.util.UUID;

/**
 * @Description 老母库数据接入
 * @Author wei.hehw
 * @Date 2023/2/16 16:30
 */
public class ODSOldIndex {
    // rowkey生成

    // rowkey生成,避免倾斜
    private static String generateRowkey(String rawID) {
        String md5 = Hashing.md5().hashString(rawID, Charsets.UTF_8).toString().substring(0, 5);
        String rowKey = md5 + "_" + rawID;
        return rowKey;
    }

    public static MsgInfo process(InputMessage inputMessage) {

        TraceMsg traceMsg = TraceMsg.newAccessTraceMsg();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.source = inputMessage.getSource();

        String message_type;
        String message_content;

        try {

            ODSOldIndexSchema result = GsonUtil.GsonToBean(inputMessage.getContent_str(), ODSOldIndexSchema.class);
            String place_id = result.getPlace_id();
            String content_str = GsonUtil.BeanToJson(result);

            result.initTraceMsg(TraceMsg.newAccessTraceMsg(), content_str);
            UUID uuid = UUID.randomUUID();
            traceMsg.trace_id = uuid.toString();
            traceMsg.version = inputMessage.getVersion();

            DebugInfo debugInfo = new DebugInfo(inputMessage.source, uuid.toString(), inputMessage.getVersion());

            if (StringUtils.isBlank(place_id)) {

                place_id = GenerateID.generateIndexId(inputMessage.getRegion());
                String rowKey = generateRowkey(place_id);
                MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, AccessUtil.NewPOI, debugInfo, inputMessage.getPriority(), inputMessage.region);


                message_type = "raw_id_not_exist";
                message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);

                ODSContent odsContent = new ODSContent(content_str, debugInfo, msgInfo);
                ODSHbase.putODS(rowKey,odsContent, inputMessage.region, traceMsg);

                message_type = traceMsg.message_type + "_write_hbase_success";
                message_content = GsonUtil.BeanToJson(odsContent);
                traceMsg.addEvent(message_type, message_content);

                return msgInfo;
            } else {
                String rowKey = generateRowkey(place_id);
                //String value = ODSHbase.getOds(rowKey);
                String value = ODSHbase.getOds(rowKey, inputMessage.region, traceMsg);
                traceMsg.ods_id = rowKey;
                if (value == null) {
                    System.out.println(rowKey + "没有对应的 hbase, 插入");

                    message_type = "raw_id_exist_value_null";
                    message_content = rowKey;
                    traceMsg.addEvent(message_type, message_content);

                    MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, AccessUtil.NewPOI, debugInfo, inputMessage.getPriority(), inputMessage.region);
                    ODSContent odsContent = new ODSContent(content_str, debugInfo, msgInfo);
                    ODSHbase.putODS(rowKey,odsContent,inputMessage.region, traceMsg);

                    message_type = traceMsg.message_type + "_write_hbase_success";
                    message_content = GsonUtil.BeanToJson(odsContent);
                    traceMsg.addEvent(message_type, message_content);

                    return msgInfo;
                } else {
                    System.out.println(rowKey + "有对应的 hbase");
                    System.out.println(value);
                    ODSContent odsContent = ODSHbase.ODSContentFromJson(value);
                    System.out.println(odsContent);
                    if (odsContent.originContent.equals(content_str)) {
                        System.out.println("内容相同");
                        traceMsg.addErrorCode("same_content");
                        message_type = "content_same_no_write";
                        message_content = rowKey;
                        traceMsg.addEvent(message_type, message_content);
                    } else {
                        System.out.println("内容不相同");
                        MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, AccessUtil.Update, debugInfo, inputMessage.getPriority(), inputMessage.region);
                        ODSContent odsContentNew = new ODSContent(content_str, debugInfo, msgInfo);
                        ODSHbase.putODS(rowKey,odsContent, inputMessage.region, traceMsg);

                        message_type = traceMsg.message_type + "_write_hbase_success";
                        message_content = GsonUtil.BeanToJson(odsContentNew);
                        traceMsg.addEvent(message_type, message_content);

                        return msgInfo;
                    }
                }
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
        //return msgInfo;
        return null;
    }
}
