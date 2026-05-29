package com.shopee.map.access;

import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import com.google.gson.Gson;
import com.shopee.map.schema.MsgToPoiPlatform;
import com.shopee.map.schema.ODSAbstractSource;
import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.utils.GsonUtil;
import org.hashids.Hashids;

import java.io.IOException;
import java.util.Random;
import java.util.UUID;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/11/16 23:34
 */
public class ODSSource {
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

    /**
     * @param tClass msg所对应的class
     * @param inputMessage 输入msg
     * @return MsgInfo
     * @Author wei.hehw
     * @Description 静态数据源（DataMining、Here、Tomtom、Grab）处理，从kafka读取数据，经处理后写入ods层hbase表
     * @Date 2022/11/16 16:42
     **/
    public static <T extends ODSAbstractSource> MsgInfo process(InputMessage inputMessage, Class<T> tClass) {
        TraceMsg traceMsg = inputMessage.traceMsg;
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.region = inputMessage.getRegion();

        String message_type;
        String message_content;

        try {
            // System.out.println("静态数据源处理，inputMessage=" + inputMessage);
            // 将json字符串转化为ODSDataMining对象
            T odsSource = new Gson().fromJson(inputMessage.content_str, tClass);
            // 反序列化时遇到目标对象没有的字段，会自动忽略；
            // 反序列化时遇到目标对象有字段，但json字符串中没有，会自动赋值为java指定的默认值；
            odsSource.initTraceMsg(TraceMsg.newAccessTraceMsg(), inputMessage.getContent_str());
            // 获取raw id
            String rawID = odsSource.provideRawId();
            String trace_id = "";

            // trace_id
            UUID uuid = UUID.randomUUID();
            DebugInfo debugInfo = new DebugInfo(inputMessage.source, uuid.toString(), inputMessage.getVersion());
            if (traceMsg.trace_id == null || traceMsg.trace_id.length() == 0) {
                traceMsg.trace_id = uuid.toString();
            }
            debugInfo.trace_id = traceMsg.trace_id;

            String ods_id_from_poi_platform = "";
            if (odsSource instanceof ODSPoiPlatformSchema){
                // 用于判断某个对象是否属于特定类或者接口的实例。该运算符会返回布尔值，若对象是指定类型的实例，就返回 true，反之则返回 false
                traceMsg.pp_id = ((ODSPoiPlatformSchema) odsSource).getPp_id();
                trace_id = ((ODSPoiPlatformSchema) odsSource).getTrace_id();
                if (!"".equals(trace_id)) {
//                如果是poi platform 数据，则直接使用poi platform的trace_id
                    traceMsg.trace_id = trace_id;
                    debugInfo.trace_id = traceMsg.trace_id;
                }else {
                    traceMsg.addEvent("poi_platform_not_has_trace_id", inputMessage.content_str);
                }
                ods_id_from_poi_platform = ((ODSPoiPlatformSchema) odsSource).getOds_id();
                if (ods_id_from_poi_platform == null || "".equals(ods_id_from_poi_platform)) {
                    traceMsg.addEvent("ods_id_not_exist", "");
                    ods_id_from_poi_platform = "";
                }
            }

            traceMsg.version = inputMessage.getVersion();
            traceMsg.source = inputMessage.getSource();


            // 检查ods id是否存在
            // 如果rawId不存在，则利用雪花模型生成;如果rawId存在，则检查是否更新
            if (null != rawID && rawID.isEmpty()) {
                // 雪花模型生成rawId
                // SnowFlakeGenerateIdWorker snowFlakeGenerateIdWorker = new SnowFlakeGenerateIdWorker(0L, 0L);
                // rawID = snowFlakeGenerateIdWorker.generateNextId();
                rawID = GenerateID.generateIndexId(inputMessage.region);
                String rowKey = generateRowkey(rawID);
                message_type = "raw_id_not_exist";
                message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);
                return writeHbase(AccessUtil.NewPOI, inputMessage, debugInfo, rowKey, traceMsg);
            }
            // rawId存在
            String rowKey = generateRowkey(rawID);
            if (!"".equals(ods_id_from_poi_platform)) {
//                 对于poi platform的数据，使用其生产的ods id
                rowKey = ods_id_from_poi_platform;
            }
            // String value = ODSHbase.getOds(rowKey);
            String value = ODSHbase.getOds(rowKey, inputMessage.region, traceMsg);
            traceMsg.ods_id = rowKey;
            traceMsg.addEvent("ods_id_generated", rowKey);

            // 查不到对应的内容
            if (value == null) {
                System.out.println(rowKey + "没有对应的 hbase, 插入");
                message_type = "raw_id_exist_value_null";
                message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);
                if (odsSource instanceof ODSPoiPlatformSchema) {
                    MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_ACCESS, TraceMsg.PROCESS_SUCCEED, "new poi", ODSPoiPlatformSchema.class.cast(odsSource));
                    msgToPoiPlatform.ods_id = traceMsg.ods_id;
                    traceMsg.sendMsgToPoiPlatform(msgToPoiPlatform);

                    String ods_operation = ((ODSPoiPlatformSchema) odsSource).getOdsOperation();
                    return writeHbase(ods_operation, inputMessage, debugInfo, rowKey, traceMsg);
                }
                return writeHbase(AccessUtil.NewPOI, inputMessage, debugInfo, rowKey, traceMsg);
            }

            // 有对应的内容
            traceMsg.addEvent("ods_found_in_hbase", value);
            ODSContent odsContent = ODSHbase.ODSContentFromJson(value);

            // 检查hbase存储数据是否与kafka一致，一致则表示数据未更新
            if (null != odsContent && null != odsContent.originContent && odsContent.originContent.equals(inputMessage.content_str)) {
                traceMsg.addErrorCode("same_content");
                message_type = "content_same_no_write";
                message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);
                if (odsSource instanceof ODSPoiPlatformSchema) {
                    MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_ACCESS, TraceMsg.PROCESS_FAILED, "same ods content, no need reprocess, ods id: " + traceMsg.ods_id, ODSPoiPlatformSchema.class.cast(odsSource));
                    msgToPoiPlatform.ods_id = traceMsg.ods_id;
                    traceMsg.sendMsgToPoiPlatform(msgToPoiPlatform);
                }
                return null;
            } else {
//                System.out.println(inputMessage.source + "源, 内容不相同");
                message_type = "update";
                message_content = rowKey;
                traceMsg.addEvent(message_type, message_content);

                if (odsSource instanceof ODSPoiPlatformSchema) {
                    MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_ACCESS, TraceMsg.PROCESS_SUCCEED, "ods exist, need update, ods_id: " + traceMsg.ods_id, ODSPoiPlatformSchema.class.cast(odsSource));
                    msgToPoiPlatform.ods_id = traceMsg.ods_id;
                    traceMsg.sendMsgToPoiPlatform(msgToPoiPlatform);

                    String ods_operation = ((ODSPoiPlatformSchema) odsSource).getOdsOperation();
                    return writeHbase(ods_operation, inputMessage, debugInfo, rowKey, traceMsg);
                }
                return writeHbase(AccessUtil.Update, inputMessage, debugInfo, rowKey, traceMsg);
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

    private static MsgInfo writeHbase(String operation, InputMessage inputMessage, DebugInfo debugInfo,
                               String rowKey, TraceMsg traceMsg) throws Exception {
        // message type设为update
        MsgInfo msgInfo = new MsgInfo(rowKey, inputMessage.source, operation, debugInfo, inputMessage.getPriority(), inputMessage.region);

        // hbase columns
        ODSContent odsContentNew = new ODSContent(inputMessage.content_str, debugInfo, msgInfo);
        ODSHbase.putODS(rowKey,odsContentNew, inputMessage.region, traceMsg);

        traceMsg.message_type = traceMsg.message_type + "_write_hbase_success";
        traceMsg.message_content = GsonUtil.BeanToJson(odsContentNew);
        traceMsg.write();
        return msgInfo;
    }

    public static void main(String[] args) {
        String s = "{\n" +
                "\t\"trace_id\": \"poi_platform_45badecf-c2ce-4658-8785-b345a49a544f\",\n" +
                "\t\"task_id\": 20,\n" +
                "\t\"type\": \"add\",\n" +
                "\t\"index_id\": \"\",\n" +
                "\t\"region\": \"ID\",\n" +
                "\t\"admin_division_1\": \"Dki Jakarta\",\n" +
                "\t\"admin_division_2\": \"Kota Jakarta Barat\",\n" +
                "\t\"admin_division_3\": \"Kalideres\",\n" +
                "\t\"address\": \"hello\",\n" +
                "\t\"latitude\": 10.35791591497901,\n" +
                "\t\"longitude\": 106.3630521297455\n" +
                "}";
        ODSPoiPlatformSchema ods = new Gson().fromJson(s, ODSPoiPlatformSchema.class);
        System.out.println("done: " + ods.provideRawId());
    }
}
