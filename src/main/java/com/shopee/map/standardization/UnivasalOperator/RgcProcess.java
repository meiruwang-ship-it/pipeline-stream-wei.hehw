package com.shopee.map.standardization.UnivasalOperator;

import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.RgcUtil;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;

import java.util.Map;

import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

public class RgcProcess implements FlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {
    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) {
        InputMessage inputMessage = input.f0;
        Map<String, String> result = input.f1;
        TraceMsg traceMsg = input.f2;
        
        traceMsg.addEvent("RgcProcess_processing", "处理数据: ods_id=" + inputMessage.getOds_id() + ", trace_id=" + traceMsg.trace_id);

        if (inputMessage.getSource().equals(AccessUtil.Interpolation) ||
                inputMessage.getSource().equals(AccessUtil.NoPointInterpolation)
                || inputMessage.getSource().equals(AccessUtil.Generate)){
            collector.collect(input);
            return;
        }
        // stvw 整份 pp 复用算法侧，不经过 RGC
        if (inputMessage.getSource().equals(AccessUtil.Stvw)) {
            traceMsg.addEvent("skip_rgc", "for stvw, pp from algorithm");
            collector.collect(input);
            return;
        }


//         if(inputMessage.getSource().equals(AccessUtil.Stat)) {
//             String ad1 = result.getOrDefault("admin_division_1_ods", "");
//             if (ad1.length() > 0) {
// //                如果原始数据中包含admin1，即认为原始数据有admin信息，不需要进行rgc
//                 traceMsg.addEvent("skip_rgc", "for stat, has ad1, skip rgc");
//                 collector.collect(input);
//                 return;
//             }
//         }

        if (inputMessage.getSource().equals(AccessUtil.PoiPlatform)) {
            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (ods == null) {
                traceMsg.addEvent("ods_is_null_for_rgc", "ods content: " + inputMessage.getOds_content());
                traceMsg.has_error = true;
                traceMsg.addEvent("error msg", "null ODSPoiPlatformSchema from ods content");
                collector.collect(input);
                return;
            } else {
                if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                        || PoiPlatformOperationUndelete.equals(ods.getType())) {
// 对poi的delete、undelete 操作不需要处理地址内容
                    traceMsg.addEvent("skip_rgc", "for poi delete/undelete");
                    collector.collect(input);
                    return ;
                }
            }

        }

        try{
        if ("0.0".equals(result.getOrDefault("latitude","0.0")) || "0.0".equals(result.getOrDefault("longitude","0.0"))) {
            traceMsg.addErrorCode("LATITUDE OR LONGITUDE IS NULL");
            traceMsg.addEvent("LATITUDE OR LONGITUDE IS NULL", GsonUtil.BeanToJson(result));
            traceMsg.writeEvents();
            collector.collect(Tuple3.of(inputMessage,result,traceMsg));
            return;
        }
        }catch (Exception e){
            traceMsg.has_error = true;
            traceMsg.addEvent("error msg", CommonUtil.getStackTrace(e));
            traceMsg.writeEvents();
            return;
        }

        double lat = Double.parseDouble(result.get("latitude"));
        double lon = Double.parseDouble(result.get("longitude"));

        RgcUtil.RgcInput rgcInput = new RgcUtil.RgcInput(lon, lat, inputMessage.getRegion(), "en",4);
        traceMsg.addEvent("CALL RGC INPUT", GsonUtil.BeanToJson(rgcInput));
        RgcUtil.RgcOutPut rgcOutPut = null;
        try {
            rgcOutPut = RgcUtil.Rgc(rgcInput);
            traceMsg.addEvent("CALL RGC RESULT", GsonUtil.BeanToJson(rgcOutPut));
            if (rgcOutPut != null && rgcOutPut.hasError) {
                traceMsg.has_error = true;
                traceMsg.addErrorCode("CALL RGC ERROR");
                traceMsg.addEvent("coordinate", "latitude = " + lat + " longitude = " + lon);
                collector.collect(Tuple3.of(inputMessage,result,traceMsg));
                return ;
            }
        } catch (Exception e) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("CALL RGC ERROR");
            traceMsg.addEvent("CALL RGC ERROR",e.toString());
            traceMsg.addEvent("coordinate","latitude = " + lat + " longitude = " + lon);
            collector.collect(Tuple3.of(inputMessage,result,traceMsg));
            return;
        }
        for (int i = 1; i < rgcOutPut.division_info_list.size(); i++) {
            result.put("admin_division_" + i + "_rgc",rgcOutPut.getDivision_info_list().get(i).getDivision_name());
            if (rgcOutPut.getDivision_info_list().get(i).getDivision_level() == 3) {
                result.put("admin_division_3_rgc_id",String.valueOf(rgcOutPut.getDivision_info_list().get(i).getId()));
            }
            if (inputMessage.getSource().equals(AccessUtil.Stat) && Region.MY.equals(inputMessage.getRegion()) && i == 3) {
                // 坐标准确率， spx 原始数据ad3不对，在这里做一个修正
                String ad3_rgc = rgcOutPut.getDivision_info_list().get(i).getDivision_name();
                String ods_ad3 = result.getOrDefault("admin_division_3_ods", "");
                if (!ods_ad3.equals(ad3_rgc)) {
                    result.put("admin_division_3_ods", ad3_rgc);
                    traceMsg.addEvent("stat_my_update_ad3", "ods ad3: " + ods_ad3 + ", rgc ad3: " + ad3_rgc);
                }
            }
        }

        // for vn, 当rgc更新为2级admin，可能会没有rgc ad3，这里增加一个admin_division_3_rgc , 设置为空值， 以便于在fillppschemavn中，减少代码的修改
        if (Region.VN.equals(inputMessage.getRegion())) {
            if (!result.containsKey("admin_division_3_rgc")) {
                result.put("admin_division_3_rgc", "");
            }
        }

        collector.collect(Tuple3.of(inputMessage,result,traceMsg));
    }
}
