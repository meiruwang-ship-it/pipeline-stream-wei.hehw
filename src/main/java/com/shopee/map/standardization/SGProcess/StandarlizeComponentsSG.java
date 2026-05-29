package com.shopee.map.standardization.SGProcess;

import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;

import java.util.*;

import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2025/4/7 14:47
 */
public class StandarlizeComponentsSG extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String,String>, TraceMsg>> {

    private static final Set<String> admin_keys = new HashSet<>(Arrays.asList("admin_division_1_ods", "admin_division_2_ods", "admin_division_3_ods", "admin_division_1_rgc", "admin_division_2_rgc", "admin_division_3_rgc"));
    private final Set<String> origin_info_keys = new HashSet<>(Arrays.asList("category", "ner_result_json", "original_admin_division_1_ods", "original_admin_division_2_ods", "original_admin_division_3_ods", "original_admin_division_4_ods", "original_raw_address", "original_poi_name", "original_cls_id", "original_node_tp", "original_data_tp", "original_child_name", "poiid", "unique_id", "ods_id", "std_address_mapping_value"));

    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws Exception {

        InputMessage inputMessage = input.f0;
        TraceMsg traceMsg = input.f2;
        traceMsg.addEvent("input.f1", GsonUtil.BeanToJson(input.f1));
        if (inputMessage.getSource().equals(AccessUtil.PoiPlatform)) {
            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                    || PoiPlatformOperationUndelete.equals(ods.getType())) {
                    // 对poi的delete、undelete操作不需要处理地址内容
                traceMsg.addEvent("skip_standardization", "for poi delete/undelete");
                collector.collect(input);
                return ;
            }
        }

        Map<String, String> address_components = new HashMap<>();
        // 转换首字母大写（SG 英文场景使用 capitalizeWord：每个单词首字母大写，其余小写）
        // raw_address、country 等透传不参与大写：country 需保持 "SG" 等 region 码供 GenerateFmt 匹配，否则 formatted_address 为空
        input.f1.forEach((k, v) -> {
            boolean noCapitalize = k.equals("raw_address") || k.equals("country") || admin_keys.contains(k) || origin_info_keys.contains(k);
            String value = noCapitalize ? (v != null ? v : "") : CommonUtil.capitalizeWord(v);
            address_components.put(k, value);
        });
        traceMsg.addEvent("address_components", GsonUtil.BeanToJson(address_components));
        input.f1 = address_components;
        collector.collect(input);
    }

}
