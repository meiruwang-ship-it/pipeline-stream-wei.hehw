package com.shopee.map.standardization.VNProcess;

import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;

import java.util.*;

import static com.shopee.map.filter.filterUtils.*;
import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

public class StandarlizeComponentsVN extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String,String>, TraceMsg>> {
    private static final Set<String> admin_keys = new HashSet<>(Arrays.asList("admin_division_1_ods","admin_division_2_ods","admin_division_3_ods"));
    private final Set<String> origin_info_keys = new HashSet<>(Arrays.asList("category","ner_result_json","original_admin_division_1_ods","original_admin_division_2_ods","original_admin_division_3_ods",
    "original_admin_division_4_ods","original_raw_address","original_poi_name","original_cls_id","original_node_tp","original_data_tp","original_child_name","poiid","unique_id", "std_address_mapping_value", 
    "original_index_id", "data_type","admin_division_1_rgc","admin_division_2_rgc","admin_division_3_rgc"));
    /*
    add("original_poi_name");
        add("original_cls_id");
        add("original_node_tp");
        add("original_data_tp");
        add("original_child_name");
        add("poiid");
    * */

    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws Exception {
        String source = input.f0.getSource();
        if(source.equals(AccessUtil.NoPointInterpolation)){
            collector.collect(input);
            return;
        }
        InputMessage inputMessage = input.f0;
        TraceMsg traceMsg = input.f2;
        // traceMsg.addEvent("address_components_before_standarlize_components", GsonUtil.BeanToJson(input.f1));

        if (inputMessage.getSource().equals(AccessUtil.PoiPlatform)) {
            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                    || PoiPlatformOperationUndelete.equals(ods.getType())) {
                // poi的delete、undelete操作不需要处理地址内容
                traceMsg.addEvent("skip_standardization", "for poi delete/undelete");
                collector.collect(input);
                return ;
            }
        }

        Map<String, String> address_components = new HashMap<>();
        // 转换首字母大写
        input.f1.forEach((k, v) ->
                address_components.put(k,!k.equals("raw_address") && !admin_keys.contains(k) && !origin_info_keys.contains(k)? CommonUtil.capitalizeVietnamese(v):v));
        // capitalizeVietnamese 是一个静态方法，其主要功能是将传入的越南语字符串按照特定规则进行大小写转换处理。
        // 具体规则为：每个单词的首字母转换为大写，其余字母转换为小写，单词之间通过非字母数字字符分隔。如果输入字符串为空或者为 null，则直接返回原字符串。


        input.f1 = address_components;
        // traceMsg.addEvent("address_components_after_standarlize_components", GsonUtil.BeanToJson(address_components));
        collector.collect(input);

    }
}
