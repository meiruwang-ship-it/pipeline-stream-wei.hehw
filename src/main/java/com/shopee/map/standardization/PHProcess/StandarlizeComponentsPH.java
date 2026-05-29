package com.shopee.map.standardization.PHProcess;

import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import com.shopee.map.filter.filterUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;

import java.util.*;

import static com.shopee.map.utils.AccessUtil.GoogleCrawler;
import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

public class StandarlizeComponentsPH extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String,String>, TraceMsg>> {
    private static final Set<String> admin_keys = new HashSet<>(Arrays.asList(
            "admin_division_1_ods",
            "admin_division_2_ods",
            "admin_division_3_ods",
            "admin_division_4_ods",
            "admin_division_1_rgc",
            "admin_division_2_rgc",
            "admin_division_3_rgc",
            "admin_division_4_rgc"
    ));

    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws Exception {

        Map<String, String> address_components = new HashMap<>();
        InputMessage inputMessage = input.f0;
        String source = inputMessage.getSource();
        TraceMsg traceMsg = input.f2;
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

        //处理admin
        input.f1.forEach((k, v) ->
                address_components.put(k, admin_keys.contains(k)? CommonUtil.removePhAdminBlank(v, traceMsg) : v));

        input.f1 = address_components;
        collector.collect(input);
        return;
    }
}
