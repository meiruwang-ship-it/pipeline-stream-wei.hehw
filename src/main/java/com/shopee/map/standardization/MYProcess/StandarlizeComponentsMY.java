package com.shopee.map.standardization.MYProcess;

import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import com.shopee.map.aggregate.AggregateConst;
import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.ParentChildSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;
import org.junit.Test;

import java.util.*;

import static com.shopee.map.filter.filterUtils.*;
import static com.shopee.map.utils.AccessUtil.*;

public class StandarlizeComponentsMY extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String,String>, TraceMsg>> {
    private static final Set<String> original_info_keys = new HashSet<>(Arrays.asList(
            "original_admin_division_1_ods",
            "original_admin_division_2_ods",
            "original_admin_division_3_ods",
            "original_admin_division_4_ods",
            "original_raw_address",
            "category",
            "ner_result_json",
            "original_poi_name",
            "original_cls_id",
            "original_node_tp",
            "original_data_tp",
            "original_child_name",
            "poiid",
            "original_index_id"
    ));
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
    private static final Map<String, String> admin_2_mapping = new HashMap<String, String>() {{
        put("pulau langkawi", "Langkawi");
        put("kuala lipis", "Lipis");
        put("larut", "Larut dan Matang");
        put("kuala perlis", "Perlis");
        put("kota kinabatangan", "Kinabatangan");
        put("kota samarahan", "Samarahan");
        put("hulu langat", "Ulu Langat");
        put("hulu selangor", "Ulu Selangor");
        put("petaling jaya", "Petaling");
        put("kuala lumpur", "W.P. Kuala Lumpur");
        put("labuan", "W.P. Labuan");
        put("putrajaya", "W.P. Putrajaya");
    }};

    private static final Map<String, String> admin_1_mapping = new HashMap<String, String>() {{
        put("kuala lumpur", "W.P. Kuala Lumpur");
        put("Kuala Lumpur", "W.P. Kuala Lumpur");
        put("Labuan", "W.P. Labuan");
        put("labuan", "W.P. Labuan");
        put("Putrajaya", "W.P. Putrajaya");
        put("putrajaya", "W.P. Putrajaya");
        put("penang", "Pulau Pinang");
        put("Penang", "Pulau Pinang");
    }};


    private static final Map<String, String> official_unofficial_ad2_mapping = new HashMap<String, String>() {{
        put("Kota Setar", "Alor Setar");
        put("Padang Terap", "Kuala Nerang");
        put("Barat Daya", "Balik Pulau");
        put("Kuala Langat", "Banting");
    }};


    private static final Set<String> rgc_sources = new HashSet<String>(){{
        add(AccessUtil.Google);
        add(AccessUtil.Here);
    }};
    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws Exception {
        Map<String, String> address_components = new HashMap<>();
        String source = input.f0.getSource();
        InputMessage inputMessage = input.f0;
        TraceMsg traceMsg = input.f2;

        if (source.equals(Interpolation)){
            collector.collect(input);
            return;
        }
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

        //转换首字母大写
        input.f1.forEach((k, v) ->
                address_components.put(k, !k.equals("raw_address") && !admin_keys.contains(k) && !original_info_keys.contains(k)? CommonUtil.capitalizeVietnamese(v) : v));

        //google here等外部数据源 没有坐标或者rgc失败时，不再做admin标准化
        if ((source.equals(AccessUtil.Here) || source.equals(AccessUtil.Google) ||source.equals(GoogleCrawler)) &&
                (input.f2.error_code_set.contains("CALL RGC ERROR") || input.f2.error_code_set.contains("LATITUDE OR LONGITUDE IS NULL"))) {
            collector.collect(input);
            return;
        }



        //ad1 映射
        if (address_components.containsKey("admin_division_1_ods") && admin_1_mapping.containsKey(address_components.get("admin_division_1_ods").toLowerCase()))
            address_components.put("admin_division_1_ods", admin_1_mapping.get(address_components.get("admin_division_1_ods").toLowerCase()));
        if (address_components.containsKey("admin_division_1_rgc") && admin_1_mapping.containsKey(address_components.get("admin_division_1_rgc").toLowerCase()))
            address_components.put("admin_division_1_rgc", admin_1_mapping.get(address_components.get("admin_division_1_rgc").toLowerCase()));


        //ad2 映射
        if (address_components.containsKey("admin_division_2_ods") && admin_2_mapping.containsKey(address_components.get("admin_division_2_ods").toLowerCase()))
            address_components.put("admin_division_2_ods", admin_2_mapping.get(address_components.get("admin_division_2_ods").toLowerCase()));
        if (address_components.containsKey("admin_division_2_rgc") && admin_2_mapping.containsKey(address_components.get("admin_division_2_rgc").toLowerCase()))
            address_components.put("admin_division_2_rgc", admin_2_mapping.get(address_components.get("admin_division_2_rgc").toLowerCase()));

        //vincent 提供的ad2 映射
        if (!source.equals(AccessUtil.Here) && !source.equals(AccessUtil.Google) && !source.equals(AccessUtil.GoogleCrawler) && !source.equals(GrabCrawler)&& !source.equals(Waze)  && !source.equals(ParentChild)){
            String ad1_lower = address_components.get("admin_division_1_ods").toLowerCase();
            String ad2_lower = address_components.get("admin_division_2_ods").toLowerCase();
            if (my_admin2_mapping.containsKey(ad1_lower) && my_admin2_mapping.get(ad1_lower).containsKey(ad2_lower)){
                for (int i = 1; i <= 4; i++)
                    address_components.put("admin_division_" + i + "_ods",my_admin2_mapping.get(ad1_lower).get(ad2_lower).get(i - 1));
            }
        }

//        try {
//            //        ad3 mapping here from vincent from hbase
//            String ad1_lower = address_components.getOrDefault("admin_division_1_ods", "").toLowerCase();
//            String ad2_lower = address_components.getOrDefault("admin_division_2_ods", "").toLowerCase();
//            String raw_address = address_components.getOrDefault("raw_address", "").toLowerCase();
//            String joinKey = ad1_lower + "_" + ad2_lower + "_" + raw_address;
//            String rowKey = Hashing.md5().hashString(joinKey, Charsets.UTF_8).toString().toLowerCase(Locale.ROOT);
//            String ad3Mapping = PPHbase.getAd3Mapping(rowKey);
//            String ad3MappingInfo = "join_key: " + joinKey + ",md5: " + rowKey + ", ad3_mapping: ";
//            if (ad3Mapping != null && ad3Mapping.length() > 0) {
//                address_components.put("admin_division_3_ods", ad3Mapping);
//                input.f2.addEvent("old_admin_division_3_ods", address_components.get("admin_division_3_ods"));
//                input.f2.addEvent("ad3_mapping_found", ad3MappingInfo + ad3Mapping);
//            } else {
//                input.f2.addEvent("ad3_mapping_not_found", ad3MappingInfo);
//            }
//        }  catch (Exception e) {
//            input.f2.addEvent("ad3_mapping_exception", CommonUtil.getStackTrace(e));
//        }


        //lower 2 normal mapping
        for (String admin_key : admin_keys) {
            if (address_components.containsKey(admin_key)) {
                String admin = address_components.get(admin_key);
                String admin_lower = admin.toLowerCase();
                if (admin_key.startsWith("admin_division_1")) {
                    address_components.put(admin_key, my_official_ad1.getOrDefault(admin_lower, admin));
                } else if (admin_key.startsWith("admin_division_2")) {
                    address_components.put(admin_key, my_official_ad2.getOrDefault(admin_lower, admin));
                } else if (admin_key.startsWith("admin_division_3")) {
                    address_components.put(admin_key, my_official_ad3.getOrDefault(admin_lower, admin));
                } else if (admin_key.startsWith("admin_division_4")) {
                    address_components.put(admin_key, my_official_ad4.getOrDefault(admin_lower, admin));
                }
            }
        }

        if (address_components.containsKey("admin_division_4_ods") && address_components.get("admin_division_4_ods").equals("undefined"))
            address_components.put("admin_division_4_ods","");

        input.f1 = address_components;
        collector.collect(input);

        //google here源 official->unofficial copy一份处理
        if ((source.equals(AccessUtil.Google) || source.equals(AccessUtil.Here) ||source.equals(AccessUtil.GoogleCrawler)) &&
                official_unofficial_ad2_mapping.containsKey(address_components.get("admin_division_2_rgc"))) {

            InputMessage im_copy = GsonUtil.GsonToBean(GsonUtil.BeanToJson(input.f0), InputMessage.class);

            im_copy.setOds_id(im_copy.getOds_id() + "_copy");
            Map<String, String> address_components_copy = new HashMap<>(input.f1);

            TraceMsg traceMsg_copy = GsonUtil.GsonToBean(GsonUtil.BeanToJson(input.f2), TraceMsg.class);
            address_components_copy.put("admin_division_2_rgc", official_unofficial_ad2_mapping.get(address_components_copy.get("admin_division_2_rgc")));
            //这几个unofficial ad2 没有ad3 需要置空
            address_components_copy.put("admin_division_3_rgc","");
            traceMsg_copy.addErrorCode("UNOFFICIAL COPY");
            collector.collect(Tuple3.of(im_copy,address_components_copy,traceMsg_copy));
        }

    }
}
