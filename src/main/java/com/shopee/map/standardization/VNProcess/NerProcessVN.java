package com.shopee.map.standardization.VNProcess;

import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.NerSchema;
import com.shopee.map.standardization.NerUtil;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.security.NoSuchAlgorithmException;
import java.util.*;

import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

public class NerProcessVN extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {
    // 输入——三元组:<InputMessage,Map<String,String>,TraceMsg>,输出——三元组:<InputMessage,Map<String,String>,TraceMsg>
    private boolean use_cache = true;
    // cache默认打开，也可以使用构造函数初始化
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    public NerProcessVN(boolean use_cache) {
        this.use_cache = use_cache;
    }
    public NerProcessVN() {}


    /**
     * 构建NER缓存键
     * @param ad1 一级行政区划
     * @param ad2 二级行政区划
     * @param ad3 三级行政区划
     * @param content 内容（raw_address、name、address等）
     * @param is_new_data 是否为新数据
     * @return 构建好的缓存键
     */
    private String buildNerCacheKey(String ad1, String ad2, String ad3, String content, boolean is_new_data) {
        String baseKey;
        if (is_new_data) {
            // 新数据：ad1+ad2+content+版本号
            baseKey = ad1 + "_" + ad2 + "_" + content;
        } else {
            // 老数据：ad1+ad2+ad3+content
            baseKey = ad1 + "_" + ad2 + "_" + ad3 + "_" + content;
        }
        return CommonUtil.sha256(baseKey).substring(0,5) + "_" + baseKey;
    }


    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws NoSuchAlgorithmException {
        InputMessage inputMessage = input.f0;
        Map<String, String> components = input.f1;
        TraceMsg traceMsg = input.f2;
        String region = inputMessage.getRegion();

        if(inputMessage.getSource().equals(AccessUtil.NoPointInterpolation)){
            // NPI数据跳过分词操作
            collector.collect(input);
            return;
        }
        if (inputMessage.getSource().equals(AccessUtil.PoiPlatform)) {
            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                    || PoiPlatformOperationUndelete.equals(ods.getType())) {
                // 对poi的delete、undelete操作不需要处理地址内容
                traceMsg.addEvent("skip_ner", "for poi delete/undelete");
                collector.collect(input);
                return ;
            }
        }

        String source = inputMessage.getSource();
        String raw_address = components.get("raw_address");


        // adress std from ivy
        String original_raw_address = raw_address;
        if (source.equals(AccessUtil.GoogleCrawler) || source.equals(AccessUtil.Google) || source.equals(AccessUtil.User) || source.equals(AccessUtil.SpxDriver)){
            String std_address_mapping_pfmt = components.getOrDefault("std_address_mapping_pfmt","");
            if (StringUtils.isNotBlank(std_address_mapping_pfmt)){
                traceMsg.addEvent("std_address_mapping_pfmt_not_blank", std_address_mapping_pfmt);
                raw_address = std_address_mapping_pfmt;
                traceMsg.addEvent("std_address_mapping_ner_use_pfmt", "original_raw_address: " + original_raw_address + ", std_address_mapping_pfmt: " + std_address_mapping_pfmt);
            } else {
                traceMsg.addEvent("std_address_mapping_pfmt_is_blank", std_address_mapping_pfmt);
            }
        }
        // done

        String ad1 = "",ad2 = "",ad3 = "";
        if (source.equals(AccessUtil.User) || source.equals(AccessUtil.SpxDriver) || source.equals(AccessUtil.Risk) || source.equals(AccessUtil.PointInterpolation)){
             ad1 = components.get("admin_division_1_ods");
             ad2 = components.get("admin_division_2_ods");
             ad3 = components.get("admin_division_3_ods");
        } else {
            // （admin_division_rgc是啥数据）
            ad1 = components.get("admin_division_1_rgc");
            ad2 = components.get("admin_division_2_rgc");
            ad3 = components.get("admin_division_3_rgc");
        }
        // for cover ratio statistics
        if (inputMessage.getSource().equals(AccessUtil.Stat)) {
            // 如果是做覆盖率统计，如果有原始admin，就不采用rgc
            String ad1Tmp = components.getOrDefault("admin_division_1_ods", "");
            if (ad1Tmp.length() > 0) {
                ad1 = components.get("admin_division_1_ods");
                ad2 = components.get("admin_division_2_ods");
                ad3 = components.get("admin_division_3_ods");
            } else {
                ad1 = components.get("admin_division_1_rgc");
                ad2 = components.get("admin_division_2_rgc");
                ad3 = components.get("admin_division_3_rgc");
            }
        }

        // 构建用户数据Map用于判断数据类型
        Map<String, String> userMap = new HashMap<>();
        userMap.put("admin_division_1_ods", ad1);
        userMap.put("admin_division_2_ods", ad2);
        
        // 从data_type获取是否新老数据
        String dataType = components.getOrDefault("data_type", "old").toLowerCase(Locale.ROOT);
        boolean is_new_data;
        is_new_data = "new".equals(dataType);
        
        String ner_cache_key = buildNerCacheKey(ad1, ad2, ad3, raw_address, is_new_data);
        
        // sha256，其主要功能是对输入的字符串进行SHA-256 哈希计算，并将计算结果以十六进制字符串的形式返回。如果在计算过程中出现异常，方法将返回固定字符串 "abcde"
        NerSchema.NewNerOutput ner = PPHbase.getNER(ner_cache_key, region, traceMsg);
        // 其主要功能是从 HBase 数据库中根据给定的 rowKey 和 region 获取 NER（命名实体识别）结果。
        // 如果成功获取到结果，将其反序列化为NerSchema.NewNerOutput对象并返回；如果未找到结果或出现异常，则记录相应的事件信息，并根据情况返回 null。
        if (ner == null || !use_cache || inputMessage.getSource().equals(AccessUtil.Stat)) {
            NerSchema.NerInput nerInput = new NerSchema.NerInput("vn",raw_address, new NerSchema.ExistingEntities(ad1,ad2,ad3));
            if (is_new_data) {
                nerInput = new NerSchema.NerInput("vn",raw_address, new NerSchema.ExistingEntities(ad1,ad2), "new");
                traceMsg.addEvent("ner_input_vn_data_version_is_new", "ner_input_vn_data_version is new");
            }

            traceMsg.addEvent("ner_input_json", GsonUtil.BeanToJson(nerInput));


            // String region_id;
            // String data;// data中存储的事需要分词的address数据
            // ExistingEntities existing_entities;
            // String appid;
            try {
                ner = NerUtil.Ner(nerInput, region);
                //。  public static class NewNerOutput {    public static class Result{         public static class Entity {
                //        int err_num;                          List<Entity> entities;              String type;
                //        String err_msg;                       String formatted_address;           String target_value;
                //        String host;                          List<List<Object>> rest_info;       String original_value;
                //        Result result;                    }                                       float confidence;
                //    }                                                                             int start;
                //                                                                                  int end;
                //                                                                                  String source;
                //                                                                              }// Entity实例子有吗？
            } catch (Exception e) {
                traceMsg.has_error = true;
                traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput + ", exception: " + CommonUtil.getStackTrace(e));
                traceMsg.addErrorCode("NER ERROR");
                traceMsg.writeEvents();
                return;
            }
            if (!inputMessage.getSource().equals(AccessUtil.Stat)) {
                PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(ner), region, traceMsg);
                // 调用 PPHbase 类的putNER方法将NER结果存储到 HBase 中。
                // ner_cache_key 是缓存键，用于唯一标识 NER 结果。
                // GsonUtil.BeanToJson(ner)：将ner对象转换为JSON字符串。
                // region 是地区信息。
                // traceMsg 用于记录操作过程中的事件信息
            }
        }
        List<NerSchema.Entity> entities = ner.getResult().getEntities();
        // 存着Entity对象的列表
        List<NerSchema.Entity> poi_entities = null;
        NerSchema.NewNerOutput name_ner = null;
        NerSchema.NewNerOutput address_ner = null;


        if (inputMessage.getSource().equals(AccessUtil.GrabCrawler) && components.containsKey("need_ner_poi")){
            String name = components.get("poi_name");
            
            // 根据新老数据构建不同的缓存键
            ner_cache_key = buildNerCacheKey(ad1, ad2, ad3, name, is_new_data);
            
            name_ner = PPHbase.getNER(ner_cache_key, region, traceMsg);
            if (name_ner == null || !use_cache || inputMessage.getSource().equals(AccessUtil.Stat)) {
                NerSchema.NerInput nerInput = new NerSchema.NerInput("vn",name, new NerSchema.ExistingEntities(ad1,ad2,ad3));
                try {
                    name_ner = NerUtil.Ner(nerInput, Region.VN);
                } catch (Exception e) {
                    traceMsg.has_error = true;
                    traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput);
                    traceMsg.addErrorCode("NER ERROR");
                    traceMsg.writeEvents();
                    return;
                }
                if (!inputMessage.getSource().equals(AccessUtil.Stat)) {
                    PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(name_ner), region, traceMsg);
                }
            }
            poi_entities = name_ner.getResult().getEntities();
        }



        boolean multiple_flag = false;
        for (NerSchema.Entity entity : entities) {
            String type = entity.getType();
            String target_value = entity.getTarget_value();
            if (components.containsKey(type + "_parsed") && !type.equals("admin_division_1") && !type.equals("admin_division_2") && !type.equals("admin_division_3"))
                // 条件判断：components.containsKey(type + "_parsed")：检查 components 这个 Map 中是否已经包含以 type + "_parsed" 为键的元素。如果包含，说明之前已经处理过相同类型的实体。
                // !type.equals("admin_division_1") && !type.equals("admin_division_2") && !type.equals("admin_division_3")：排除类型为 "admin_division_1"、"admin_division_2" 和 "admin_division_3" 的实体
                multiple_flag = true;
            else
                // 执行操作：如果上述条件都满足，将 multiple_flag 标志设置为 true，表示出现了重复类型（除行政区划类型外）的实体。
                // 如果条件不满足，将 type + "_parsed" 作为键，target_value 作为值，存入 components 这个 Map 中。
                components.put(type+"_parsed",target_value);
        }

        if ( source.equals(AccessUtil.GoogleCrawler) &&
                !components.containsKey("place_name_parsed") &&
                StringUtils.isNotBlank(components.get("category")) &&
                 !components.get("category").equals("Công trình xây dựng")
                && !components.get("category").equals("CEP")// 品类词不为CEP
                && !components.get("category").equals("Chung cư")
        ){
            String poi_name = components.get("poi_name");
            String address = components.get("address");
            if (address.contains(poi_name)){
                address = address.replace(poi_name,"");
                address = address.trim();
                if (address.startsWith(",")) {
                    address = address.substring(1);  // 去除开头的逗号
                }
                if (address.endsWith(",")) {
                    address = address.substring(0, address.length() - 1);  // 去除结尾的逗号
                }
            }
            
            // 根据新老数据构建不同的缓存键
            ner_cache_key = buildNerCacheKey(ad1, ad2, ad3, address, is_new_data);
            
            address_ner = PPHbase.getNER(ner_cache_key, region, traceMsg);
            if (address_ner == null || !use_cache || inputMessage.getSource().equals(AccessUtil.Stat)) {
                NerSchema.NerInput nerInput = new NerSchema.NerInput("vn",address, new NerSchema.ExistingEntities(ad1,ad2,ad3));
                try {
                    address_ner = NerUtil.Ner(nerInput, Region.VN);
                } catch (Exception e) {
                    traceMsg.has_error = true;
                    traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput);
                    traceMsg.addErrorCode("NER ERROR");
                    traceMsg.writeEvents();
                    return;
                }
                if (!inputMessage.getSource().equals(AccessUtil.Stat)) {
                    PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(name_ner), region, traceMsg);
                }
            }
            components.entrySet().removeIf(entry -> entry.getKey().endsWith("_parsed"));
            for (NerSchema.Entity entity : address_ner.getResult().getEntities()) {
                if (!components.containsKey(entity.getType() + "_parsed")){
                    components.put(entity.getType() + "_parsed" ,entity.getTarget_value());
                }
            }

            components.put("place_name_parsed", poi_name);
            if (components.containsKey("neighborhood_parsed") && components.containsKey("admin_division_3_rgc")
                    && CommonUtil.containsIgnoreCaseAndWhitespace(components.get("admin_division_3_rgc").toLowerCase(),components.get("neighborhood_parsed").toLowerCase()))
                components.remove("neighborhood_parsed");

            traceMsg.addErrorCode("Google Crawler Add Poi");
        }

        if (source.equals(AccessUtil.GrabCrawler) &&  components.containsKey("need_ner_poi") && poi_entities != null){
            Collections.reverse(poi_entities);
            for (NerSchema.Entity entity : poi_entities) {
                String type = entity.getType();
                String target_value = entity.getTarget_value();
                components.put(type+"_parsed",target_value);
            }
            traceMsg.addErrorCode("Grab Name Address NER");
            traceMsg.addEvent("address ner result",GsonUtil.BeanToJson(entities));
            traceMsg.addEvent("name ner result",GsonUtil.BeanToJson(poi_entities));
        }


        if (multiple_flag){
            traceMsg.addErrorCode("NER returns multiple same types");
            traceMsg.addEvent("NER result",GsonUtil.BeanToJson(entities));
        }
        // multiple_flag为true说明之前已经处理过相同类型的实体。

        String ner_result_json = address_ner != null? GsonUtil.BeanToJson(address_ner) :( name_ner != null ? GsonUtil.BeanToJson(ner) +"\n" + GsonUtil.BeanToJson(name_ner) : GsonUtil.BeanToJson(ner));
        // 如果 address_ner 不为 null：调用 GsonUtil.BeanToJson(address_ner) 方法将 address_ner 对象转换为 JSON 字符串，并将其赋值给 ner_result_json。
        // 如果 address_ner 为 null 且 name_ner 不为 null：将 ner 对象和 name_ner 对象分别转换为 JSON 字符串，并用换行符 \n 连接起来，赋值给 ner_result_json。
        // 如果 address_ner 和 name_ner 都为 null：将 ner 对象转换为 JSON 字符串，并赋值给 ner_result_json。
        components.put("ner_result_json", ner_result_json);
        traceMsg.addEvent("NER RESULT", components.toString());
        collector.collect(Tuple3.of(inputMessage, components, traceMsg));
        // 此时数据类型为Tuple3.of(inputMessage, components, traceMsg)，
        // 其中component为Map<String,String>，内容为加上了切词出来的components.put(type+"_parsed",target_value)
        // 以及components.put("ner_result_json", ner_result_json);
    }
}