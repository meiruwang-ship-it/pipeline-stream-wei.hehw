package com.shopee.map.standardization.PHProcess;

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

public class NerProcessPH extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {

    private boolean use_cache = true;
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    public NerProcessPH(boolean use_cache) {
        this.use_cache = use_cache;
    }
    public NerProcessPH() {}

    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws NoSuchAlgorithmException {
        InputMessage inputMessage = input.f0;
        Map<String, String> components = input.f1;
        TraceMsg traceMsg = input.f2;

        String source = inputMessage.getSource();
        String raw_address = components.get("raw_address");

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

        String ad1 = "",ad2 = "",ad3 = "",ad4 = "";
        String zipcode = components.getOrDefault("zipcode","");
        if (source.equals(AccessUtil.User) || source.equals(AccessUtil.SpxDriver) || source.equals(AccessUtil.Risk) || components.containsKey(GetODSContentPH.information)){
            ad1 = components.get("admin_division_1_ods");
            ad2 = components.get("admin_division_2_ods");
            ad3 = components.get("admin_division_3_ods");
            ad4 = components.get("admin_division_4_ods");
        } else {
            ad1 = components.get("admin_division_1_rgc");
            ad2 = components.get("admin_division_2_rgc");
            ad3 = components.get("admin_division_3_rgc");
            ad4 = components.get("admin_division_4_rgc");
        }

        //        for cover ratio statistics
        if (inputMessage.getSource().equals(AccessUtil.Stat)) {
//            如果是做覆盖率统计，如果有原始admin，就不采用rgc
            String ad1Tmp = components.getOrDefault("admin_division_1_ods", "");
            if (ad1Tmp.length() > 0) {
                ad1 = components.get("admin_division_1_ods");
                ad2 = components.get("admin_division_2_ods");
                ad3 = components.get("admin_division_3_ods");
                ad4 = components.get("admin_division_4_ods");
            } else {
                ad1 = components.get("admin_division_1_rgc");
                ad2 = components.get("admin_division_2_rgc");
                ad3 = components.get("admin_division_3_rgc");
                ad4 = components.get("admin_division_4_rgc");
            }
        }

        String ner_cache_key = ad1 + "_" + ad2 + "_" + ad3 + "_"  + ad4   + "_" + raw_address + "_"+zipcode;
        ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" +ner_cache_key;

        NerSchema.NewNerOutput ner = PPHbase.getNER(ner_cache_key,inputMessage.getRegion(), traceMsg);
        if (ner == null || !use_cache) {
            NerSchema.NerInput nerInput = new NerSchema.NerInput("ph",raw_address, new NerSchema.ExistingEntities(ad1,ad2,ad3,ad4,zipcode));
            try {
                ner = NerUtil.Ner(nerInput, Region.PH);
            } catch (Exception e) {
                traceMsg.has_error = true;
                traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput);
                traceMsg.addErrorCode("NER ERROR");
                traceMsg.writeEvents();
                return;
            }
            PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(ner),inputMessage.getRegion(), traceMsg);
        }
        List<NerSchema.Entity> entities = ner.getResult().getEntities();

        List<NerSchema.Entity> poi_entities = null;
        NerSchema.NewNerOutput name_ner = null;
        NerSchema.NewNerOutput address_ner = null;


        if (inputMessage.getSource().equals(AccessUtil.GrabCrawler) && components.containsKey("need_ner_poi")){
            String name = components.get("poi_name");
            ner_cache_key =  ad1 + "_" + ad2 + "_" + ad3 + "_"  + ad4   + "_" + name + "_"+zipcode;
            ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" +ner_cache_key;
            name_ner = PPHbase.getNER(ner_cache_key, inputMessage.getRegion(), traceMsg);
            if (name_ner == null || !use_cache) {
                NerSchema.NerInput nerInput = new NerSchema.NerInput("ph",name, new NerSchema.ExistingEntities(ad1,ad2,ad3,ad4,zipcode));
                try {
                    name_ner = NerUtil.Ner(nerInput, Region.PH);
                } catch (Exception e) {
                    traceMsg.has_error = true;
                    traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput);
                    traceMsg.addErrorCode("NER ERROR");
                    traceMsg.writeEvents();
                    return;
                }
                PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(name_ner), inputMessage.getRegion(), traceMsg);
            }
            poi_entities = name_ner.getResult().getEntities();
        }



        boolean multiple_flag = false;
        for (NerSchema.Entity entity : entities) {
            String type = entity.getType();
            String target_value = entity.getTarget_value();
            if (components.containsKey(type + "_parsed") && !type.equals("admin_division_1") && !type.equals("admin_division_2") && !type.equals("admin_division_3") && !type.equals("admin_division_4")){
                multiple_flag = true;
                // place_name/street 拼接
                if (type.equals("place_name") || type.equals("street")){
                    components.put(type+"_parsed",components.get(type+"_parsed")+" "+target_value);
                }

            }

            else
                components.put(type+"_parsed",target_value);
        }


        if (source.equals(AccessUtil.GrabCrawler) &&  components.containsKey("need_ner_poi") && poi_entities != null){
            HashMap<String, String> rec = new HashMap<>();
            for (NerSchema.Entity entity : poi_entities) {
                String type = entity.getType();
                String target_value = entity.getTarget_value();

                if (rec.containsKey(type + "_parsed") && !type.equals("admin_division_1") && !type.equals("admin_division_2") && !type.equals("admin_division_3") && !type.equals("admin_division_4")){
                    // place_name/street 拼接
                    if (type.equals("place_name") || type.equals("street")){
                       target_value = rec.get(type+"_parsed")+" "+target_value;
                       rec.put(type+"_parsed",target_value);
                       components.put(type+"_parsed",target_value);
                    }
                }
                else {
                    rec.put(type+"_parsed",target_value);
                    components.put(type+"_parsed",target_value);
                }
            }
            traceMsg.addErrorCode("Grab Name Address NER");
            traceMsg.addEvent("address ner result",GsonUtil.BeanToJson(entities));
            traceMsg.addEvent("name ner result",GsonUtil.BeanToJson(poi_entities));
        }


        if (source.equals(AccessUtil.GoogleCrawler) &&
                !components.containsKey("place_name_parsed") &&
                StringUtils.isNotBlank(components.get("poi_name")) &&
                !components.get("poi_name").toLowerCase(Locale.ROOT).contains("street") &&  // 原始poi数据中不可以带有street
                StringUtils.isNotBlank(components.get("category")) &&
                !components.get("category").equals("Building")  // 建筑物
                && !components.get("category").equals("Intersection")  // 街道信息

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
            ner_cache_key =  ad1 + "_" + ad2 + "_" + ad3 + "_"  + ad4   + "_" + address + "_"+zipcode;
            ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" +ner_cache_key;
            address_ner = PPHbase.getNER(ner_cache_key, inputMessage.getRegion(), traceMsg);
            if (address_ner == null || !use_cache) {
                NerSchema.NerInput nerInput = new NerSchema.NerInput("ph",address, new NerSchema.ExistingEntities(ad1,ad2,ad3,ad4,zipcode));
                try {
                    address_ner = NerUtil.Ner(nerInput, Region.PH);
                } catch (Exception e) {
                    traceMsg.has_error = true;
                    traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput);
                    traceMsg.addErrorCode("NER ERROR");
                    traceMsg.writeEvents();
                    return;
                }
                PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(address_ner), inputMessage.getRegion(), traceMsg);
            }
            components.entrySet().removeIf(entry -> entry.getKey().endsWith("_parsed"));
            for (NerSchema.Entity entity : address_ner.getResult().getEntities()) {
                String type = entity.getType();
                String target_value = entity.getTarget_value();
                if (components.containsKey(type + "_parsed") && !type.equals("admin_division_1") && !type.equals("admin_division_2") && !type.equals("admin_division_3") && !type.equals("admin_division_4")){
                    multiple_flag = true;
                    // place_name/street 拼接
                    if (type.equals("place_name") || type.equals("street")){
                        components.put(type+"_parsed",components.get(type+"_parsed")+" "+target_value);
                    }
                }
                else
                    components.put(type+"_parsed",target_value);
            }

            components.put("place_name_parsed", CommonUtil.capitalizeVietnamese(poi_name));
            traceMsg.addErrorCode("Google Crawler Add Poi");
        }

        if (multiple_flag){
            traceMsg.addErrorCode("NER returns multiple same types");
            traceMsg.addEvent("NER result",GsonUtil.BeanToJson(entities));
        }
        String ner_result_json = address_ner != null? GsonUtil.BeanToJson(address_ner) :( name_ner != null ? GsonUtil.BeanToJson(ner) +"\n" + GsonUtil.BeanToJson(name_ner) : GsonUtil.BeanToJson(ner));

        components.put("ner_result_json", ner_result_json);
        traceMsg.addEvent("NER RESULT", components.toString());
        collector.collect(Tuple3.of(inputMessage, components, traceMsg));
    }
}