package com.shopee.map.standardization.THProcess;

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

public class NerProcessTH extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {

    private boolean use_cache = true;
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    public NerProcessTH() {}

    public NerProcessTH(boolean use_cache) {
        this.use_cache = use_cache;
    }

    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws NoSuchAlgorithmException {
        InputMessage inputMessage = input.f0;
        Map<String, String> components = input.f1;
        TraceMsg traceMsg = input.f2;

        if(inputMessage.getSource().equals(AccessUtil.Interpolation) || inputMessage.getSource().equals(AccessUtil.AdminFilled)){
            collector.collect(input);
            return;
        }
        if (inputMessage.getSource().equals(AccessUtil.PoiPlatform)) {
            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (ods == null) {
                traceMsg.addEvent("ods_is_null_for_ner", "ods content: " + inputMessage.getOds_content());
                traceMsg.has_error = true;
                traceMsg.addEvent("error msg", "null ODSPoiPlatformSchema from ods content");
                collector.collect(input);
                return ;
            } else {
                if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                        || PoiPlatformOperationUndelete.equals(ods.getType())) {
// 对poi的delete、undelete操作不需要处理地址内容
                    traceMsg.addEvent("skip_ner", "for poi delete/undelete");
                    collector.collect(input);
                    return ;
                }
            }

        }

        String source = inputMessage.getSource();
        String raw_address = components.get("raw_address");

        String ad1 = "",ad2 = "";
        if (source.equals(AccessUtil.User) || source.equals(AccessUtil.SpxDriver) || source.equals(AccessUtil.Risk)){
             ad1 = components.get("admin_division_1_ods");
             ad2 = components.get("admin_division_2_ods");
        } else {
            ad1 = components.get("admin_division_1_rgc");
            ad2 = components.get("admin_division_2_rgc");
        }

        //        for cover ratio statistics
        if (inputMessage.getSource().equals(AccessUtil.Stat)) {
//            如果是做覆盖率统计，如果有原始admin，就不采用rgc
            String ad1Tmp = components.getOrDefault("admin_division_1_ods", "");
            if (ad1Tmp.length() > 0) {
                ad1 = components.get("admin_division_1_ods");
                ad2 = components.get("admin_division_2_ods");
            } else {
                ad1 = components.get("admin_division_1_rgc");
                ad2 = components.get("admin_division_2_rgc");
            }
        }

        String ner_cache_key = ad1 + "_" + ad2 + "_" + raw_address;

        ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" +ner_cache_key;
        NerSchema.NewNerOutput ner = PPHbase.getNER(ner_cache_key,inputMessage.getRegion(), traceMsg);

        if (ner == null || !use_cache) {
            NerSchema.NerInput nerInput = new NerSchema.NerInput("th",raw_address, new NerSchema.ExistingEntities(ad1, ad2));
            try {
                if (inputMessage.getRegion().equals(Region.TH_RISK)){
                    ner = NerUtil.Ner(nerInput,Region.TH_RISK);
                }
                else ner = NerUtil.Ner(nerInput, Region.TH);
            } catch (Exception e) {
                traceMsg.has_error = true;
                traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput);
                traceMsg.addEvent("error msg", CommonUtil.getStackTrace(e));
                traceMsg.addErrorCode("NER ERROR");
                traceMsg.writeEvents();
                return;
            }
            PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(ner), inputMessage.getRegion(), traceMsg);
        }
        Map<String, String> ner_map = new HashMap<>();
        List<NerSchema.Entity> entities = ner.getResult().getEntities();
        List<NerSchema.Entity> modelEntities = new ArrayList<>();
        List<NerSchema.Entity> otherEntities = new ArrayList<>();

        List<NerSchema.Entity> poi_entities = null;
        NerSchema.NewNerOutput name_ner = null;
        // GrabCrawler单独使用name ner
        if (inputMessage.getSource().equals(AccessUtil.GrabCrawler) && components.containsKey("need_ner_poi")){
            String name = components.get("poi_name");
            ner_cache_key = ad1 + "_" + ad2 + "_" + name;
            ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" +ner_cache_key;
            name_ner = PPHbase.getNER(ner_cache_key, inputMessage.getRegion(), traceMsg);
            if (name_ner == null || !use_cache) {
                NerSchema.NerInput nerInput = new NerSchema.NerInput("th", name, new NerSchema.ExistingEntities(ad1,ad2));
                try {
                    name_ner = NerUtil.Ner(nerInput, Region.TH);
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
        entities.forEach(entity -> {
            if (entity.getSource().equals("model"))
                modelEntities.add(entity);
            else
                otherEntities.add(entity);
        });
        otherEntities.addAll(modelEntities);
        entities = otherEntities;
        int street_name_count = 1, street_number_count = 1, alley_name_count = 1, alley_number_count = 1,place_name_count = 1;
        String street_name_ori = "", street_number_ori = "", alley_name_ori = "", alley_number_ori =  "";
        for (NerSchema.Entity entity : entities) {
            String type = entity.getType();
            String target_value = entity.getTarget_value();
            String original_value = entity.getOriginal_value();
            if(type.equals("place_name") && ner_map.containsKey(type)){
                ner_map.put(type + "_" + place_name_count + "_other",ner_map.remove(type));
                ner_map.put(type, target_value);
            } else if ((type.equals("street") || type.equals("alley")) && ner_map.containsKey(type)) {
                ner_map.put(type, ner_map.get(type) + " " + target_value);
            } else if (type.equals("street_name")) {
                street_name_ori = original_value;
                if (ner_map.containsKey(type)){
                    ner_map.put(type + "_" + street_name_count + "_other", ner_map.remove(type));
                    street_name_count++;
                }
                ner_map.put(type, target_value);
            } else if (type.equals("street_number")) {
                street_number_ori = original_value;
                if (ner_map.containsKey(type)){
                    ner_map.put(type + "_" + street_number_count + "_other", ner_map.remove(type));
                    street_number_count++;
                }
                ner_map.put(type,target_value);
            } else if (type.equals("alley_name")) {
                alley_name_ori = original_value;
                if (ner_map.containsKey(type)){
                    ner_map.put(type + "_" + alley_name_count + "_other", ner_map.remove(type));
                    alley_name_count++;
                }
                ner_map.put(type,target_value);
            } else if (type.equals("alley_number")) {
                alley_number_ori = original_value;
                if (ner_map.containsKey(type)){
                    ner_map.put(type + "_" + alley_number_count + "_other", ner_map.remove(type));
                    alley_number_count++;
                }
                ner_map.put(type,target_value);
            } else {
                ner_map.put(type,target_value);
            }
        }
        if (StringUtils.isNotBlank(street_number_ori) && !street_name_ori.equals(street_number_ori)){
            components.put("street_number_" + street_number_count + "_other",ner_map.remove("street_number"));
        }
        if (StringUtils.isNotBlank(alley_number_ori) && !alley_name_ori.equals(alley_number_ori)){
            components.put("alley_number_" + alley_number_count + "_other",ner_map.remove("alley_number"));
        }
        if (ner_map.containsKey("street_name") && !ner_map.containsKey("street")){
            ner_map.remove("street_name");
        }
        if (ner_map.containsKey("alley_name") && !ner_map.containsKey("alley")){
            ner_map.remove("alley_name");
        }
        if (ner_map.containsKey("street_number") && !ner_map.containsKey("street")){
            ner_map.remove("street_number");
        }
        if (ner_map.containsKey("alley_number") && !ner_map.containsKey("alley")){
            ner_map.remove("alley_number");
        }
        ner_map.forEach((k,v) -> {
            if (k.endsWith("_other"))
                components.put(k,v);
            else
                components.put(k+"_parsed",v);
        });
        if (source.equals(AccessUtil.GrabCrawler) &&  components.containsKey("need_ner_poi") && poi_entities != null){
            Collections.reverse(poi_entities);
            // Collections.reverse(poi_entities)用于反转 poi_entities 集合中元素的顺序
            for (NerSchema.Entity entity : poi_entities) {
                // 将对address分词后对结果加入Map<String,String>
                String type = entity.getType();
                String target_value = entity.getTarget_value();
                components.put(type+"_parsed",target_value);
            }
            traceMsg.addErrorCode("Grab Name Address NER");
            traceMsg.addEvent("address ner result",GsonUtil.BeanToJson(entities));
            traceMsg.addEvent("name ner result",GsonUtil.BeanToJson(poi_entities));
        }
        traceMsg.addEvent("NER RESULT", components.toString());
        components.put("parsed_ner_result",GsonUtil.BeanToJson(ner_map));
        components.put("ner_result_json", GsonUtil.BeanToJson(ner.getResult()));
        collector.collect(Tuple3.of(inputMessage, components, traceMsg));
    }
}