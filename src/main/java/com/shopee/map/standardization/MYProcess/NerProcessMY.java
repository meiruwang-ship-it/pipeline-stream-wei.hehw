package com.shopee.map.standardization.MYProcess;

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
import com.shopee.map.filter.filterUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static com.shopee.map.utils.AccessUtil.Interpolation;
import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

public class NerProcessMY extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {

    private boolean use_cache = true;
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    public NerProcessMY(boolean use_cache) {
        this.use_cache = use_cache;
    }
    public NerProcessMY() {}

    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws NoSuchAlgorithmException {
        InputMessage inputMessage = input.f0;
        Map<String, String> components = input.f1;
        TraceMsg traceMsg = input.f2;
        String source = inputMessage.getSource();
        String raw_address = components.get("raw_address");
        if (source.equals(Interpolation)){
            traceMsg.addEvent("MY interpolation","jump ner");
            collector.collect(Tuple3.of(inputMessage, components, traceMsg));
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

        String ad1 = "",ad2 = "",ad3 = "";
        if (source.equals(AccessUtil.User) || source.equals(AccessUtil.SpxDriver) || source.equals(AccessUtil.AdminFilled)){
             ad1 = components.get("admin_division_1_ods");
             ad2 = components.get("admin_division_2_ods");
             ad3 = components.get("admin_division_3_ods");
        } else {
            ad1 = components.get("admin_division_1_rgc");
            ad2 = components.get("admin_division_2_rgc");
            ad3 = components.get("admin_division_3_rgc");
        }

        //        for cover ratio statistics
        if (inputMessage.getSource().equals(AccessUtil.Stat)) {
//            如果是做覆盖率统计，如果有原始admin，就不采用rgc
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

        String ner_cache_key = ad1 + "_" + ad2 + "_" + ad3 + "_" + raw_address;
        ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" +ner_cache_key;

        NerSchema.NewNerOutput ner = PPHbase.getNER(ner_cache_key,inputMessage.getRegion(), traceMsg);
        if (ner == null || !use_cache) {
            traceMsg.addEvent("use_ner_service", "");
            NerSchema.NerInput nerInput = new NerSchema.NerInput("my",raw_address, new NerSchema.ExistingEntities(ad1,ad2,ad3));
            try {
                ner = NerUtil.Ner(nerInput, Region.MY);
            } catch (Exception e) {
                traceMsg.has_error = true;
                traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput);
                traceMsg.addErrorCode("NER ERROR");
                traceMsg.writeEvents();
                return;
            }
            PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(ner), inputMessage.getRegion(), traceMsg);
        }

        List<NerSchema.Entity> poi_entities = null;
        NerSchema.NewNerOutput name_ner = null;

        if (inputMessage.getSource().equals(AccessUtil.GrabCrawler) && components.containsKey("need_ner_poi")){
            String name = components.get("poi_name");
            ner_cache_key = ad1 + "_" + ad2 + "_" + ad3 + "_" + name;
            ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" +ner_cache_key;
            name_ner = PPHbase.getNER(ner_cache_key, Region.MY, traceMsg);
            if (name_ner == null || !use_cache) {
                NerSchema.NerInput nerInput = new NerSchema.NerInput("my",name, new NerSchema.ExistingEntities(ad1,ad2,ad3));
                try {
                    name_ner = NerUtil.Ner(nerInput, Region.MY);
                } catch (Exception e) {
                    traceMsg.has_error = true;
                    traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput);
                    traceMsg.addErrorCode("NER ERROR");
                    traceMsg.writeEvents();
                    return;
                }
                PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(name_ner), Region.MY, traceMsg);
            }
            poi_entities = name_ner.getResult().getEntities();
        }


        List<NerSchema.Entity> entities = ner.getResult().getEntities();

        for (NerSchema.Entity entity : entities) {
            String type = entity.getType();
            String target_value = entity.getTarget_value();
            if (!components.containsKey(type + "_parsed"))
                components.put(type+"_parsed",target_value);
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

        components.put("ner_result_json", GsonUtil.BeanToJson(ner));
        traceMsg.addEvent("NER RESULT", components.toString());
        collector.collect(Tuple3.of(inputMessage, components, traceMsg));
    }
}