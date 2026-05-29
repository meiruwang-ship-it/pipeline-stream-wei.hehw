package com.shopee.map.standardization.SGProcess;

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
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Collections;

import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2025/4/7 14:22
 */
public class NerProcessSG extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {

    private boolean use_cache = true;
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    public NerProcessSG(boolean use_cache) {
        this.use_cache = use_cache;
    }
    public NerProcessSG() {}

    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws NoSuchAlgorithmException {
        InputMessage inputMessage = input.f0;
        Map<String, String> components = input.f1;
        TraceMsg traceMsg = input.f2;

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
        if (inputMessage.getSource().equals(AccessUtil.SGOfficialZipcode)) {
            traceMsg.addEvent("skip_ner", "for sg official zipcode");
            collector.collect(input);
            return ;
        }

        String source = inputMessage.getSource();
        String raw_address = components.get("raw_address");

        String ad1 = "",ad2 = "";
        if (source.equals(AccessUtil.User) || source.equals(AccessUtil.SpxDriver)){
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
        ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" + ner_cache_key;

        NerSchema.NewNerOutput ner = PPHbase.getNER(ner_cache_key,inputMessage.getRegion(), traceMsg);
        if (ner == null || !use_cache) {
            NerSchema.NerInput nerInput = new NerSchema.NerInput(Region.SG, raw_address, new NerSchema.ExistingEntities());
            traceMsg.addEvent("ner_input_json", GsonUtil.BeanToJson(nerInput));
            try {
                ner = NerUtil.Ner(nerInput, Region.SG);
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
        // 存着Entity对象的列表
        List<NerSchema.Entity> poi_entities = null;
        NerSchema.NewNerOutput name_ner = null;
        // grab需要对name进行切词
        if (inputMessage.getSource().equals(AccessUtil.GrabCrawler) && components.containsKey("need_ner_poi")){
            String name = components.get("poi_name");
            ner_cache_key = ad1 + "_" + ad2 + "_" + name;
            ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" +ner_cache_key;
            name_ner = PPHbase.getNER(ner_cache_key, inputMessage.getRegion(), traceMsg);
            if (name_ner == null || !use_cache) {
                NerSchema.NerInput nerInput = new NerSchema.NerInput(Region.SG, raw_address, new NerSchema.ExistingEntities());
                try {
                    name_ner = NerUtil.Ner(nerInput, Region.SG);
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

        boolean multiple_flag = false;
        for (NerSchema.Entity entity : entities) {
            String type = entity.getType();
            String target_value = entity.getTarget_value();
            if (components.containsKey(type + "_parsed") && !type.equals("admin_division_1") && !type.equals("admin_division_2") && !type.equals("admin_division_3"))
                multiple_flag = true;
            else
                components.put(type+"_parsed",target_value);
        }
        if (multiple_flag){
            traceMsg.addErrorCode("NER returns multiple same types");
            traceMsg.addEvent("NER result",GsonUtil.BeanToJson(entities));
        }
        String ner_result_json = name_ner != null? GsonUtil.BeanToJson(ner) +"\n" + GsonUtil.BeanToJson(name_ner) : GsonUtil.BeanToJson(ner);
        components.put("ner_result_json", GsonUtil.BeanToJson(ner_result_json));
        traceMsg.addEvent("NER RESULT", components.toString());
        traceNer(components, traceMsg);
        collector.collect(Tuple3.of(inputMessage, components, traceMsg));
    }

    public void traceNer(Map<String, String>components, TraceMsg traceMsg) {
        List<String> nerKeys = new ArrayList<String>();
        nerKeys.add("room");
        nerKeys.add("floor");
        nerKeys.add("block");
        nerKeys.add("place_name");
        nerKeys.add("street");
        nerKeys.add("street_name");
        nerKeys.add("street_number");
        nerKeys.add("admin_division_2");
        nerKeys.add("admin_division_1");

        int num = 0;
        for (String key: nerKeys) {
            String k = key + "_parsed";
            String v = components.getOrDefault(k, "");
            if (!"".equals(v)){
                num = num+1;
                traceMsg.addEvent("ner_key_exist_" + key, v);
            }
        }
        traceMsg.addEvent("ner_parsed_key_num", "" + num);
    }

}
