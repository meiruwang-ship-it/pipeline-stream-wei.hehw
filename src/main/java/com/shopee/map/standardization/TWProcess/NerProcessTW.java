package com.shopee.map.standardization.TWProcess;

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

import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

public class NerProcessTW extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {

    private boolean use_cache = true;
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    public NerProcessTW(boolean use_cache) {
        this.use_cache = use_cache;
    }
    public NerProcessTW() {}

    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws NoSuchAlgorithmException {
        InputMessage inputMessage = input.f0;
        Map<String, String> components = input.f1;
        TraceMsg traceMsg = input.f2;

        if(inputMessage.getSource().equals(AccessUtil.PointInterpolation) || inputMessage.getSource().equals(AccessUtil.NoPointInterpolation)){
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
            NerSchema.NerInput nerInput = new NerSchema.NerInput("tw", raw_address, new NerSchema.ExistingEntities(ad1,ad2));
            traceMsg.addEvent("ner_input_json", GsonUtil.BeanToJson(nerInput));
            try {
                ner = NerUtil.Ner(nerInput, Region.TW, traceMsg);
            } catch (Exception e) {
                traceMsg.has_error = true;
                traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput + ", exception: " + CommonUtil.getStackTrace(e));
                traceMsg.addErrorCode("NER ERROR");
                traceMsg.writeEvents();
                return;
            }
            PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(ner),inputMessage.getRegion(), traceMsg);
        }
        List<NerSchema.Entity> entities = ner.getResult().getEntities();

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
        components.put("ner_result_json", GsonUtil.BeanToJson(ner));
        traceMsg.addEvent("NER RESULT", components.toString());
        traceNer(components, traceMsg);
        collector.collect(Tuple3.of(inputMessage, components, traceMsg));
    }

    public void traceNer(Map<String, String>components, TraceMsg traceMsg) {
        List<String> nerKeys = new ArrayList<String>();
        nerKeys.add("room");
        nerKeys.add("floor");
        nerKeys.add("building");
        nerKeys.add("house_number");
        nerKeys.add("place_name");
        nerKeys.add("road");
        nerKeys.add("road_name");
        nerKeys.add("road_number");
        nerKeys.add("lane");
        nerKeys.add("alley");
        nerKeys.add("sub_alley");
        nerKeys.add("area");
        nerKeys.add("neighborhood");
        nerKeys.add("village");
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