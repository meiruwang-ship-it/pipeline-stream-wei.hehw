package com.shopee.map.standardization.IDProcess;

import com.shopee.map.access.Interpolation;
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
import org.junit.Test;

import java.security.NoSuchAlgorithmException;
import java.util.*;

import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

public class NerProcessID extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {

    private boolean use_cache = true;
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    public NerProcessID() {}

    public NerProcessID(boolean use_cache) {this.use_cache = use_cache;}

    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws NoSuchAlgorithmException {
        InputMessage inputMessage = input.f0;
        Map<String, String> components = input.f1;
        TraceMsg traceMsg = input.f2;
        String region = inputMessage.getRegion();

        // ID HERE源无需ner；stvw 整份 pp 复用算法侧，无需 NER
        if(inputMessage.getSource().equals(AccessUtil.TomTom)
                || inputMessage.getSource().equals(AccessUtil.Here)
                || inputMessage.getSource().equals(AccessUtil.ParentPOI)
                || inputMessage.getSource().equals(AccessUtil.Interpolation)
                || inputMessage.getSource().equals(AccessUtil.Stvw)){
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

        String ad1 = "",ad2 = "",ad3 = "";
        if (source.equals(AccessUtil.User)
                || source.equals(AccessUtil.SpxDriver)
                || source.equals(AccessUtil.Risk)
                || source.equals(AccessUtil.Risk_Seller)){
             ad1 = components.get("admin_division_1_ods");
             ad2 = components.get("admin_division_2_ods");
             ad3 = components.get("admin_division_3_ods");
        } else {
            ad1 = components.get("admin_division_1_rgc");
            ad2 = components.get("admin_division_2_rgc");
            ad3 = components.get("admin_division_3_rgc");
        }
        // for cover ratio statistics
        if (inputMessage.getSource().equals(AccessUtil.Stat)) {
            // 如果是做覆盖率统计，如果有原始admin，就不采用rgc
            String ad1Tmp = components.getOrDefault("admin_division_1_ods", "");
            // getOrDefault 是 Java 中 Map 接口提供的一个非常实用的方法，它允许你在获取 Map 中指定键对应的值时，
            // 当该键不存在于 Map 中时返回一个默认值，而不是返回 null。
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
        // 计算sha256哈希值并取前五位
        NerSchema.NewNerOutput ner = PPHbase.getNER(ner_cache_key,inputMessage.getRegion(), traceMsg);
        // getNER主要功能是从 HBase 中获取指定 rowKey 和 region 的 NER（命名实体识别）结果。
        // 如果获取到结果，会将其反序列化为 NerSchema.NewNerOutput 对象并返回；
        // 如果未获取到结果或出现异常，则返回 null。同时，使用 TraceMsg 对象记录操作过程中的各种事件和错误信息。
        if (ner == null || !use_cache) {
            // 如果是跑覆盖率统计，也需要直接做ner，不使用cache
            NerSchema.NerInput nerInput =
                    new NerSchema.NerInput("id",raw_address, new NerSchema.ExistingEntities(ad1, ad2, ad3));
            try {
                traceMsg.addEvent("ner_input_json", GsonUtil.BeanToJson(nerInput));
                ner = NerUtil.Ner(nerInput, region);
                traceMsg.addEvent("ner_output_json", GsonUtil.BeanToJson(ner));
            } catch (Exception e) {
                traceMsg.has_error = true;
                traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput);
                traceMsg.addEvent("NER ERROR", "ner_input_json = " + GsonUtil.BeanToJson(nerInput));
                traceMsg.addEvent("error msg", CommonUtil.getStackTrace(e));
                traceMsg.addErrorCode("NER ERROR");
                traceMsg.writeEvents();
                return;
            }
            PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(ner), inputMessage.getRegion(), traceMsg);
        }
        List<NerSchema.Entity> entities = ner.getResult().getEntities();
        List<NerSchema.Entity> poi_entities = null;
        NerSchema.NewNerOutput name_ner = null;

        if (inputMessage.getSource().equals(AccessUtil.GrabCrawler) && components.containsKey("need_ner_poi")){
            String name = components.get("poi_name");
            ner_cache_key = ad1 + "_" + ad2 + "_" + ad3 + "_" + name;
            ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" +ner_cache_key;
            name_ner = PPHbase.getNER(ner_cache_key, region, traceMsg);
            if (name_ner == null || !use_cache) {
                NerSchema.NerInput nerInput = new NerSchema.NerInput(name, new NerSchema.ExistingEntities(ad1,ad2,ad3));
                try {
                    name_ner = NerUtil.Ner(nerInput, Region.ID);
                } catch (Exception e) {
                    traceMsg.has_error = true;
                    traceMsg.addEvent("NER ERROR", "NER INPUT = " + nerInput);
                    traceMsg.addErrorCode("NER ERROR");
                    traceMsg.writeEvents();
                    return;
                }
                PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(name_ner), region, traceMsg);
            }
            poi_entities = name_ner.getResult().getEntities();
        }

        for (NerSchema.Entity entity : entities) {
            String type = entity.getType();
            String target_value = entity.getTarget_value();
            if (!components.containsKey(type + "_parsed"))
                components.put(type+"_parsed",target_value);
        }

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
        components.put("ner_result_json", name_ner == null   ? GsonUtil.BeanToJson(ner)  : GsonUtil.BeanToJson(ner) +"\n" + GsonUtil.BeanToJson(name_ner));
        collector.collect(Tuple3.of(inputMessage, components, traceMsg));
    }
}
