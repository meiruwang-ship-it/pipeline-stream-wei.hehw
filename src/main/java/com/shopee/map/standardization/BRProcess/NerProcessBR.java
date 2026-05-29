package com.shopee.map.standardization.BRProcess;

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

import static com.shopee.map.utils.AccessUtil.GoogleCrawler;
import org.apache.commons.lang3.StringUtils;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Map;

import static com.shopee.map.utils.AccessUtil.GoogleCrawler;
import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

public class NerProcessBR extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {

    private boolean use_cache = true;
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    public NerProcessBR(boolean use_cache) {
        this.use_cache = use_cache;
    }
    public NerProcessBR() {}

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

        String original_raw_address = raw_address;
        if (source.equals(GoogleCrawler) || source.equals(AccessUtil.Google) || source.equals(AccessUtil.User) || source.equals(AccessUtil.SpxDriver) || source.equals(AccessUtil.Waze)){
            String std_address_mapping_pfmt = components.getOrDefault("std_address_mapping_pfmt","");
            if (StringUtils.isNotBlank(std_address_mapping_pfmt)){
                traceMsg.addEvent("std_address_mapping_pfmt_not_blank", std_address_mapping_pfmt);
                raw_address = std_address_mapping_pfmt;
                traceMsg.addEvent("std_address_mapping_ner_use_pfmt", "original_raw_address: " + original_raw_address + ", std_address_mapping_pfmt: " + std_address_mapping_pfmt);
            } else {
                traceMsg.addEvent("std_address_mapping_pfmt_is_blank", std_address_mapping_pfmt);
            }
        }

        String ad1 = "",ad2 = "",ad3 = "";
        if (source.equals(AccessUtil.User) || source.equals(AccessUtil.SpxDriver)){
             ad1 = components.get("admin_division_1_ods");
             ad2 = components.get("admin_division_2_ods");
             ad3 = components.get("admin_division_3_ods");
        } else {
            ad1 = components.get("admin_division_1_rgc");
            ad2 = components.get("admin_division_2_rgc");
            ad3 = components.getOrDefault("admin_division_3_rgc","");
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
        traceMsg.addEvent("ner_cache_key", ner_cache_key);

        NerSchema.NewNerOutput ner = PPHbase.getNER(ner_cache_key,inputMessage.getRegion(), traceMsg);
        if (ner == null || !use_cache) {
            NerSchema.NerInput nerInput = new NerSchema.NerInput("BR",raw_address, new NerSchema.ExistingEntities(ad1,ad2,ad3));
            try {
                traceMsg.addEvent("do_ner", "");
                ner = NerUtil.Ner(nerInput, Region.BR);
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
        collector.collect(Tuple3.of(inputMessage, components, traceMsg));
    }
}