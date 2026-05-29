package com.shopee.map.standardization;

import com.shopee.map.schema.InfoSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.UnivasalOperator.GenerateFmt;
import com.shopee.map.utils.*;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.shopee.map.standardization.PPGoogle.nerKeys;
import static com.shopee.map.utils.AccessUtil.*;

/**
 * 向量生成器类
 * 用于处理POI数据的向量化，支持向量缓存和NER（命名实体识别）处理
 */
public class VectorGen extends RichFlatMapFunction<Tuple3<InputMessage, PPSchema, TraceMsg>, Tuple3<InputMessage, PPSchema, TraceMsg>> {

    static com.shopee.map.fusion.HbaseUtil hbase;
    // 是否启用向量生成功能
    public boolean enable_vector;
    // 按区域配置是否启用向量生成
    public HashMap<String, Boolean> enable_vector_region;

    /**
     * 构造函数
     * @param isTestEnv 是否为测试环境
     */
    public VectorGen(boolean isTestEnv) {
        StandardizationConfig config = StandardizationConfig.getInstance(isTestEnv);
        if (config == null) {
            this.enable_vector = false;
        } else {
            this.enable_vector = config.enable_vector;
            this.enable_vector_region = config.enable_vector_region;
        }
    }

//    @Override
//    public void open(Configuration parameters) throws Exception {
//        super.open(parameters);
////        default env is test
////        config = AggregateConfig.getInstance(this.isTestEnv);
//        hbase = new com.shopee.map.fusion.HbaseUtil("R7Lip323U7wy", true);
//
//    }
//
//    @Override
//    public void close() throws Exception {
//        super.close();
//        if (hbase != null) {
//            hbase.close();
//        }
//    }

    /**
     * 主要处理函数
     * 处理输入数据，生成向量并更新缓存
     */
    @Override
    public void flatMap(Tuple3<InputMessage, PPSchema, TraceMsg> input, Collector<Tuple3<InputMessage, PPSchema, TraceMsg>> collector) throws Exception {
        // 检查是否启用向量生成
        if (!this.enable_vector) {
//            NOT enable vector
            input.f2.addEvent("not_support_vector", "");
            collector.collect(Tuple3.of(input.f0, input.f1, input.f2));
            return;
        }

        InputMessage inputMessage = input.f0;
        PPSchema pp = input.f1;
        TraceMsg traceMsg = input.f2;
        
        // 检查当前区域是否支持向量生成
        boolean regionEnable = this.enable_vector_region.containsKey(pp.getRegion()) && this.enable_vector_region.get(pp.getRegion());
        if (!regionEnable) {
            traceMsg.addEvent("region_not_support_vector", pp.getRegion());
            collector.collect(Tuple3.of(input.f0, input.f1, input.f2));
            return;
        }

        input.f2.addEvent("region_support_vector", "");

        // 对fmt进行NER处理
        nerFmt(pp, traceMsg);

        String cacheVector = "";

        try {
            // 准备向量生成所需的输入数据
            List<String> addressList = AipVectorGen.prepareInputFromPP(pp, pp.getRegion(), traceMsg);
            String processedFmt = "", elementsString = "";
            processedFmt = addressList.get(0).toLowerCase();
            elementsString = addressList.get(1).toLowerCase();

            // 生成向量缓存键
            String vector_key = processedFmt + "_" + elementsString;

            traceMsg.addEvent("process_vector", pp.getPp_id());
            // 尝试从缓存中获取向量
            cacheVector = PPHbase.readFromVectorTable(vector_key,
                pp.getRegion(),
                traceMsg
                );
            traceMsg.addEvent("vector_cache_key", vector_key);
            
            // 如果缓存中没有向量，则从AIP服务获取
            if (cacheVector == null || cacheVector.isEmpty()) {
//            request vector from aip http aip
//            update cache
                traceMsg.addEvent("vector_cache_not_found", "");
                traceMsg.addEvent("prepare_vector", "processedFmt: " + processedFmt + ", elementsString: " + elementsString);
                List<Float> vector = AipVectorGen.getVector(
                        pp.getRegion(),
                        processedFmt,
                        elementsString,
                        traceMsg
                );
                cacheVector = GsonUtil.BeanToJson(vector);
                traceMsg.addEvent("aip_return_vector", cacheVector);
                // 更新向量缓存
                PPHbase.updateVector(vector_key, cacheVector, pp.getRegion(), traceMsg);
                traceMsg.addEvent("update_vector_cache", cacheVector);
            } else {
                traceMsg.addEvent("vector_cache_found", cacheVector);
            }
            
            // 将向量添加到POI数据中
            traceMsg.addEvent("add_vector_to_pp", cacheVector);
            pp.getExtra_info().put("pp_vector_list_json", cacheVector);

////            upsert milvus
//            List<Float> vector = GsonUtil.GsonToBean(cacheVector, List.class);
//            boolean upsertSucceed = MilvusUtil.upsert("ID", pp.getPp_id(), vector, "", traceMsg);
//            traceMsg.addEvent("milvus_upsert_result", "succeed? " + upsertSucceed);
//            Thread.sleep(1000);
//
////            search milvus
//            HashMap<String, String> recalledPoi = MilvusUtil.search("ID", vector, traceMsg);
//            traceMsg.addEvent("milvus_search_result", "" + recalledPoi);
        }
        catch (Exception e) {
            traceMsg.addEvent("vector_process_execption", CommonUtil.getStackTrace(e));
        }
        collector.collect(Tuple3.of(input.f0, input.f1, input.f2));
    }

    /**
     * 对格式化地址进行NER处理
     * @param pp POI数据
     * @param traceMsg 追踪消息
     */
    public void nerFmt(PPSchema pp, TraceMsg traceMsg) {
        String langCode = Region.getLangCode(pp.getRegion());
        String ner_cache_key = pp.getFormattedAddress(langCode);

        // 生成NER缓存键
        ner_cache_key = CommonUtil.sha256(ner_cache_key).substring(0,5) + "_" + ner_cache_key;
        NerSchema.NewNerOutput ner = PPHbase.getNER(ner_cache_key, pp.getRegion(), traceMsg);

        // 如果缓存中没有NER结果或是统计模式，则进行NER处理
        if (ner == null || pp.getCommon_info().getSource_name().equals(AccessUtil.Stat)) {
//            如果是跑覆盖率统计，也需要直接做ner，不使用cache
            NerSchema.NerInput nerInput = new NerSchema.NerInput(pp.getFormattedAddress(langCode), new NerSchema.ExistingEntities(pp.getAdmin1(), pp.GetAdmin2(), pp.getAdmin3()));
            try {
                traceMsg.addEvent("fmt_ner_input_json", GsonUtil.BeanToJson(nerInput));
                ner = NerUtil.Ner(nerInput, pp.getRegion());
                traceMsg.addEvent("fmt_ner_output_json", GsonUtil.BeanToJson(ner));
            } catch (Exception e) {
                traceMsg.addEvent("fmt_ner_exception", CommonUtil.getStackTrace(e));
                return;
            }
            
            // 非统计模式下更新NER缓存
            if (!pp.getCommon_info().getSource_name().equals(AccessUtil.Stat)) {
//                如果不是做覆盖度统计，才会进行缓存
                traceMsg.addEvent("put_fmt_ner_result_cache", GsonUtil.BeanToJson(ner));
                PPHbase.putNER(ner_cache_key, GsonUtil.BeanToJson(ner), pp.getRegion(), traceMsg);
            }
        } else {
            if (ner != null) {
                traceMsg.addEvent("get_fmt_ner_result_cache", GsonUtil.BeanToJson(ner));
            }
        }

        // 将NER结果添加到POI数据中
        String fmtNerJson = GsonUtil.BeanToJson(ner.getResult());
        pp.getExtra_info().put("fmt_ner_result_json", fmtNerJson);
    }



}
