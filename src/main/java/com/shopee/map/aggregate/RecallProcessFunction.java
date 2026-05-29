package com.shopee.map.aggregate;

import com.shopee.map.schema.*;
import com.shopee.map.standardization.NerSchema;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;

public class RecallProcessFunction extends RichFlatMapFunction<AggregateMessage, Tuple5<AggregateMessage, String, String, String, String>> {

    private static final Logger logger= LoggerFactory.getLogger(RecallProcessFunction.class);
    public AggregateConfig config;
    Boolean isTestEnv;
    boolean processESData;
    boolean processMilvusData;

    public RecallProcessFunction(Boolean isTestEnv, AggregateConfig conf, boolean processES, boolean processMilvus) {
        this.isTestEnv = isTestEnv;
        config = conf;
        this.processESData = processES;
        this.processMilvusData = processMilvus;
    }

    @Override
    public void flatMap(AggregateMessage aggregateMessage, Collector<Tuple5<AggregateMessage, String, String, String, String>> collector) {
        String region = aggregateMessage.region;
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        long startTime = Instant.now().toEpochMilli();
        ArrayList<String> result = new ArrayList<>();
        String ppJson = "{}";
        String esJson = "[]";
        result.add(ppJson);
        result.add(esJson);
        if (this.processMilvusData && !aggregateMessage.needRecallMilvus) {
            traceMsg.addEvent("skip_recall_process_for_milvus", "");
            collector.collect(new Tuple5<>(aggregateMessage, ppJson, esJson, "no_need_udf_region", "no_need_udf_region"));
            return;
        }
        try {
            if (!aggregateMessage.traceMessage.has_error) {
                switch (aggregateMessage.region) {
                    case Region.ID:
                        result = genIDPreparedJson(aggregateMessage);
                        break;
                    case Region.TH:
                        result = genTHPreparedJson(aggregateMessage);
                        break;
                    case Region.MY:
                        result = genMYPreparedJson(aggregateMessage);
                        break;
                    case Region.VN:
                        result = genVNPreparedJson(aggregateMessage);
                        break;
                    case Region.PH:
                    case Region.PH_RISK:
                        result = genPHPreparedJson(aggregateMessage);
                        break;
                    case Region.BR:
                        result = genBRPreparedJson(aggregateMessage);
                        break;
                    case Region.TW:
                        result = genTWPreparedJson(aggregateMessage);
                        break;
                    case Region.SG:
                        result = genSGPreparedJson(aggregateMessage);
                        break;
                }
            } else {
                traceMsg.message_type = "prepare_cal_similarity_skipped";
                traceMsg.message_content = "there are error, skip data process";
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            }
        } catch (Exception e) {
            traceMsg.has_error = true;
            traceMsg.message_type = "prepare_cal_similarity_exception";
            String ExceptionStackMsg = CommonUtil.getStackTrace(e);
            traceMsg.message_content = ExceptionStackMsg;
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            traceMsg.addErrorCode(AggregateConst.ECODE_RECALL_PROCESS_EXCEPTION);

            traceMsg.message_type = AggregateConst.ERROR_TYPE_SET_ERROR;
            traceMsg.message_content = this.getClass().toString();
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
        }
        ppJson = result.get(0);
        esJson = result.get(1);
        if (this.isTestEnv) {
            traceMsg.addEvent("data_to_udf_pp", ppJson);
            traceMsg.addEvent("data_to_udf_es", esJson);
        } else {
            traceMsg.addEvent("data_to_udf_pp", "" + ppJson.length());
            traceMsg.addEvent("data_to_udf_es", "" + esJson.length());
        }

        traceMsg.message_type = "data_to_udf_region";
        traceMsg.message_content = region;
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        traceMsg.recall_process_time = Instant.now().toEpochMilli() - startTime;
        traceMsg.call_udf_time = Instant.now().toEpochMilli();
        String region_to_udf = region;
        if (Region.PH_RISK.equals(aggregateMessage.region)) {
            region_to_udf = Region.PH;
        }
        if ("[]".equals(esJson)) {
//             es json is emtpy, no need to call udf
//            if not need call udf, can set region_to_udf to non exit region
            region = "non_exist_region";
        } else {
            traceMsg.addEvent("to_call_udf", "processESData: " + processESData + ", processMilvusData: " + processMilvusData);
        }

        collector.collect(new Tuple5<>(aggregateMessage, ppJson, esJson, region_to_udf, region));

    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
//        default env is test

//        config = AggregateConfig.getInstance(this.isTestEnv);
    }

    @Override
    public void close() throws Exception {
        super.close();
        logger.info("end success");
    }

    public ArrayList<String> genIDPreparedJson(AggregateMessage aggregateMessage) {
        ArrayList<String> result = new ArrayList<>();
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        String ppJson = "{}";
        String esJson = "[]";
        PPSchema pp = aggregateMessage.pp;
        if (pp == null || pp.getPp_id() == null || "".equals(pp.getPp_id())) {
            traceMsg.has_error = true;
        } else {
            List<IndexESSchema> esDatas = new ArrayList<>();
            if (this.processESData) {
                esDatas = aggregateMessage.esDatas;
                traceMsg.addEvent("gen_json_for_es", "size: " + aggregateMessage.esDatas.size());
            } else if (this.processMilvusData) {
                esDatas = aggregateMessage.vectorEsDatas;
                traceMsg.addEvent("gen_json_for_milvus", "size: " + aggregateMessage.vectorEsDatas.size());
            }
            String esDetail = GsonUtil.BeanToJson(esDatas);

            SimilarityRequestBodyID requestBodyID = new SimilarityRequestBodyID(pp, traceMsg.trace_id, false);
            ppJson = GsonUtil.BeanToJson(requestBodyID);


            ArrayList<SimilarityRequestBodyID> esBodys = new ArrayList<>();

            esJson = GsonUtil.BeanToJson(esBodys);

            if (esDatas.size() == 0) {
                traceMsg.addEvent("recalled_data_empty", "size: 0");
                traceMsg.addEvent("index_json_for_cal_similarity", esJson);
            } else {
                traceMsg.addEvent("recalled_data_not_empty", "size: " + esDatas.size());
//                traceMsg.addEvent("recalled_all_data_detail", esDetail);

                for (IndexESSchema d: esDatas) {
                    if (AccessUtil.ParentChild.equals(pp.getCommon_info().getSource_name())
                            && (AccessUtil.VipMining.equals(d.getInfo().getSource()) || AccessUtil.ParentChild.equals(d.getInfo().getSource()))
                    ) {
                        traceMsg.addEvent("parent_child_meet_vip_or_parent_child", d.getPlace_id());
                        continue;
                    }
                    SimilarityRequestBodyID b = new SimilarityRequestBodyID(d);
                    esBodys.add(b);
                }

                traceMsg.addEvent("prepared_es_to_cal_similarity", "size: " + esBodys.size());

                esJson = GsonUtil.BeanToJson(esBodys);
            }
        }
        result.add(ppJson);
        result.add(esJson);
        return result;
    }

    public ArrayList<String> genTHPreparedJson(AggregateMessage aggregateMessage) {
        ArrayList<String> result = new ArrayList<>();
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        String ppJson = "{}";
        String esJson = "[]";
        PPSchema pp = aggregateMessage.pp;
        if (pp == null || pp.getPp_id() == null || "".equals(pp.getPp_id())) {
            traceMsg.has_error = true;
        } else {
            List<IndexESSchema> esDatas = new ArrayList<>();
            if (this.processESData) {
                esDatas = aggregateMessage.esDatas;
                traceMsg.addEvent("gen_json_for_es", "size: " + aggregateMessage.esDatas.size());
            } else if (this.processMilvusData) {
                esDatas = aggregateMessage.vectorEsDatas;
                traceMsg.addEvent("gen_json_for_milvus", "size: " + aggregateMessage.vectorEsDatas.size());
                HashMap<String, String> fmts = new HashMap<>();
                if (!aggregateMessage.vectorEsDatas.isEmpty())
                    for (IndexESSchema esSchema: aggregateMessage.vectorEsDatas) {
                        fmts.put(esSchema.getPlace_id(), esSchema.getAddress().getFormatted_address());
                    }
                    traceMsg.addEvent("milvus_es_fmt_list", GsonUtil.BeanToJson(fmts));
            }
            String esDetail = GsonUtil.BeanToJson(esDatas);


            ppJson = GsonUtil.BeanToJson(new SimilarityRequestBodyTH(pp));

            ArrayList<SimilarityRequestBodyTH> esBodys = new ArrayList<>();

            esJson = GsonUtil.BeanToJson(esBodys);

            if (esDatas.size() == 0) {
                traceMsg.message_type = "recalled_es_data_empty";
                traceMsg.message_content = esDetail;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                traceMsg.message_type = "es_json_for_cal_similarity";
                traceMsg.message_content = esJson;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            } else {
//                traceMsg.message_type = "recalled_es_data_not_empty";
//                traceMsg.message_content = esDetail;
//                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                for (IndexESSchema d: esDatas) {
                    if (AccessUtil.ParentChild.equals(pp.getCommon_info().getSource_name())
                            && (AccessUtil.VipMining.equals(d.getInfo().getSource()) || AccessUtil.ParentChild.equals(d.getInfo().getSource()))
                    ) {
                        traceMsg.addEvent("parent_child_meet_vip_or_parent_child", d.getPlace_id());
                        continue;
                    }
                    SimilarityRequestBodyTH b = new SimilarityRequestBodyTH(d);
                    esBodys.add(b);
                }
                esJson = GsonUtil.BeanToJson(esBodys);

            }
        }
        result.add(ppJson);
        result.add(esJson);
        return result;
    }

    public ArrayList<String> genMYPreparedJson(AggregateMessage aggregateMessage) {
        ArrayList<String> result = new ArrayList<>();
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        String ppJson = "{}";
        String esJson = "[]";
//        result.add(ppJson);
//        result.add(esJson);
//        return result;
        PPSchema pp = aggregateMessage.pp;
        if (pp == null || pp.getPp_id() == null || "".equals(pp.getPp_id())) {
            traceMsg.has_error = true;
        } else {
            List<IndexESSchema> esDatas = new ArrayList<>();
            if (this.processESData) {
                esDatas = aggregateMessage.esDatas;
                traceMsg.addEvent("gen_json_for_es", "size: " + aggregateMessage.esDatas.size());
            } else if (this.processMilvusData) {
                esDatas = aggregateMessage.vectorEsDatas;
                traceMsg.addEvent("gen_json_for_milvus", "size: " + aggregateMessage.vectorEsDatas.size());
            }
            String esDetail = GsonUtil.BeanToJson(esDatas);


            ppJson = GsonUtil.BeanToJson(new SimilarityRequestBodyMY(pp));

            ArrayList<SimilarityRequestBodyMY> esBodys = new ArrayList<>();

            esJson = GsonUtil.BeanToJson(esBodys);

            if (esDatas.size() == 0) {
                traceMsg.message_type = "recalled_es_data_empty";
                traceMsg.message_content = esDetail;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                traceMsg.message_type = "es_json_for_cal_similarity";
                traceMsg.message_content = esJson;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            } else {
//                traceMsg.message_type = "recalled_es_data_not_empty";
//                traceMsg.message_content = esDetail;
//                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                for (IndexESSchema d: esDatas) {
                    if (AccessUtil.ParentChild.equals(pp.getCommon_info().getSource_name())
                            && (AccessUtil.VipMining.equals(d.getInfo().getSource()) || AccessUtil.ParentChild.equals(d.getInfo().getSource()))
                    ) {
                        traceMsg.addEvent("parent_child_meet_vip_or_parent_child", d.getPlace_id());
                        continue;
                    }
                    SimilarityRequestBodyMY b = new SimilarityRequestBodyMY(d);
                    esBodys.add(b);
                }
                esJson = GsonUtil.BeanToJson(esBodys);

            }
        }
        result.add(ppJson);
        result.add(esJson);
        return result;
    }

    public ArrayList<String> genVNPreparedJson(AggregateMessage aggregateMessage) {
        ArrayList<String> result = new ArrayList<>();
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        String ppJson = "{}";
        String esJson = "[]";
        PPSchema pp = aggregateMessage.pp;
        if (pp == null || pp.getPp_id() == null || "".equals(pp.getPp_id())) {
            traceMsg.has_error = true;
        } else {
            List<IndexESSchema> esDatas = new ArrayList<>();
            if (this.processESData) {
                esDatas = aggregateMessage.esDatas;
                traceMsg.addEvent("gen_json_for_es", "size: " + aggregateMessage.esDatas.size());
            } else if (this.processMilvusData) {
                esDatas = aggregateMessage.vectorEsDatas;
                traceMsg.addEvent("gen_json_for_milvus", "size: " + aggregateMessage.vectorEsDatas.size());
            }
            String esDetail = GsonUtil.BeanToJson(esDatas);


            ppJson = GsonUtil.BeanToJson(new SimilarityRequestBodyVN(pp));

            ArrayList<SimilarityRequestBodyVN> esBodys = new ArrayList<>();

            esJson = GsonUtil.BeanToJson(esBodys);

            if (esDatas.size() == 0) {
                traceMsg.message_type = "recalled_data_empty";
                traceMsg.message_content = esDetail;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                traceMsg.message_type = "recall_json_for_cal_similarity";
                traceMsg.message_content = esJson;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            } else {
//                traceMsg.message_type = "recalled_es_data_not_empty";
//                traceMsg.message_content = esDetail;
//                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                for (IndexESSchema d: esDatas) {
                    if (AccessUtil.ParentChild.equals(pp.getCommon_info().getSource_name())
                            && (AccessUtil.VipMining.equals(d.getInfo().getSource()) || AccessUtil.ParentChild.equals(d.getInfo().getSource()))
                    ) {
                        traceMsg.addEvent("parent_child_meet_vip_or_parent_child", d.getPlace_id());
                        continue;
                    }
                    SimilarityRequestBodyVN b = new SimilarityRequestBodyVN(d);
                    esBodys.add(b);
                }
                esJson = GsonUtil.BeanToJson(esBodys);

            }
        }
        result.add(ppJson);
        result.add(esJson);
        return result;
    }

    public ArrayList<String> genPHPreparedJson(AggregateMessage aggregateMessage) {
        ArrayList<String> result = new ArrayList<>();
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        String ppJson = "{}";
        String esJson = "[]";
//        if (aggregateMessage.region.equals(Region.PH)) {
//            traceMsg.addEvent("skip_json_for_udf", "region not use udf");
//            result.add(ppJson);
//            result.add(esJson);
//            return result;
//        }
        PPSchema pp = aggregateMessage.pp;
        if (pp == null || pp.getPp_id() == null || "".equals(pp.getPp_id())) {
            traceMsg.has_error = true;
        } else {
            List<IndexESSchema> esDatas = new ArrayList<>();
            if (this.processESData) {
                esDatas = aggregateMessage.esDatas;
                traceMsg.addEvent("gen_json_for_es", "size: " + aggregateMessage.esDatas.size());
            } else if (this.processMilvusData) {
                esDatas = aggregateMessage.vectorEsDatas;
                traceMsg.addEvent("gen_json_for_milvus", "size: " + aggregateMessage.vectorEsDatas.size());
                HashMap<String, String> fmts = new HashMap<>();
                if (!aggregateMessage.vectorEsDatas.isEmpty())
                    for (IndexESSchema esSchema: aggregateMessage.vectorEsDatas) {
                        fmts.put(esSchema.getPlace_id(), esSchema.getAddress().getFormatted_address());
                    }
                traceMsg.addEvent("milvus_es_fmt_list", GsonUtil.BeanToJson(fmts));
            }


            String esDetail = GsonUtil.BeanToJson(esDatas);


            ppJson = GsonUtil.BeanToJson(new SimilarityRequestBodyPH(pp, traceMsg));



            ArrayList<SimilarityRequestBodyPH> esBodys = new ArrayList<>();

            esJson = GsonUtil.BeanToJson(esBodys);

            if (esDatas.size() == 0) {
                traceMsg.message_type = "recalled_es_data_empty";
                traceMsg.message_content = esDetail;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                traceMsg.message_type = "es_json_for_cal_similarity";
                traceMsg.message_content = esJson;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            } else {
//                traceMsg.message_type = "recalled_es_data_not_empty";
//                traceMsg.message_content = esDetail;
//                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                for (IndexESSchema d: esDatas) {
                    if (AccessUtil.ParentChild.equals(pp.getCommon_info().getSource_name())
                            && (AccessUtil.VipMining.equals(d.getInfo().getSource()) || AccessUtil.ParentChild.equals(d.getInfo().getSource()))
                    ) {
                        traceMsg.addEvent("parent_child_meet_vip_or_parent_child", d.getPlace_id());
                        continue;
                    }
                    SimilarityRequestBodyPH b = new SimilarityRequestBodyPH(d, traceMsg);
                    esBodys.add(b);
                }
                esJson = GsonUtil.BeanToJson(esBodys);

            }
        }
        result.add(ppJson);
        result.add(esJson);
        return result;
    }


    public ArrayList<String> genBRPreparedJson(AggregateMessage aggregateMessage) {
        ArrayList<String> result = new ArrayList<>();
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        String ppJson = "{}";
        String esJson = "[]";
//        result.add(ppJson);
//        result.add(esJson);
//        return result;
        PPSchema pp = aggregateMessage.pp;
        if (pp == null || pp.getPp_id() == null || "".equals(pp.getPp_id())) {
            traceMsg.has_error = true;
        } else {
            List<IndexESSchema> esDatas = new ArrayList<>();
            if (this.processESData) {
                esDatas = aggregateMessage.esDatas;
                traceMsg.addEvent("gen_json_for_es", "size: " + aggregateMessage.esDatas.size());
            } else if (this.processMilvusData) {
                esDatas = aggregateMessage.vectorEsDatas;
                traceMsg.addEvent("gen_json_for_milvus", "size: " + aggregateMessage.vectorEsDatas.size());
            }
            String esDetail = GsonUtil.BeanToJson(esDatas);


            ppJson = GsonUtil.BeanToJson(new SimilarityRequestBodyBR(pp));

            ArrayList<SimilarityRequestBodyBR> esBodys = new ArrayList<>();

            esJson = GsonUtil.BeanToJson(esBodys);

            if (esDatas.size() == 0) {
                traceMsg.addEvent("recalled_es_data_empty_to_json", "");
            } else {
//                traceMsg.message_type = "recalled_es_data_not_empty";
//                traceMsg.message_content = esDetail;
//                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                for (IndexESSchema d: esDatas) {
                    if (AccessUtil.ParentChild.equals(pp.getCommon_info().getSource_name())
                            && (AccessUtil.VipMining.equals(d.getInfo().getSource()) || AccessUtil.ParentChild.equals(d.getInfo().getSource()))
                    ) {
                        traceMsg.addEvent("parent_child_meet_vip_or_parent_child", d.getPlace_id());
                        continue;
                    }
                    SimilarityRequestBodyBR b = new SimilarityRequestBodyBR(d);
                    esBodys.add(b);
                }
                esJson = GsonUtil.BeanToJson(esBodys);

            }
        }
        result.add(ppJson);
        result.add(esJson);
        return result;
    }

    public ArrayList<String> genTWPreparedJson(AggregateMessage aggregateMessage) {
        ArrayList<String> result = new ArrayList<>();
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        traceMsg.addEvent("tw_not_support_algo_udf", "");
        String ppJson = "{}";
        String esJson = "[]";
        result.add(ppJson);
        result.add(esJson);
        return result;
    }

    public ArrayList<String> genSGPreparedJson(AggregateMessage aggregateMessage) {
        ArrayList<String> result = new ArrayList<>();
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        traceMsg.addEvent("sg_not_support_algo_udf", "");
        String ppJson = "{}";
        String esJson = "[]";
        result.add(ppJson);
        result.add(esJson);
        return result;
    }


}


class SimilarityRequestBodyID {

    public String index_id;
    public String block;
    public String house_number;
    public String rw;
    public String rt;
    public String jalan_name;
    public String jalan_number;
    public String gang_number;
    public String gang_name;
    public String admin_division_1;
    public String admin_division_2;
    public String admin_division_3;
    public String admin_division_4;
    public String admin_division_5;
    public String zipcode;
    public String county;
    public String partial_formatted_address;
    public String formatted_address;
    public String poi_name;
    public String phone;
    public String lng;
    public String lat;
    public String extra_info;
    public String trace_id;
    public Boolean enable_trace;


    public SimilarityRequestBodyID(PPSchema pp, String trace_id, Boolean enable_trace) {
        this.index_id = pp.getPp_id();
        this.county = pp.GetCountry();
        this.admin_division_1 = pp.GetAdmin1();
        this.admin_division_2 = pp.GetAdmin2();
        this.admin_division_3 = pp.GetAdmin3();
        this.admin_division_4 = pp.GetAdmin4();
        this.admin_division_5 = pp.GetAdmin5();
        this.zipcode = pp.GetZipcode();
        this.rt = pp.GetRT();
        this.rw = pp.GetRW();
        this.jalan_name = pp.GetJalanName();
        this.jalan_number = pp.GetJalanNum();
        this.gang_name = pp.GetGangName();
        this.gang_number = pp.GetGangNum();
        this.partial_formatted_address = pp.GetPartialFormattedAddress();
        this.formatted_address = pp.GetFormattedAddress();
        this.poi_name = pp.GetPoiName(Region.ID);
        this.block = pp.GetBlock();
        this.house_number = pp.GetHouseNum();
        this.phone = "";
        this.lng = pp.getLng();
        this.lat = pp.getLat();
        this.adjustBody();
        this.trace_id = trace_id;
        this.enable_trace = enable_trace;
    }

    public SimilarityRequestBodyID(IndexSchema index) {
        String langcode = Region.getLangCode(index.getRegion());
        this.index_id = index.getIndex_id();
        this.county = index.getAdmin_info().getAdmin_division().getRegion();
        this.admin_division_1 = index.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        this.admin_division_2 = index.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        this.admin_division_3 = index.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        this.admin_division_4 = index.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        this.admin_division_5 = index.getAdmin_info().getAdmin_division().getAdmin_division_5().getValue();
        this.zipcode = index.getAdmin_info().getZipcode().get(0);
        this.rt = index.getAddress_info().getAddress_component().getArea_info().get("area_2").get(langcode).getValue();
        this.rw = index.getAddress_info().getAddress_component().getArea_info().get("area_1").get(langcode).getValue();
        this.jalan_name = index.getAddress_info().getAddress_component().getStreet_info().get("street_1").get(langcode).getStreet_name();
        this.jalan_number = index.getAddress_info().getAddress_component().getStreet_info().get("street_1").get(langcode).getStreet_number();
        this.gang_name = index.getAddress_info().getAddress_component().getStreet_info().get("street_2").get(langcode).getStreet_name();
        this.gang_number = index.getAddress_info().getAddress_component().getStreet_info().get("street_2").get(langcode).getStreet_number();
        this.partial_formatted_address = index.getAddress_info().getPartial_formatted_address().get(langcode);
        this.formatted_address = index.getAddress_info().getFormatted_address().get(langcode);
        this.poi_name = index.getPoi_info().getName_info().getName().get(langcode);
        this.block = index.getAddress_info().getAddress_component().getArea_info().get("area_3").get(langcode).getValue();
        this.house_number = index.getAddress_info().getAddress_component().getHouse_number();
        this.phone = "";
        this.lng = index.getLocation_info().getCenter().getLon() + "";
        this.lat = index.getLocation_info().getCenter().getLat() + "";
        this.adjustBody();
    }

    public SimilarityRequestBodyID(IndexESSchema esData) {
        this.index_id = esData.getPlace_id();
        this.county = "ID";
        this.admin_division_1 = esData.GetAdmin1();
        this.admin_division_2 = esData.GetAdmin2();
        this.admin_division_3 = esData.GetAdmin3();
        this.admin_division_4 = esData.GetAdmin4();
        this.admin_division_5 = esData.GetAdmin5();
        this.zipcode = esData.GetZipcode();
        this.rt = esData.GetRT();
        this.rw = esData.GetRW();
        this.jalan_name = esData.GetJalanName();
        this.jalan_number = esData.GetJalanNum();
        this.gang_name = esData.GetGangName();
        this.gang_number = esData.GetGangNum();
        this.partial_formatted_address = esData.GetPartialFormattedAddress();
        this.formatted_address = esData.GetFormattedAddress();
        this.poi_name = esData.GetPoiName();
        this.block = esData.GetBock();
        this.house_number = esData.GetHouseNumber();
        this.phone = "";
        this.lng = esData.GetLng();
        this.lat = esData.GetLat();
        this.adjustBody();
    }


    public void adjustBody() {
        if (this.index_id == null) {
            this.index_id = "";
        }
        if (this.block == null) {
            this.block = "";
        }
        if (this.house_number == null) {
            this.house_number = "";
        }
        if (this.rw == null) {
            this.rw = "";
        }
        if (this.rt == null) {
            this.rt = "";
        }
        if (this.jalan_name == null) {
            this.jalan_name = "";
        }
        if (this.jalan_number == null) {
            this.jalan_number = "";
        }
        if (this.gang_number == null) {
            this.gang_number = "";
        }
        if (this.gang_name == null) {
            this.gang_name = "";
        }
        if (this.zipcode == null) {
            this.zipcode = "";
        }
        if (this.county == null) {
            this.county = "";
        }
        if (this.partial_formatted_address == null) {
            this.partial_formatted_address = "";
        }
        if (this.formatted_address == null) {
            this.formatted_address = "";
        }
        if (this.poi_name == null) {
            this.poi_name = "";
        }

        if (this.admin_division_1 == null) {
            this.admin_division_1 = "";
        }
        if (this.admin_division_2 == null) {
            this.admin_division_2 = "";
        }
        if (this.admin_division_3 == null) {
            this.admin_division_3 = "";
        }
        if (this.admin_division_4 == null) {
            this.admin_division_4 = "";
        }
        if (this.admin_division_5 == null) {
            this.admin_division_5 = "";
        }
        if (this.phone == null) {
            this.phone = "";
        }
        if (this.lng == null) {
            this.lng = "";
        }
        if (this.lat == null) {
            this.lat = "";
        }
        if (this.extra_info == null) {
            this.extra_info = "";
        }
    }
}

class SimilarityRequestBodyTH {

    public String index_id;
    public String source; // 主要用作问题定位，算法包不需要该字段
    public String admin_division_1;
    public String admin_division_2;
    public String admin_division_3;
    public String road_name;
    public String road_number;
    public String soi_name;
    public String soi_number;
    public String yaek;
    public String trok;
    public String village_name;
    public String village_number;
    public String house_number;
    public String building_number;
    public String floor_number;
    public String room_number;
    public String poi_name;
    public String phone;
    public String lng;
    public String lat;
    public String extra_info;
    public String formatted_address;
    public Object ner_result_dict;


    public SimilarityRequestBodyTH(PPSchema pp) {
        String lang_code = "th";
        this.index_id = pp.getPp_id();
        this.source = pp.getCommon_info().getSource_name();
        this.admin_division_1 = pp.GetAdmin1();
        this.admin_division_2 = pp.GetAdmin2();
        this.admin_division_3 = pp.GetAdmin3();
        this.road_name = pp.getStreetName("street_1", lang_code);
        this.road_number = pp.getStreetNumber("street_1", lang_code);
        this.soi_name = pp.getStreetName("street_2", lang_code);
        this.soi_number = pp.getStreetNumber("street_2", lang_code);
        this.yaek = pp.getStreetValue("street_3", lang_code);
        this.trok = pp.getStreetValue("street_4", lang_code);
        this.village_name = pp.getArea("area_1", lang_code);
        this.village_number = pp.getAreaNumber("area_1", lang_code);
        this.house_number = pp.GetHouseNum();
        this.building_number = pp.GetBuildingNumber();
        this.floor_number = pp.GetTHFloorNumber();
        this.room_number = pp.GetTHRoomNumber();
        this.poi_name = pp.GetPoiName(Region.TH);
        this.phone = "";
        this.lng = pp.getLng();
        this.lat = pp.getLat();
        this.extra_info = "";
        if (AccessUtil.Here.equals(pp.getCommon_info().getSource_name())){
            this.ner_result_dict = Collections.emptyMap();
        } else {
            this.ner_result_dict = CommonUtil.jsonToObject(pp.getExtra_info().get("ner_result_json"));
        }
        this.formatted_address = pp.getFormattedAddress(lang_code);
        this.adjustBody();
    }

    public SimilarityRequestBodyTH(IndexESSchema esData) {
        this.index_id = esData.getPlace_id();
        this.source = esData.getInfo().getSource();
        this.admin_division_1 = esData.GetAdmin1();
        this.admin_division_2 = esData.GetAdmin2();
        this.admin_division_3 = esData.GetAdmin3();
        this.road_name = esData.GetRoadName();
        this.road_number = esData.GetRoadNumber();
        this.soi_name = esData.GetSoiName();
        this.soi_number = esData.GetSoiNumber();
        this.yaek = esData.GetYaek();
        this.trok = esData.GetTrok();
        this.village_name = esData.GetVillageName();
        this.village_number = esData.GetVillageNumber();
        this.house_number = esData.GetHouseNumber();
        this.building_number = esData.GetBuildingNumber();
        this.floor_number = esData.GetFloorNumber();
        this.room_number = esData.GetRoomNumber();
        this.poi_name = esData.GetPoiName();
        this.phone = "";
        this.lng = esData.GetLng();
        this.lat = esData.GetLat();
        this.extra_info = "";
        if (AccessUtil.Here.equals(esData.getInfo().getSource())){
            this.ner_result_dict = Collections.emptyMap();
        } else {
            this.ner_result_dict = CommonUtil.jsonToObject(esData.getAddress().getNer_result_json());
        }

        this.formatted_address = esData.getAddress().getFormatted_address();
        this.adjustBody();
    }

    public void adjustBody() {
        if (this.index_id == null) {
            this.index_id = "";
        }
        if (this.admin_division_1 == null) {
            this.admin_division_1 = "";
        }
        if (this.admin_division_2 == null) {
            this.admin_division_2 = "";
        }
        if (this.admin_division_3 == null) {
            this.admin_division_3 = "";
        }
        if (this.road_name == null) {
            this.road_name = "";
        }
        if (this.road_number == null) {
            this.road_number = "";
        }
        if (this.soi_name == null) {
            this.soi_name = "";
        }
        if (this.soi_number == null) {
            this.soi_number = "";
        }

        if (this.yaek == null) {
            this.yaek = "";
        }

        if (this.trok == null) {
            this.trok = "";
        }
        if (this.village_name == null) {
            this.village_name = "";
        }
        if (this.village_number == null) {
            this.village_number = "";
        }
        if (this.house_number == null) {
            this.house_number = "";
        }
        if (this.building_number == null) {
            this.building_number = "";
        }
        if (this.floor_number == null) {
            this.floor_number = "";
        }
        if (this.room_number == null) {
            this.room_number = "";
        }
        if (this.poi_name == null) {
            this.poi_name = "";
        }
        if (this.phone == null) {
            this.phone = "";
        }
        if (this.lng == null) {
            this.lng = "";
        }
        if (this.lat == null) {
            this.lat = "";
        }
        if (this.extra_info == null) {
            this.extra_info = "";
        }
        if(this.ner_result_dict == null || this.ner_result_dict == "") {
            this.ner_result_dict = Collections.emptyMap();
        }
    }
}

class SimilarityRequestBodyVN {

    public String index_id;
    public String source; // 主要用作问题定位，算法包不需要该字段
    public String admin_division_1;
    public String admin_division_2;
    public String admin_division_3;
    public String neighborhood;
    public String street;
    public String street_name;
    public String street_number;
    public String alley;
    public String group;
    public String lot;
    public String block;
    public String poi_name;
    public String house_number;
    public String building_number;
    public String floor_number;
    public String room_number;
    public String formatted_address;
    public String phone;
    public String lng;
    public String lat;
    public String extra_info;
    public Object ner_result_dict;


    public SimilarityRequestBodyVN(PPSchema pp) {
        String lang_code = Region.getLangCode(Region.VN);
        this.index_id = pp.getPp_id();
        this.source = pp.getCommon_info().getSource_name();
        this.admin_division_1 = pp.GetAdmin1();
        this.admin_division_2 = pp.GetAdmin2();
        this.admin_division_3 = pp.GetAdmin3();
        this.neighborhood = pp.getArea("area_1", lang_code);
        this.street = pp.getStreetValue("street_1", lang_code);
        this.street_name = pp.getStreetName("street_1", lang_code);
        this.street_number = pp.getStreetNumber("street_1", lang_code);
        this.alley = pp.getStreetValue("street_2", lang_code);
        this.group = pp.getArea("area_2", lang_code);
        this.lot = pp.getArea("area_3", lang_code);
        this.block = pp.getArea("area_4", lang_code);
        this.poi_name = pp.GetPoiName(Region.VN);
        this.house_number = pp.GetHouseNum();
        this.building_number = pp.GetBuildingNumber();
        this.floor_number = pp.getFloorNumber();
        this.room_number = pp.getRoomNumber();
        this.formatted_address = pp.getFormattedAddress(lang_code);
        this.phone = "";
        this.lng = pp.getLng();
        this.lat = pp.getLat();
        HashMap<String, String >tmp_extra = new HashMap<String, String>();
        tmp_extra.putAll(pp.getExtra_info());
        tmp_extra.remove("ner_result_json");
        tmp_extra.put("source", this.source);
        this.extra_info = GsonUtil.BeanToJson(tmp_extra);
        this.ner_result_dict = CommonUtil.jsonToObject(pp.getExtra_info().get("ner_result_json"));
        this.adjustBody();
    }

    public SimilarityRequestBodyVN(IndexESSchema esData) {
        this.index_id = esData.getPlace_id();
        this.source = esData.getInfo().getSource();
        this.admin_division_1 = esData.GetAdmin1();
        this.admin_division_2 = esData.GetAdmin2();
        this.admin_division_3 = esData.GetAdmin3();
        this.neighborhood = esData.getAddress().getNeighborhood();
        this.street = esData.getAddress().getStreet();
        this.street_name = esData.getAddress().getStreet_name();
        this.street_number = esData.getAddress().getStreet_number();
        this.alley = esData.getAddress().getAlley();
        this.group = esData.getAddress().getGroup();
        this.lot = esData.getAddress().getLot();
        this.block = esData.getAddress().getBlock();
        this.poi_name = esData.getAddress().getPoi_name();
        this.house_number = esData.getAddress().getHouse_number();
        this.building_number = esData.getAddress().getBuilding_number();
        this.floor_number = esData.getAddress().getFloor_number();
        this.room_number = esData.getAddress().getRoom_number();
        this.formatted_address = esData.getAddress().getFormatted_address();
        this.phone = "";
        this.lng = "" + esData.getLocation().getLon();
        this.lat = "" + esData.getLocation().getLat();

        HashMap<String, String >tmp_extra = new HashMap<String, String>();
        try {
            tmp_extra = GsonUtil.GsonToBean(esData.getAddress().getExtra_info(), HashMap.class);
            tmp_extra.remove("ner_result_json");
            tmp_extra.put("source", this.source);
            this.extra_info = GsonUtil.BeanToJson(tmp_extra);
        } catch (Exception e) {
            this.extra_info = "{}";
        }
        this.ner_result_dict = CommonUtil.jsonToObject(esData.getAddress().getNer_result_json());

        this.adjustBody();
    }

    public void adjustBody() {
        if (this.index_id == null) {
            this.index_id = "";
        }
        if (this.admin_division_1 == null) {
            this.admin_division_1 = "";
        }
        if (this.admin_division_2 == null) {
            this.admin_division_2 = "";
        }
        if (this.admin_division_3 == null) {
            this.admin_division_3 = "";
        }
        if (this.neighborhood == null) {
            this.neighborhood = "";
        }
        if (this.street == null) {
            this.street = "";
        }
        if (this.alley == null) {
            this.alley = "";
        }
        if (this.group == null) {
            this.group = "";
        }
        if (this.lot == null) {
            this.lot = "";
        }
        if (this.block == null) {
            this.block = "";
        }
        if (this.poi_name == null) {
            this.poi_name = "";
        }
        if (this.house_number == null) {
            this.house_number = "";
        }
        if (this.building_number == null) {
            this.building_number = "";
        }
        if (this.floor_number == null) {
            this.floor_number = "";
        }
        if (this.room_number == null) {
            this.room_number = "";
        }
        if (this.phone == null) {
            this.phone = "";
        }
        if (this.formatted_address == null) {
            this.formatted_address = "";
        }
        if (this.lng == null) {
            this.lng = "";
        }
        if (this.lat == null) {
            this.lat = "";
        }
        if (this.extra_info == null) {
            this.extra_info = "";
        }
        if(this.ner_result_dict == null || this.ner_result_dict == "") {
            this.ner_result_dict = Collections.emptyMap();
        }
    }
}

class SimilarityRequestBodyPH {

    public String index_id;
    public String source; // 主要用作问题定位，算法包不需要该字段
    public String admin_division_1;
    public String admin_division_2;
    public String admin_division_3;
    public String admin_division_4;
    public String sub_district;
    public String purok_sitio;
    public String zone_phase;
    public String street;
    public String block;
    public String poi_name;
    public String building_number;
    public String floor_number;
    public String room_number;
    public String formatted_address;
    public String phone;
    public String lng;
    public String lat;
    public String extra_info;
    public Object ner_result_dict;


    public SimilarityRequestBodyPH(PPSchema pp, TraceMsg traceMsg) {
        String lang_code = Region.getLangCode(Region.PH);
        this.index_id = pp.getPp_id();
        this.source = pp.getCommon_info().getSource_name();
        this.admin_division_1 = pp.GetAdmin1();
        this.admin_division_2 = pp.GetAdmin2();
        this.admin_division_3 = pp.GetAdmin3();
        this.admin_division_4 = pp.GetAdmin4();
        this.sub_district = pp.getArea("area_1", lang_code);
        this.purok_sitio = pp.getArea("area_2", lang_code);
        this.zone_phase = pp.getArea("area_3", lang_code);
        this.street = pp.getStreetValue("street_1", lang_code);
        this.block = pp.getArea("area_4", lang_code);
        this.poi_name = pp.GetPoiName(Region.PH);
        this.building_number = pp.getHouseNumber();
        this.floor_number = pp.getFloorNumber();
        this.room_number = pp.getRoomNumber();
        this.formatted_address = pp.getFormattedAddress(lang_code);
        this.phone = "";
        this.lng = pp.getLng();
        this.lat = pp.getLat();
        this.extra_info = GsonUtil.BeanToJson(makeExtraInfo(pp, traceMsg));
        this.ner_result_dict = "";
        this.adjustBody();
    }

    public SimilarityRequestBodyPH(IndexESSchema esData, TraceMsg traceMsg) {
        this.index_id = esData.getPlace_id();
        this.source = esData.getInfo().getSource();
        this.admin_division_1 = esData.GetAdmin1();
        this.admin_division_2 = esData.GetAdmin2();
        this.admin_division_3 = esData.GetAdmin3();
        this.admin_division_4 = esData.GetAdmin4();
        this.sub_district = esData.getAddress().getSub_district();
        this.purok_sitio = esData.getAddress().getPurok_sitio();
        this.zone_phase = esData.getAddress().getZone_phase();
        this.street = esData.getAddress().getStreet();
        this.block = esData.getAddress().getBlock();
        this.poi_name = esData.getAddress().getPoi_name();
        this.building_number = esData.getAddress().getBuilding_number();
        this.floor_number = esData.getAddress().getFloor_number();
        this.room_number = esData.getAddress().getRoom_number();
        this.formatted_address = esData.getAddress().getFormatted_address();
        this.phone = "";
        this.lng = "" + esData.getLocation().getLon();
        this.lat = "" + esData.getLocation().getLat();

        this.extra_info = GsonUtil.BeanToJson(makeExtraInfo(esData, traceMsg));
        this.ner_result_dict = "";

        this.adjustBody();
    }

    public Map<String, String> makeExtraInfo(IndexESSchema esData, TraceMsg traceMsg) {
        try {
            String describe = "";
            Map<String, String> extra_info = GsonUtil.GsonToBean(esData.getAddress().getExtra_info(), Map.class);
            if (extra_info.containsKey("is_desc") && extra_info.containsKey("desc_detail")) {
                traceMsg.addEvent("es_has_desc_yes", "");
                return extra_info;
            } else {
                traceMsg.addEvent("es_has_desc_no", "");
                extra_info.put("is_desc", "" + false);
                extra_info.put("desc_detail", "");
                return extra_info;
            }
        } catch (Exception e) {
            Map<String, String> extra_info = new HashMap<String, String>();
            traceMsg.addEvent("es_has_desc_exception", CommonUtil.getStackTrace(e));
            extra_info.put("is_desc", "" + false);
            extra_info.put("desc_detail", "");
            return extra_info;
        }
    }

    public Map<String, String> makeExtraInfo(PPSchema pp, TraceMsg traceMsg) {
        try {
            Map<String, String> extra_info = pp.getExtra_info();
            if (extra_info.containsKey("is_desc") && extra_info.containsKey("desc_detail")) {
                return extra_info;
            }else {
                extra_info.put("is_desc", "" + false);
                extra_info.put("desc_detail", "");
            }
            return extra_info;
        } catch (Exception e) {
            Map<String, String> extra_info = new HashMap<String, String>();
            traceMsg.addEvent("pp_is_desc_exception", CommonUtil.getStackTrace(e));
            extra_info.put("is_desc", "" + false);
            extra_info.put("desc_detail", "");
            return extra_info;
        }
    }

    public void adjustBody() {
        if (this.index_id == null) {
            this.index_id = "";
        }
        if (this.admin_division_1 == null) {
            this.admin_division_1 = "";
        }
        if (this.admin_division_2 == null) {
            this.admin_division_2 = "";
        }
        if (this.admin_division_3 == null) {
            this.admin_division_3 = "";
        }
        if (this.admin_division_4 == null) {
            this.admin_division_4 = "";
        }
        if (this.sub_district == null) {
            this.sub_district = "";
        }
        if (this.purok_sitio == null) {
            this.purok_sitio = "";
        }
        if (this.zone_phase == null) {
            this.zone_phase = "";
        }

        if (this.street == null) {
            this.street = "";
        }
        if (this.block == null) {
            this.block = "";
        }
        if (this.poi_name == null) {
            this.poi_name = "";
        }
        if (this.building_number == null) {
            this.building_number = "";
        }
        if (this.floor_number == null) {
            this.floor_number = "";
        }
        if (this.room_number == null) {
            this.room_number = "";
        }
        if (this.phone == null) {
            this.phone = "";
        }
        if (this.formatted_address == null) {
            this.formatted_address = "";
        }
        if (this.lng == null) {
            this.lng = "";
        }
        if (this.lat == null) {
            this.lat = "";
        }
        if (this.extra_info == null) {
            this.extra_info = "";
        }
        if(this.ner_result_dict == null || this.ner_result_dict == "") {
            this.ner_result_dict = Collections.emptyMap();
        }
    }

    public static void main(String[] args) {
//        String jsonstr = "{\"pp_id\":\"5eMYoDGAwzI6DZKOWK\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"ok\\\",\\\"host\\\":\\\"address-ner-my-6025100002-576b594fbc-qcqth\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"selangor\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"ulu Langat\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"ampang\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"block\\\",\\\"target_value\\\":\\\"block G\\\",\\\"original_value\\\":\\\"blok G\\\",\\\"confidence\\\":0.99,\\\"start\\\":0,\\\"end\\\":2,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"jalan\\\",\\\"target_value\\\":\\\"jalan Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"original_value\\\":\\\"jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"confidence\\\":0.93,\\\"start\\\":6,\\\"end\\\":16,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"jalan_name\\\",\\\"target_value\\\":\\\"jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"original_value\\\":\\\"jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"confidence\\\":0.93,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"\\\"}}\",\"ods_id\":\"ba7bb_0c96968f1429e0f94dc2dcf4cbf97b8b4455b6658e3fd104f03fdd056dc8384e\"},\"common_info\":{\"confidence\":18,\"copyright\":true,\"source_name\":\"user\",\"source_version\":\"20230720-1431\"},\"poi_info\":{\"name_info\":{\"name\":{\"ms\":\"poi\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"ms\":\"Block G, Jalan Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di, Pandan Indah, 55100, Ampang, Ulu Langat, Selangor, Malaysia\"},\"partial_formatted_address\":{\"ms\":\"Block G, Jalan Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"ms\":{\"value\":\"area1\",\"lang_code\":\"ms\",\"area_number\":\"\",\"tag\":\"block\"}}},\"street_info\":{\"street_1\":{\"ms\":{\"street_name\":\"Jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\",\"lang_code\":\"ms\",\"street_number\":\"\",\"tag\":\"jalan\",\"value\":\"street1\"}},\"street_2\":{\"ms\":{\"street_name\":\"\",\"lang_code\":\"ms\",\"street_number\":\"\",\"tag\":\"lorong\",\"value\":\"street2\"}}},\"building_number\":\"building_number\",\"house_number\":\"house_number\",\"floor_number\":\"\",\"room_number\":\"room_number\",\"others\":{}},\"raw_address\":[{\"value\":\"Blok G Indah Cempaka Apartment, Jln Pandan Indah 6/1 (Tangga kedua. Tolong sangkut di grill saje TQ)\",\"lang_code\":\"ms\"}]},\"admin_info\":{\"zipcode\":[\"zipcode\"],\"admin_division\":{\"region\":\"MY\",\"admin_division_1\":{\"value\":\"ad1\"},\"admin_division_2\":{\"value\":\"ad2\"},\"admin_division_3\":{\"value\":\"ad3\"},\"admin_division_4\":{\"value\":\"ad4\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":18,\"lat\":3.1354310999999546,\"lon\":101.74847120000001},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"d84039f9-f659-48c6-b278-4ec1261a319a\"],\"health_check\":[],\"ctime\":1689835729311,\"mtime\":1689835729311,\"message_type\":\"new_poi\",\"version\":\"20230720-1431\"}}";
        String jsonstr = "{\"pp_id\":\"5eMYoDGAwzI6DZKOWK\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"ok\\\",\\\"host\\\":\\\"address-ner-my-6025100002-576b594fbc-qcqth\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"selangor\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"ulu Langat\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"ampang\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"block\\\",\\\"target_value\\\":\\\"block G\\\",\\\"original_value\\\":\\\"blok G\\\",\\\"confidence\\\":0.99,\\\"start\\\":0,\\\"end\\\":2,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"jalan\\\",\\\"target_value\\\":\\\"jalan Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"original_value\\\":\\\"jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"confidence\\\":0.93,\\\"start\\\":6,\\\"end\\\":16,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"jalan_name\\\",\\\"target_value\\\":\\\"jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"original_value\\\":\\\"jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"confidence\\\":0.93,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"\\\"}}\",\"ods_id\":\"ba7bb_0c96968f1429e0f94dc2dcf4cbf97b8b4455b6658e3fd104f03fdd056dc8384e\"},\"common_info\":{\"confidence\":18,\"copyright\":true,\"source_name\":\"user\",\"source_version\":\"20230720-1431\"},\"poi_info\":{\"name_info\":{\"name\":{\"ms\":\"poi\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"ms\":\"Block G, Jalan Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di, Pandan Indah, 55100, Ampang, Ulu Langat, Selangor, Malaysia\"},\"partial_formatted_address\":{\"ms\":\"Block G, Jalan Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"ms\":{\"value\":\"area1\",\"lang_code\":\"ms\",\"area_number\":\"\",\"tag\":\"block\"}}},\"street_info\":{\"street_1\":{\"ms\":{\"street_name\":\"Jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\",\"lang_code\":\"ms\",\"street_number\":\"\",\"tag\":\"jalan\",\"value\":\"street1\"}},\"street_2\":{\"ms\":{\"street_name\":\"\",\"lang_code\":\"ms\",\"street_number\":\"\",\"tag\":\"lorong\",\"value\":\"street2\"}}},\"building_number\":\"building_number\",\"house_number\":\"house_number\",\"floor_number\":\"\",\"room_number\":\"room_number\",\"others\":{}},\"raw_address\":[{\"value\":\"Blok G Indah Cempaka Apartment, Jln Pandan Indah 6/1 (Tangga kedua. Tolong sangkut di grill saje TQ)\",\"lang_code\":\"ms\"}]},\"admin_info\":{\"zipcode\":[\"zipcode\"],\"admin_division\":{\"region\":\"MY\",\"admin_division_1\":{\"value\":\"ad1\"},\"admin_division_2\":{\"value\":\"ad2\"},\"admin_division_3\":{\"value\":\"ad3\"},\"admin_division_4\":{\"value\":\"ad4\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":18,\"lat\":3.1354310999999546,\"lon\":101.74847120000001},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"d84039f9-f659-48c6-b278-4ec1261a319a\"],\"health_check\":[],\"ctime\":1689835729311,\"mtime\":1689835729311,\"message_type\":\"new_poi\",\"version\":\"20230720-1431\"}}";
//        jsonstr = "{\"pp_id\":\"2cPHGm9276F7rB1oL4\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"raw_addr_admin\":\"jm#15 mallare st lot 7 blk 25@ORANGEddnddndndndnffdjwh Benguet North Luzon\",\"admin_division_1\":\"North Luzon\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-un-20660800005-676cb986f9-zxktp\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"north luzon\\\",\\\"original_value\\\":\\\"North Luzon\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"benguet\\\",\\\"original_value\\\":\\\"Benguet\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"baguio city\\\",\\\"original_value\\\":\\\"Baguio City\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"middle quezon hill subdivision(quezon hill middle)\\\",\\\"original_value\\\":\\\"Middle Quezon Hill Subdivision(Quezon Hill Middle)\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"zipcode\\\",\\\"target_value\\\":\\\"1773\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"block\\\",\\\"target_value\\\":\\\"Block 25\\\",\\\"original_value\\\":\\\"block 25\\\",\\\"confidence\\\":0.98143,\\\"start\\\":5,\\\"end\\\":7,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"describe\\\",\\\"target_value\\\":\\\"orangeddnddndndndnffdjwh\\\",\\\"original_value\\\":\\\"orangeddnddndndndnffdjwh\\\",\\\"confidence\\\":0.84386,\\\"start\\\":7,\\\"end\\\":8,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"building\\\",\\\"target_value\\\":\\\"Lot 7\\\",\\\"original_value\\\":\\\"lot 7\\\",\\\"confidence\\\":0.9841,\\\"start\\\":3,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"building\\\",\\\"target_value\\\":\\\"jm#15\\\",\\\"original_value\\\":\\\"jm#15\\\",\\\"confidence\\\":0.64875,\\\"start\\\":0,\\\"end\\\":1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"mallare Street\\\",\\\"original_value\\\":\\\"mallare street\\\",\\\"confidence\\\":0.97656,\\\"start\\\":1,\\\"end\\\":3,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"mallare Street\\\",\\\"original_value\\\":\\\"mallare street\\\",\\\"confidence\\\":0.97656,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"Block 25 Jm#15 Mallare Street, Middle Quezon Hill Subdivision(Quezon Hill Middle), Baguio City, Benguet, 1773 North Luzon Philippines\\\",\\\"rest_info\\\":[]}}\",\"zipcode_updated\":\"old zipcode: 1773, new zipcode: 2600\",\"ods_id\":\"18fd3_f0ccb2f37a0141ef81b18729f99cd57e\",\"parsed_ner_result\":\"\",\"admin_division_4\":\"Middle Quezon Hill Subdivision(Quezon Hill Middle)\",\"completeness_type\":\"4\",\"admin_division_2\":\"Benguet\",\"raw_address\":\"jm#15 mallare st lot 7 blk 25@ORANGEddnddndndndnffdjwh\",\"admin_division_3\":\"Baguio City\"},\"common_info\":{\"confidence\":15,\"copyright\":true,\"source_name\":\"spx_driver\",\"source_version\":\"20250117-1443spx_driver\"},\"poi_info\":{\"name_info\":{\"name\":{\"ph\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"ph\":\"Block 25 Lot 7 Mallare Street , Middle Quezon Hill Subdivision(Quezon Hill Middle), Baguio City, Benguet, 2600 North Luzon, Philippines\"},\"partial_formatted_address\":{\"ph\":\"Block 25 Lot 7 Mallare Street \"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"subdivision\"}},\"area_4\":{\"ph\":{\"value\":\"Block 25\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"block\"}},\"area_3\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"zone\"}},\"area_2\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"purok\"}}},\"street_info\":{\"street_1\":{\"ph\":{\"street_name\":\"\",\"lang_code\":\"ph\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"Mallare Street\"}}},\"building_number\":\"\",\"house_number\":\"Lot 7\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"jm#15 mallare st lot 7 blk 25@ORANGEddnddndndndnffdjwh\",\"lang_code\":\"ph\"}]},\"admin_info\":{\"zipcode\":[\"2600\"],\"admin_division\":{\"region\":\"PH\",\"admin_division_1\":{\"value\":\"North Luzon\"},\"admin_division_2\":{\"value\":\"Benguet\"},\"admin_division_3\":{\"value\":\"Baguio City\"},\"admin_division_4\":{\"value\":\"Middle Quezon Hill Subdivision(Quezon Hill Middle)\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":15,\"lat\":16.41414,\"lon\":120.5739629},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"5b32adc5-d767-4f0e-8654-3bbf6d28fee9\"],\"health_check\":[],\"ctime\":1737319724323,\"mtime\":1737319724323,\"message_type\":\"update_aggregate\",\"version\":\"20250117-1443spx_driver\"}}";
        jsonstr = "{\"pp_id\":\"f6PHqYQREJineEq4PL\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"raw_addr_admin\":\"KayMJ / Villaraymundo st #695/ wag eme Metro Manila Metro Manila\",\"admin_division_1\":\"Metro Manila\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-un-20660800005-676cb986f9-zxktp\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"metro manila\\\",\\\"original_value\\\":\\\"Metro Manila\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"metro manila\\\",\\\"original_value\\\":\\\"Metro Manila\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"pasig city\\\",\\\"original_value\\\":\\\"Pasig City\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"palatiw\\\",\\\"original_value\\\":\\\"Palatiw\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"zipcode\\\",\\\"target_value\\\":\\\" \\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"building\\\",\\\"target_value\\\":\\\" 695\\\",\\\"original_value\\\":\\\"#695\\\",\\\"confidence\\\":0.99113,\\\"start\\\":3,\\\"end\\\":4,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"villaraymundo Street\\\",\\\"original_value\\\":\\\"villaraymundo street\\\",\\\"confidence\\\":0.79402,\\\"start\\\":1,\\\"end\\\":3,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"villaraymundo Street\\\",\\\"original_value\\\":\\\"villaraymundo street\\\",\\\"confidence\\\":0.79402,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"695 Villaraymundo Street, Palatiw, Pasig City, Metro Manila, Metro Manila Philippines\\\",\\\"rest_info\\\":[[\\\"kaymj\\\",0.0],[\\\"wag\\\",4.0],[\\\"eme\\\",5.0]]}}\",\"zipcode_updated\":\"old zipcode:  , new zipcode: 1600\",\"ods_id\":\"ce692_b1e4f005ec7c43a5812ea111937afe62\",\"parsed_ner_result\":\"\",\"admin_division_4\":\"Palatiw\",\"completeness_type\":\"4\",\"admin_division_2\":\"Metro Manila\",\"raw_address\":\"KayMJ / Villaraymundo st #695/ wag eme\",\"admin_division_3\":\"Pasig City\"},\"common_info\":{\"confidence\":15,\"copyright\":true,\"source_name\":\"spx_driver\",\"source_version\":\"20250117-1443spx_driver\"},\"poi_info\":{\"name_info\":{\"name\":{\"ph\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"ph\":\" 695 Villaraymundo Street , Palatiw, Pasig City, Metro Manila, 1600 Metro Manila, Philippines\"},\"partial_formatted_address\":{\"ph\":\" 695 Villaraymundo Street \"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"subdivision\"}},\"area_4\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"block\"}},\"area_3\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"zone\"}},\"area_2\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"purok\"}}},\"street_info\":{\"street_1\":{\"ph\":{\"street_name\":\"\",\"lang_code\":\"ph\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"Villaraymundo Street\"}}},\"building_number\":\"\",\"house_number\":\" 695\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"KayMJ / Villaraymundo st #695/ wag eme\",\"lang_code\":\"ph\"}]},\"admin_info\":{\"zipcode\":[\"1600\"],\"admin_division\":{\"region\":\"PH\",\"admin_division_1\":{\"value\":\"Metro Manila\"},\"admin_division_2\":{\"value\":\"Metro Manila\"},\"admin_division_3\":{\"value\":\"Pasig City\"},\"admin_division_4\":{\"value\":\"Palatiw\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":15,\"lat\":14.5625837,\"lon\":121.0929977},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"501cdeb9-a8c1-4786-b248-0faee785941b\"],\"health_check\":[],\"ctime\":1737300398552,\"mtime\":1737300398552,\"message_type\":\"update_aggregate\",\"version\":\"20250117-1443spx_driver\"}}";
//        String jsonstr = "{\"pp_id\":\"48TWLXVgvDc5GM0lZq\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"admin_division_1\":\"\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-tw-15602300002-f6b65d9bb-fjtst\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"新北市\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"淡水區\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"新北市\\\",\\\"original_value\\\":\\\"新北市\\\",\\\"confidence\\\":0.8,\\\"start\\\":5,\\\"end\\\":8,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"淡水區\\\",\\\"original_value\\\":\\\"淡水區\\\",\\\"confidence\\\":0.8,\\\"start\\\":8,\\\"end\\\":11,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"21號\\\",\\\"original_value\\\":\\\"21號\\\",\\\"confidence\\\":0.98,\\\"start\\\":18,\\\"end\\\":21,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"floor\\\",\\\"target_value\\\":\\\"21f\\\",\\\"original_value\\\":\\\"21f\\\",\\\"confidence\\\":0.99,\\\"start\\\":21,\\\"end\\\":24,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"room\\\",\\\"target_value\\\":\\\"1\\\",\\\"original_value\\\":\\\"1\\\",\\\"confidence\\\":0.99,\\\"start\\\":25,\\\"end\\\":26,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"lane\\\",\\\"target_value\\\":\\\"113巷\\\",\\\"original_value\\\":\\\"113巷\\\",\\\"confidence\\\":0.95,\\\"start\\\":14,\\\"end\\\":18,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"road\\\",\\\"target_value\\\":\\\"大忠街\\\",\\\"original_value\\\":\\\"大忠街\\\",\\\"confidence\\\":0.9,\\\"start\\\":11,\\\"end\\\":14,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"road_name\\\",\\\"target_value\\\":\\\"大忠街\\\",\\\"original_value\\\":\\\"大忠街\\\",\\\"confidence\\\":0.9,\\\"start\\\":11,\\\"end\\\":14,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"新北市淡水區大忠街113巷21號21F之1\\\",\\\"rest_info\\\":[[\\\"2\\\",0.0],[\\\"5\\\",1.0],[\\\"1\\\",2.0],[\\\"台\\\",3.0],[\\\"灣\\\",4.0],[\\\"之\\\",24.0]]}}\",\"ods_id\":\"2d706_google_d888a0ea0a71372ac3c12f94c361733e8242e02a500adc56a6da1a8e5c0fc0d3\",\"admin_division_4\":\"\",\"completeness_type\":\"4\",\"admin_division_2\":\"\",\"admin_division_3\":\"\",\"raw_address\":\"251台灣新北市淡水區大忠街113巷21號21f 之 1\"},\"common_info\":{\"confidence\":60,\"copyright\":true,\"source_name\":\"google\",\"source_version\":\"tw_google_testv11\"},\"poi_info\":{\"name_info\":{\"name\":{\"tw\":\"poi_name\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"tw\":\"251 新北市淡水區大忠街113巷21號21f1\"},\"partial_formatted_address\":{\"tw\":\"大忠街113巷21號21f1\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"tw\":{\"value\":\"area_1\",\"lang_code\":\"tw\",\"area_number\":\"\",\"tag\":\"village\"}},\"area_3\":{\"tw\":{\"value\":\"area_3\",\"lang_code\":\"tw\",\"area_number\":\"\",\"tag\":\"area\"}},\"area_2\":{\"tw\":{\"value\":\"area_2\",\"lang_code\":\"tw\",\"area_number\":\"\",\"tag\":\"neighborhood\"}}},\"street_info\":{\"street_1\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"1\",\"tag\":\"street\",\"value\":\"street_1\"}},\"street_3\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"\",\"tag\":\"alley\",\"value\":\"street_3\"}},\"street_2\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"\",\"tag\":\"lane\",\"value\":\"street_2\"}},\"street_4\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"\",\"tag\":\"sub_alley\",\"value\":\"street_4\"}}},\"building_number\":\"building_number\",\"house_number\":\"house_number\",\"floor_number\":\"floor_number\",\"room_number\":\"room_number\",\"others\":{}},\"raw_address\":[{\"value\":\"251台灣新北市淡水區大忠街113巷21號21f 之 1\",\"lang_code\":\"tw\"}]},\"admin_info\":{\"zipcode\":[\"zipcode\"],\"admin_division\":{\"region\":\"TW\",\"admin_division_1\":{\"value\":\"admin_division_1\"},\"admin_division_2\":{\"value\":\"admin_division_2\"},\"admin_division_3\":{\"value\":\"\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":60,\"lat\":25.1779214,\"lon\":121.4473829},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"1ecbce7c-5cdc-4e56-a90f-6a2aa555e8c5\"],\"health_check\":[],\"ctime\":1727256648521,\"mtime\":1727256648521,\"message_type\":\"new_poi\",\"version\":\"tw_google_testv11\"}}";
        PPSchema ppSchema = GsonUtil.GsonToBean(jsonstr, PPSchema.class);
//        System.out.println("fmt = " + generateFmtTW(ppSchema).f0);
//        System.out.println("pfmt = " + generateFmtTW(ppSchema).f1);
//        String j = "{\"pp_id\":\"98PHXA1OyBsV5kkRPD\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"admin_division_1\":\"\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-un-20660800005-676cb986f9-g4dm6\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"south luzon\\\",\\\"original_value\\\":\\\"South Luzon\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"albay\\\",\\\"original_value\\\":\\\"Albay\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"daraga\\\",\\\"original_value\\\":\\\"Daraga\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"anislag\\\",\\\"original_value\\\":\\\"Anislag\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"describe\\\",\\\"target_value\\\":\\\"3pf3 cqv\\\",\\\"original_value\\\":\\\"3pf3 cqv\\\",\\\"confidence\\\":0.59221,\\\"start\\\":0,\\\"end\\\":2,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"ah26\\\",\\\"original_value\\\":\\\"ah26\\\",\\\"confidence\\\":0.38927,\\\"start\\\":3,\\\"end\\\":4,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"ah\\\",\\\"original_value\\\":\\\"ah26\\\",\\\"confidence\\\":0.38927,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_number\\\",\\\"target_value\\\":\\\"26\\\",\\\"original_value\\\":\\\"ah26\\\",\\\"confidence\\\":0.38927,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"albay\\\",\\\"original_value\\\":\\\"albay\\\",\\\"confidence\\\":0.75,\\\"start\\\":7,\\\"end\\\":8,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"daraga\\\",\\\"original_value\\\":\\\"daraga\\\",\\\"confidence\\\":0.9,\\\"start\\\":5,\\\"end\\\":6,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"Ah26, Anislag, Daraga, Albay, South Luzon Philippines\\\",\\\"rest_info\\\":[[\\\"philippines\\\",9.0]]}}\",\"desc_detail\":\"3pf3 cqv\",\"raw_addr_admin\":\"3PF3+CQV, AH26, Daraga, Albay, Philippines Albay South Luzon\",\"is_desc\":\"true\",\"zipcode_updated\":\"old zipcode: , new zipcode: 4501\",\"ods_id\":\"32c39_474ab145c581eb390333534d90f158ccf7dac43e002701562642eb3af3d48e64\",\"parsed_ner_result\":\"\",\"admin_division_4\":\"\",\"completeness_type\":\"1\",\"admin_division_2\":\"\",\"raw_address\":\"3PF3+CQV, AH26, Daraga, Albay, Philippines\",\"admin_division_3\":\"\"},\"common_info\":{\"confidence\":60,\"copyright\":true,\"source_name\":\"google\",\"source_version\":\"20250116-2017google\"},\"poi_info\":{\"name_info\":{\"name\":{\"ph\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"ph\":\"Ah26 (3pf3 cqv), Anislag, Daraga, Albay, 4501 South Luzon, Philippines\"},\"partial_formatted_address\":{\"ph\":\"Ah26 (3pf3 cqv)\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"subdivision\"}},\"area_4\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"block\"}},\"area_3\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"zone\"}},\"area_2\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"purok\"}}},\"street_info\":{\"street_1\":{\"ph\":{\"street_name\":\"\",\"lang_code\":\"ph\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"Ah26\"}}},\"building_number\":\"\",\"house_number\":\"\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"3PF3+CQV, AH26, Daraga, Albay, Philippines\",\"lang_code\":\"ph\"}]},\"admin_info\":{\"zipcode\":[\"4501\"],\"admin_division\":{\"region\":\"PH\",\"admin_division_1\":{\"value\":\"South Luzon\"},\"admin_division_2\":{\"value\":\"Albay\"},\"admin_division_3\":{\"value\":\"Daraga\"},\"admin_division_4\":{\"value\":\"Anislag\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":60,\"lat\":13.0736082,\"lon\":123.7044242},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"1fb63c30-488f-4395-89d2-ef7a12be2066\"],\"health_check\":[],\"ctime\":1737029910886,\"mtime\":1737029910886,\"message_type\":\"new_poi\",\"version\":\"20250116-2017google\"}}";
//        PPSchema ppSchema = GsonUtil.GsonToBean(j, PPSchema.class);
        SimilarityRequestBodyPH similarityRequestBodyPH = new SimilarityRequestBodyPH(ppSchema, TraceMsg.newStandardizationTraceMsg());
        System.out.println("" + GsonUtil.BeanToJson(similarityRequestBodyPH));

        String e = "{\"address\":{\"admin_division_1\":\"Visayas\",\"admin_division_2\":\"Cebu\",\"admin_division_3\":\"Cebu City\",\"admin_division_4\":\"Camputhaw (Pob.)\",\"formatted_address\":\"Honda, General Maxilom Avenue, Camputhaw (Pob.), Cebu City, Cebu, 6000 Visayas, Philippines\",\"partial_formatted_address\":\"Honda, General Maxilom Avenue\",\"street\":\"General Maxilom Avenue\",\"sub_district\":\"\",\"purok_sitio\":\"\",\"zone_phase\":\"\",\"block\":\"\",\"poi_name\":\"Honda\",\"building_number\":\"\",\"floor_number\":\"\",\"room_number\":\"\",\"extra_info\":\"{\\\"admin_division_1_confidence\\\": \\\"-1.0\\\", \\\"master_address_pp_source\\\": \\\"here\\\", \\\"admin_division_2_confidence\\\": \\\"-1.0\\\", \\\"master_address_pp_id\\\": \\\"29PHlX4Y78Ie1pOBZX\\\", \\\"admin_division_3_confidence\\\": \\\"-1.0\\\", \\\"describe\\\": \\\"\\\", \\\"pp_ids\\\": \\\"29PHlX4Y78Ie1pOBZX_here,11PHbNm66t0klX7qk_user\\\", \\\"completeness_type\\\": \\\"4\\\", \\\"master_pp_id\\\": \\\"29PHlX4Y78Ie1pOBZX\\\", \\\"master_pp_source\\\": \\\"here\\\", \\\"raw_address\\\": \\\"honda, general maxilom ave, 6000 cebu city, philippines\\\"}\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-ph-4935400004-85d8cbfbb4-fwwt8\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"visayas\\\",\\\"original_value\\\":\\\"Visayas\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"cebu\\\",\\\"original_value\\\":\\\"Cebu\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"cebu city\\\",\\\"original_value\\\":\\\"Cebu City\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"camputhaw (pob.)\\\",\\\"original_value\\\":\\\"Camputhaw (Pob.)\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"zipcode\\\",\\\"target_value\\\":\\\"6000\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"cebu city\\\",\\\"original_value\\\":\\\"cebu city\\\",\\\"confidence\\\":0.9,\\\"start\\\":7,\\\"end\\\":9,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"zipcode\\\",\\\"target_value\\\":\\\"6000\\\",\\\"original_value\\\":\\\"6000\\\",\\\"confidence\\\":0.9,\\\"start\\\":6,\\\"end\\\":7,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"general maxilom Avenue\\\",\\\"original_value\\\":\\\"general maxilom avenue\\\",\\\"confidence\\\":0.87,\\\"start\\\":2,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"general maxilom Avenue\\\",\\\"original_value\\\":\\\"general maxilom avenue\\\",\\\"confidence\\\":0.87,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"place_name\\\",\\\"target_value\\\":\\\"honda\\\",\\\"original_value\\\":\\\"honda\\\",\\\"confidence\\\":0.82,\\\"start\\\":0,\\\"end\\\":1,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"Honda, General Maxilom Avenue, Camputhaw (Pob.), Cebu City, Cebu, 6000 Visayas Philippines\\\"}}\"},\"info\":{\"place_id\":\"0cPHLR2O4sXREmYxD\",\"source\":\"here\",\"place_type\":0},\"location\":{\"lat\":10.310770034790039,\"lon\":123.8968505859375},\"is_deleted\":false,\"place_id\":\"0cPHLR2O4sXREmYxD\"}";
        e = "{\"place_id\":\"3cPH50Y2WoFMBZRqxL\",\"address\":{\"admin_division_1\":\"North Luzon\",\"admin_division_2\":\"Benguet\",\"admin_division_3\":\"Baguio City\",\"street\":\"Mallare Street\",\"block\":\"Block 25\",\"admin_division_4\":\"Middle Quezon Hill Subdivision(Quezon Hill Middle)\",\"formatted_address\":\"Block 25 Lot 7 Mallare Street , Middle Quezon Hill Subdivision(Quezon Hill Middle), Baguio City, Benguet, 2600 North Luzon, Philippines\",\"partial_formatted_address\":\"Block 25 Lot 7 Mallare Street \",\"floor_number\":\"\",\"room_number\":\"\",\"extra_info\":\"{\\\"admin_division_1_confidence\\\":\\\"-1.0\\\",\\\"desc_detail\\\":\\\"\\\",\\\"master_address_pp_source\\\":\\\"user\\\",\\\"pp_ids\\\":\\\"f4PHqMJr1wTw1AzVLe_user\\\",\\\"is_desc\\\":\\\"\\\",\\\"admin_division_2_confidence\\\":\\\"-1.0\\\",\\\"admin_division_3_confidence\\\":\\\"-1.0\\\",\\\"master_address_pp_id\\\":\\\"f4PHqMJr1wTw1AzVLe\\\",\\\"describe\\\":\\\"\\\",\\\"completeness_type\\\":\\\"4\\\",\\\"master_pp_id\\\":\\\"f4PHqMJr1wTw1AzVLe\\\",\\\"master_pp_source\\\":\\\"user\\\",\\\"raw_address\\\":\\\"jm#15 mallare st lot 7 blk 25@vdksbakqgwkdbdkvsjwe\\\"}\",\"building_number\":\"Lot 7\",\"country\":\"Philippines\",\"poi_name\":\"\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-un-20660800005-676cb986f9-ltd9b\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"north luzon\\\",\\\"original_value\\\":\\\"North Luzon\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"benguet\\\",\\\"original_value\\\":\\\"Benguet\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"baguio city\\\",\\\"original_value\\\":\\\"Baguio City\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"middle quezon hill subdivision(quezon hill middle)\\\",\\\"original_value\\\":\\\"Middle Quezon Hill Subdivision(Quezon Hill Middle)\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"zipcode\\\",\\\"target_value\\\":\\\"2600\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"block\\\",\\\"target_value\\\":\\\"Block 25\\\",\\\"original_value\\\":\\\"block 25\\\",\\\"confidence\\\":0.98213,\\\"start\\\":5,\\\"end\\\":7,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"describe\\\",\\\"target_value\\\":\\\"vdksbakqgwkdbdkvsjwe\\\",\\\"original_value\\\":\\\"vdksbakqgwkdbdkvsjwe\\\",\\\"confidence\\\":0.72344,\\\"start\\\":7,\\\"end\\\":8,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"building\\\",\\\"target_value\\\":\\\"Lot 7\\\",\\\"original_value\\\":\\\"lot 7\\\",\\\"confidence\\\":0.98351,\\\"start\\\":3,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"building\\\",\\\"target_value\\\":\\\"jm#15\\\",\\\"original_value\\\":\\\"jm#15\\\",\\\"confidence\\\":0.75841,\\\"start\\\":0,\\\"end\\\":1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"mallare Street\\\",\\\"original_value\\\":\\\"mallare street\\\",\\\"confidence\\\":0.97592,\\\"start\\\":1,\\\"end\\\":3,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"mallare Street\\\",\\\"original_value\\\":\\\"mallare street\\\",\\\"confidence\\\":0.97592,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"Block 25 Jm#15 Mallare Street, Middle Quezon Hill Subdivision(Quezon Hill Middle), Baguio City, Benguet, 2600 North Luzon Philippines\\\",\\\"rest_info\\\":[]}}\",\"sub_district\":\"\",\"purok_sitio\":\"\",\"zone_phase\":\"\"},\"info\":{\"place_id\":\"3cPH50Y2WoFMBZRqxL\",\"source\":\"user\",\"location_confidence\":\"18\",\"place_type\":1},\"location\":{\"lat\":16.416118621826172,\"lon\":120.57827758789062},\"_deleted\":false}";
        e = "{\"place_id\":\"77PHZkDx6LCVdGy586\",\"address\":{\"admin_division_1\":\"Metro Manila\",\"admin_division_2\":\"Metro Manila\",\"admin_division_3\":\"Pasig City\",\"street\":\"Villaraymundo Street\",\"block\":\"\",\"admin_division_4\":\"Palatiw\",\"formatted_address\":\"695 Villaraymundo Street , Palatiw, Pasig City, Metro Manila, 1600 Metro Manila, Philippines\",\"partial_formatted_address\":\"695 Villaraymundo Street \",\"floor_number\":\"\",\"room_number\":\"\",\"extra_info\":\"{\\\"admin_division_1_confidence\\\":\\\"-1.0\\\",\\\"desc_detail\\\":\\\"\\\",\\\"master_address_pp_source\\\":\\\"user\\\",\\\"pp_ids\\\":\\\"5ePH3qzWMVhWdNl6pW_user\\\",\\\"is_desc\\\":\\\"\\\",\\\"admin_division_2_confidence\\\":\\\"-1.0\\\",\\\"admin_division_3_confidence\\\":\\\"-1.0\\\",\\\"master_address_pp_id\\\":\\\"5ePH3qzWMVhWdNl6pW\\\",\\\"describe\\\":\\\"\\\",\\\"completeness_type\\\":\\\"4\\\",\\\"master_pp_id\\\":\\\"5ePH3qzWMVhWdNl6pW\\\",\\\"master_pp_source\\\":\\\"user\\\",\\\"raw_address\\\":\\\"goingsleep villaraymundo st 695 antok na po well done\\\"}\",\"building_number\":\"695\",\"country\":\"Philippines\",\"poi_name\":\"\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-un-20660800005-676cb986f9-zxktp\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"metro manila\\\",\\\"original_value\\\":\\\"Metro Manila\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"metro manila\\\",\\\"original_value\\\":\\\"Metro Manila\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"pasig city\\\",\\\"original_value\\\":\\\"Pasig City\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"palatiw\\\",\\\"original_value\\\":\\\"Palatiw\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"zipcode\\\",\\\"target_value\\\":\\\"1600\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"describe\\\",\\\"target_value\\\":\\\"goingsleep\\\",\\\"original_value\\\":\\\"goingsleep\\\",\\\"confidence\\\":0.61505,\\\"start\\\":0,\\\"end\\\":1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"building\\\",\\\"target_value\\\":\\\"695\\\",\\\"original_value\\\":\\\"695\\\",\\\"confidence\\\":0.98521,\\\"start\\\":3,\\\"end\\\":4,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"villaraymundo Street\\\",\\\"original_value\\\":\\\"villaraymundo street\\\",\\\"confidence\\\":0.92123,\\\"start\\\":1,\\\"end\\\":3,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"villaraymundo Street\\\",\\\"original_value\\\":\\\"villaraymundo street\\\",\\\"confidence\\\":0.92123,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"695 Villaraymundo Street, Palatiw, Pasig City, Metro Manila, 1600 Metro Manila Philippines\\\",\\\"rest_info\\\":[[\\\"antok\\\",4.0],[\\\"na\\\",5.0],[\\\"po\\\",6.0],[\\\"well\\\",7.0],[\\\"done\\\",8.0]]}}\",\"sub_district\":\"\",\"purok_sitio\":\"\",\"zone_phase\":\"\"},\"info\":{\"place_id\":\"77PHZkDx6LCVdGy586\",\"source\":\"user\",\"location_confidence\":\"18\",\"place_type\":1},\"location\":{\"lat\":14.563620567321777,\"lon\":121.0858154296875},\"_deleted\":false}";
        IndexESSchema esData = GsonUtil.GsonToBean(e, IndexESSchema.class);
        SimilarityRequestBodyPH similarityRequestBodyPH1 = new SimilarityRequestBodyPH(esData, TraceMsg.newStandardizationTraceMsg());
        System.out.println("=================");
        System.out.println("" + GsonUtil.BeanToJson(similarityRequestBodyPH1));
    }

}

class SimilarityRequestBodyMY {

    public String index_id;
    public String admin_division_1;
    public String admin_division_2;
    public String admin_division_3;
    public String admin_division_4;
    public String admin_division_5;
    public String jalan;
    public String jalan_name;
    public String jalan_number;
    public String lorong;
    public String lorong_name;
    public String lorong_number;
    public String house_number;
    public String block;
    public String floor_number;
    public String room_number;
    public String poi_name;
    public String phone;
    public String lng;
    public String lat;
    public String extra_info;
    public String formatted_address;



    public SimilarityRequestBodyMY(PPSchema pp) {
        String lang_code = Region.getLangCode(Region.MY);
        this.index_id = pp.getPp_id();
        this.admin_division_1 = pp.GetAdmin1();
        this.admin_division_2 = pp.GetAdmin2();
        this.admin_division_3 = pp.GetAdmin3();
        this.admin_division_4 = pp.GetAdmin4();
        this.admin_division_5 = pp.GetAdmin5();
        this.jalan = pp.getStreetValue("street_1", lang_code);
        this.jalan_name = pp.getStreetName("street_1", lang_code);
        this.jalan_number = pp.getStreetNumber("street_1", lang_code);
        this.lorong = pp.getStreetValue("street_2", lang_code);
        this.lorong_name = pp.getStreetName("street_2", lang_code);
        this.lorong_number = pp.getStreetNumber("street_2", lang_code);
        this.house_number = pp.GetHouseNum();
        this.block = pp.getArea("area_1", lang_code);
        this.floor_number = pp.getFloorNumber();
        this.room_number = pp.getRoomNumber();
        this.poi_name = pp.GetPoiName(Region.MY);
        this.phone = "";
        this.lng = pp.getLng();
        this.lat = pp.getLat();
        this.extra_info = "";
        this.formatted_address = pp.getFormattedAddress(lang_code);
        this.adjustBody();
    }

    public SimilarityRequestBodyMY(IndexESSchema esData) {
        this.index_id = esData.getPlace_id();
        this.admin_division_1 = esData.GetAdmin1();
        this.admin_division_2 = esData.GetAdmin2();
        this.admin_division_3 = esData.GetAdmin3();
        this.admin_division_4 = esData.GetAdmin4();
        this.admin_division_5 = esData.GetAdmin5();
        this.jalan = esData.getAddress().getJalan();
        this.jalan_name = esData.GetJalanName();
        this.jalan_number = esData.GetJalanNum();
        this.lorong = esData.getAddress().getLorong();
        this.lorong_name = esData.getAddress().getLorong_name();
        this.lorong_number = esData.getAddress().getLorong_number();
        this.house_number = esData.GetHouseNumber();
        this.block = esData.GetBock();
        this.floor_number = esData.getAddress().getFloor_number();
        this.room_number = esData.getAddress().getRoom_number();
        this.poi_name = esData.GetPoiName();
        this.phone = "";
        this.lng = esData.GetLng();
        this.lat = esData.GetLat();
        this.extra_info = "";
        this.formatted_address = esData.GetFormattedAddress();
        this.adjustBody();
    }

    public void adjustBody() {
        if (this.index_id == null) {
            this.index_id = "";
        }
        if (this.admin_division_1 == null) {
            this.admin_division_1 = "";
        }
        if (this.admin_division_2 == null) {
            this.admin_division_2 = "";
        }
        if (this.admin_division_3 == null) {
            this.admin_division_3 = "";
        }
        if (this.admin_division_4 == null) {
            this.admin_division_4 = "";
        }
        if (this.admin_division_5 == null) {
            this.admin_division_5 = "";
        }
        if (this.jalan == null) {
            this.jalan = "";
        }
        if (this.jalan_name == null) {
            this.jalan_name = "";
        }
        if (this.jalan_number == null) {
            this.jalan_number = "";
        }
        if (this.lorong == null) {
            this.lorong = "";
        }
        if (this.lorong_name == null) {
            this.lorong_name = "";
        }
        if (this.lorong_number == null) {
            this.lorong_number = "";
        }

        if (this.block == null) {
            this.block = "";
        }
        if (this.house_number == null) {
            this.house_number = "";
        }
        if (this.floor_number == null) {
            this.floor_number = "";
        }
        if (this.room_number == null) {
            this.room_number = "";
        }
        if (this.poi_name == null) {
            this.poi_name = "";
        }
        if (this.phone == null) {
            this.phone = "";
        }
        if (this.lng == null) {
            this.lng = "";
        }
        if (this.lat == null) {
            this.lat = "";
        }
        if (this.extra_info == null) {
            this.extra_info = "";
        }
        if (this.formatted_address == null) {
            this.formatted_address = "";
        }
    }
}

class SimilarityRequestBodyBR {

    public String index_id;
    public String admin_division_1;
    public String admin_division_2;
    public String neighborhood;
    public String zipcode;
    public String street;
    public String street_name;
    public String street_number;
    public String house_number;
    public String building_number;
    public String floor_number;
    public String poi_name;
    public String phone;
    public String lng;
    public String lat;
    public String extra_info;
    public String formatted_address;



    public SimilarityRequestBodyBR(PPSchema pp) {
        String lang_code = Region.getLangCode(Region.BR);
        this.index_id = pp.getPp_id();
        this.admin_division_1 = pp.GetAdmin1();
        this.admin_division_2 = pp.GetAdmin2();
        this.neighborhood = pp.GetAdmin3();
        this.zipcode = pp.getZipcode();
        this.street = pp.getStreetValue("street_1", lang_code);
        this.street_name = pp.getStreetName("street_1", lang_code);
        this.street_number = pp.getStreetNumber("street_1", lang_code);
        this.house_number = pp.GetHouseNum();
        this.building_number = pp.getBuildingNumber();
        this.floor_number = pp.getFloorNumber();
        this.poi_name = pp.GetPoiName(Region.BR);
        this.phone = "";
        this.lng = pp.getLng();
        this.lat = pp.getLat();
        this.extra_info = "";
        this.formatted_address = pp.getFormattedAddress(lang_code);
        this.adjustBody();
    }

    public SimilarityRequestBodyBR(IndexESSchema esData) {
        this.index_id = esData.getPlace_id();
        this.admin_division_1 = esData.GetAdmin1();
        this.admin_division_2 = esData.GetAdmin2();
        this.neighborhood = esData.GetAdmin3();
        this.zipcode = esData.GetZipcode();
        this.street = esData.getAddress().getStreet();
        this.street_name = esData.getAddress().getStreet_name();
        this.street_number = esData.getAddress().getStreet_number();
        this.house_number = esData.GetHouseNumber();
        this.building_number = esData.GetBuildingNumber();
        this.floor_number = esData.getAddress().getFloor_number();
        this.poi_name = esData.GetPoiName();
        this.phone = "";
        this.lng = esData.GetLng();
        this.lat = esData.GetLat();
        this.extra_info = "";
        this.adjustBody();
        this.formatted_address = esData.getAddress().getFormatted_address();
    }

    public void adjustBody() {
        if (this.index_id == null) {
            this.index_id = "";
        }
        if (this.admin_division_1 == null) {
            this.admin_division_1 = "";
        }
        if (this.admin_division_2 == null) {
            this.admin_division_2 = "";
        }

        if (this.neighborhood == null) {
            this.neighborhood = "";
        }
        if (this.zipcode == null) {
            this.zipcode = "";
        }
        if (this.street == null) {
            this.street = "";
        }
        if (this.street_name == null) {
            this.street_name = "";
        }
        if (this.street_number == null) {
            this.street_number = "";
        }
        if (this.house_number == null) {
            this.house_number = "";
        }
        if (this.building_number == null) {
            this.building_number = "";
        }
        if (this.floor_number == null) {
            this.floor_number = "";
        }
        if (this.poi_name == null) {
            this.poi_name = "";
        }
        if (this.phone == null) {
            this.phone = "";
        }
        if (this.lng == null) {
            this.lng = "";
        }
        if (this.lat == null) {
            this.lat = "";
        }
        if (this.extra_info == null) {
            this.extra_info = "";
        }
        if (this.formatted_address == null) {
            this.formatted_address = "";
        }
    }

}


