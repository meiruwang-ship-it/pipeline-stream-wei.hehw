package com.shopee.map.aggregate;

import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.shopee.map.fusion.HbaseUtil;
import com.shopee.map.schema.IndexESSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.BRProcess.FillPPSchemaBR;
import com.shopee.map.schema.Region;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Type;
import java.time.Instant;
import java.util.*;
import com.shopee.map.schema.BrData;

public class SimProcessFunction extends RichFlatMapFunction<Row, AggregateMessage> {

    private static final Logger logger= LoggerFactory.getLogger(SimProcessFunction.class);
    Boolean isTestEnv;
    String config_json;
    AggregateConfig config;
    static HbaseUtil hbase;
    boolean processESData;
    boolean processMilvusData;

    public SimProcessFunction(Boolean isTestEnv, AggregateConfig conf, boolean processESData, boolean processMilvusData) {
        this.isTestEnv = isTestEnv;

//        AggregateConfig config = AggregateConfig.getInstance(this.isTestEnv);

        AggregateConfig config = conf;
        this.config_json = GsonUtil.BeanToJson(config);
        this.config = conf;
        this.processESData = processESData;
        this.processMilvusData = processMilvusData;
    }

    @Override
    public void flatMap(Row row, Collector<AggregateMessage> collector) {
        AggregateMessage aggregateMessage = row.getFieldAs(0);
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        if (this.processMilvusData && !aggregateMessage.needRecallMilvus) {
            traceMsg.addEvent("no_need_process_similarity_result_for_milvus", "");
            collector.collect(aggregateMessage);
            return;
        }

        String  retJson = row.getFieldAs(1);
        aggregateMessage.similarityResult = retJson;
        traceMsg.call_udf_time = Instant.now().toEpochMilli() - traceMsg.call_udf_time;
        long startTime = Instant.now().toEpochMilli();


//        process es data and milvus data

        if (!Region.PH.equals(aggregateMessage.region) && this.processMilvusData && "".equals(retJson)) {
            if (!traceMsg.has_error) {
                traceMsg.addEvent("similarity_result_empty", "processESData: " + processESData + ", processMilvusData: " + processMilvusData);
                traceMsg.addErrorCode(AggregateConst.SCODE_INDEX_BINDING_SUCCEED_AS_NEW);
                collector.collect(aggregateMessage);
                return;
            }
        }

        if (this.processMilvusData) {
            traceMsg.addEvent("similarity_result_not_empty", "" + retJson);
        }
        String m = "";
        if (!isTestEnv) {
             m = retJson.length() > 800? retJson.substring(0, 799): retJson;
        } else {
             m = retJson;
        }
        traceMsg.addEvent("similarity_result_not_empty",  m);

        if(!aggregateMessage.traceMessage.has_error) {

            try {
                switch (aggregateMessage.region) {
                    case Region.ID:
                        bindIDIndex(aggregateMessage);
                        break;
                    case Region.TH:
                        bindTHIndex2(aggregateMessage);
                        break;
                    case Region.VN:
                        bindVNIndex2(aggregateMessage);
                        break;
                    case Region.PH:
                        bindPHIndex2(aggregateMessage);
                        break;
                    case Region.PH_RISK:
                        bindPHIndex2(aggregateMessage);
                        break;
                    case Region.MY:
                        bindMYIndex2(aggregateMessage);
                        break;
                    case Region.BR:
                        bindBRIndex2(aggregateMessage);
                        break;
                    case Region.TW:
                        bindTWIndex1(aggregateMessage);
                        break;
                    case Region.SG:
                        bindSGIndex1(aggregateMessage);
                        break;
                    default:
                        bindIDIndex(aggregateMessage);
                        break;
                }


                if ("".equals(aggregateMessage.outputMessage.aggregate_info.index_id)) {
                    if (!aggregateMessage.udf_has_error) {
                        traceMsg.addErrorCode(AggregateConst.SCODE_INDEX_BINDING_SUCCEED_AS_NEW);
                    } else {
//                        udf has error and not binded to any index, as an error for this aggregate message
                        traceMsg.has_error = true;
                        traceMsg.addEvent("udf_has_error_and_not_bind_index", "");
                        traceMsg.addErrorCode(AggregateConst.ECODE_CAL_SIMILARITY_PROCESS_UDF_ERROR);
                    }
                } else {
                    traceMsg.error_code_set.clear();
                    traceMsg.addErrorCode(AggregateConst.SCODE_INDEX_BINDING_SUCCEED_TO_EXISTED);
                }
                if (!traceMsg.has_error) {
                    // pipeline 正常处理数据
                    prepareOutput(aggregateMessage);
                } else if (AccessUtil.statLable.equals(aggregateMessage.priority)) {
                    // pipeline 处理统计数据时，即使has error，也发送数据到kafka
                    prepareOutput(aggregateMessage);
                }

            } catch (Exception e) {
                traceMsg.message_type = "process_similarity_result_exception";
                traceMsg.message_content = CommonUtil.getStackTrace(e);
                traceMsg.has_error = true;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                traceMsg.addErrorCode(AggregateConst.ECODE_CAL_SIMILARITY_PROCESS_EXCEPTION);

                traceMsg.message_type = AggregateConst.ERROR_TYPE_SET_ERROR;
                traceMsg.message_content = this.getClass().toString();
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

            }
        }
//        二次判断，以便于处理udf 返回值的相关异常
        if (aggregateMessage.traceMessage.has_error){
            try {
                //            mark and save pp if process pp failed
                PPSchema pp = aggregateMessage.pp;
                pp.getExtra_info().put("aggregate_failed", aggregateMessage.traceMessage.error_code_set.toString());

                traceMsg.message_type = "has_error";
                traceMsg.message_content = aggregateMessage.traceMessage.error_code_set.toString();
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                if (!AccessUtil.statLable.equals(aggregateMessage.priority)) {
                    if (!aggregateMessage.inputMessage.message_type.equals(AccessUtil.TestAGGModule)) {
                        traceMsg.message_type = "has_error_need_update_pp_hbase";
                        traceMsg.message_content = aggregateMessage.traceMessage.error_code_set.toString();
                        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                        hbase.updatePP(pp, pp.getRegion(), traceMsg);
                        traceMsg.message_type = "update_failed_pp_done";
                        traceMsg.message_content  = GsonUtil.BeanToJson(pp);
                        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                    } else {
                        traceMsg.message_type = "msg_type_not_need_update_hbase";
                        traceMsg.message_content = aggregateMessage.inputMessage.message_type;
                        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                    }
                } else {
                    traceMsg.message_type = "priority_not_need_update_hbase";
                    traceMsg.message_content = aggregateMessage.priority;
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                }


            } catch (Exception e) {
                traceMsg.message_type = "update_failed_pp_exception";
                String ExceptionStackMsg = CommonUtil.getStackTrace(e);
                traceMsg.message_content = ExceptionStackMsg;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            }

        } else {
            // pp 已经成功处理，如果之前打标过聚合异常，需要清除一下
            try {
                PPSchema pp = aggregateMessage.pp;
                if (pp.getExtra_info().containsKey("aggregate_failed") && !AccessUtil.statLable.equals(aggregateMessage.priority)) {
                    if (!aggregateMessage.inputMessage.message_type.equals(AccessUtil.TestAGGModule)) {
                        pp.getExtra_info().remove("aggregate_failed");
                        traceMsg.addEvent("remove_tag_aggregate_failed", "");
                        hbase.updatePP(pp, pp.getRegion(), traceMsg);
                    }
                }
            } catch (Exception e) {
                traceMsg.message_type = "update_failed_pp_exception";
                String ExceptionStackMsg = CommonUtil.getStackTrace(e);
                traceMsg.message_content = ExceptionStackMsg;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            }
        }

        traceMsg.sim_process_time = Instant.now().toEpochMilli() - startTime;
        //this is the last step for process, write all the events
        traceMsg.end_time = Instant.now().toEpochMilli();
        traceMsg.total_time = Instant.now().toEpochMilli() - traceMsg.start_time;
//        traceMsg.writeEvents();

        collector.collect(aggregateMessage);

    }

    public void bindIDIndex(AggregateMessage aggregateMessage) {
        String key = "";
        TraceMsg traceMsg = aggregateMessage.traceMessage;

        AggregateConfig config = GsonUtil.GsonToBean(this.config_json, AggregateConfig.class);
        Gson gson = new Gson();
        Type type = new TypeToken<Map<String, UDFResult>>(){}.getType();
        Map<String, UDFResult> simResult = gson.fromJson(aggregateMessage.similarityResult, type);


        if (simResult==null || simResult.isEmpty()) {

            OutputMessage outputMessage = aggregateMessage.outputMessage;
            outputMessage.aggregate_info.index_id = "";

            traceMsg.message_type = "similarity_result_empty";
            traceMsg.message_content = "no similarity result, so max_score_index will be empty";
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

//            ArrayList<BrData>  brDataList = new ArrayList<>();
//            int i = 0;
//            BrData udfTop1 = null;
//            for (i=0; i<11; i++) {
//                BrData brData = new BrData();
//                brDataList.add(brData);
//            }
//
//            String ret = GsonUtil.BeanToJson(brDataList);
//            traceMsg.addEvent("br_stat_result", ret);
//            aggregateMessage.pp.getExtra_info().put("br_recall_info", ret);

        } else {

            for (Map.Entry<String, UDFResult> e : simResult.entrySet()) {
                e.getValue().index_id = e.getKey();
            }


            traceMsg.addEvent("similarity_result_len", "" + simResult.size());
            int total_time_ms = simResult.values().stream().findFirst().get().total_time_ms;
            traceMsg.call_udf_time = total_time_ms;
            traceMsg.recall_pp_time = simResult.values().stream().findFirst().get().total_single_time_ms;
            traceMsg.addEvent("udf_total_time_ms", total_time_ms + "");

//            traceMsg.addEvent("reverse_index_list_len", "" + aggregateMessage.inputMessage.control_info.reverseIndexIds.size());

            ArrayList<String> removed = this.removeReverseIndex(aggregateMessage.inputMessage.control_info.reverseIndexIds, simResult);
            traceMsg.addEvent("remove_reverse_index", GsonUtil.BeanToJson(removed.toArray()));
            traceMsg.addEvent("similarity_result_len_after_remove_reverse_index", "" + simResult.size());


            Double max_score = 0.0d;
            Double es_max_score = 0.0d;
            Double milvus_max_score = 0.0d;
            if (simResult.size() > 0) {
                ArrayList<Map.Entry<String, UDFResult>> sorted = CommonUtil.sortByValue(simResult);

//                // 统计top 10 for br
//                String udfTop1ID = sorted.get(0).getKey();
//                UDFResult tmp = sorted.get(0).getValue();
//                double udfTop1Score = tmp.score;
//                ArrayList<BrData>  brDataList = new ArrayList<>();
//                int i = 0;
//                BrData udfTop1 = null;
//                for (i=0; i<10; i++) {
//                    BrData brData = null;
//                    if (i>=aggregateMessage.esDatas.size()){
//                        brData = new BrData();
//                    } else {
//                        IndexESSchema esSchema = aggregateMessage.esDatas.get(i);
//                        brData = new BrData(esSchema.getPlace_id(), esSchema.getAddress().getFormatted_address(), esSchema.getLocation().getLat(), esSchema.getLocation().getLon());
//                    }
//                    brDataList.add(brData);
//                }
//                for (IndexESSchema esSchema: aggregateMessage.esDatas) {
//                    if (esSchema.getPlace_id().equals(udfTop1ID)) {
//                        udfTop1 = new BrData(esSchema.getPlace_id(), esSchema.getAddress().getFormatted_address(), esSchema.getLocation().getLat(), esSchema.getLocation().getLon(), udfTop1Score);
//                        brDataList.add(udfTop1);
//                        break;
//                    }
//                }
//                String ret = GsonUtil.BeanToJson(brDataList);
//                traceMsg.addEvent("br_stat_result", ret);
//                aggregateMessage.pp.getExtra_info().put("br_recall_info", ret);
//
//                ret = GsonUtil.BeanToJson(aggregateMessage.esDatas);
//                PPSchema pp = aggregateMessage.pp;
//                pp.getExtra_info().put("es_recall_datas", ret);
//                pp.getExtra_info().put("udf_result", aggregateMessage.similarityResult);
//
//                // 统计top 10 for br done

                for (Map.Entry<String, UDFResult> e: sorted) {
                    String pid = e.getKey();
                    UDFResult r = e.getValue();
                    if (aggregateMessage.esRecalledIndexIds.contains(pid)) {
                        r.recalled_by = r.recalled_by + " elasticsearch ";
                    }
                    if (aggregateMessage.vectorRecalledIndexIds.contains(pid)) {
                        r.recalled_by = r.recalled_by + " milvus ";
                    }
                }

                traceMsg.addEvent("similarity_result_len_after_sort", "" + sorted.size());
                try {
//                    traceMsg.addEvent("similarity_result_detail_after_sort", GsonUtil.BeanToJson(sorted));  // VERY dangerous, stack overflow
                    ArrayList<UDFResult> justForTrace = new ArrayList<>();
                    for (Map.Entry<String, UDFResult>e : sorted) {
                        justForTrace.add(e.getValue());
                    }
//                    traceMsg.addEvent("similarity_result_detail_after_sort", GsonUtil.BeanToJson(justForTrace));
                    traceMsg.addEvent("similarity_result_detail_after_sort", "");
                } catch (Exception e) {
                    traceMsg.addEvent("similarity_result_detail_after_sort_exception", CommonUtil.getStackTrace(e));  // VERY dangerous, stack overflow
                }


                ArrayList<String> newSorted = new ArrayList<>(); // just for trace
                ArrayList<AggregateScore> scoreList = new ArrayList<>();

                for (Map.Entry<String, UDFResult> e: sorted) {
                    String pid = e.getKey();
                    newSorted.add(e.getKey() + ": " + e.getValue().score);
                    for (AggregateScore s: aggregateMessage.esDatasScoreListSorted) {
                        if (s.place_id.equals(pid)) {
                            s.calSimilarityByMap = true;
                            s.sim_score = e.getValue().score;
                            scoreList.add(s);
                            break;
                        }
                    }
                }
                traceMsg.addEvent("similarity_result_simple_after_sorted", GsonUtil.BeanToJson(newSorted));

                traceMsg.addEvent("esDatasScoreListSorted_len", "" + aggregateMessage.esDatasScoreListSorted.size());
                aggregateMessage.algoScoreListSorted = scoreList;
                traceMsg.addEvent("algoScoreListSorted_len", "" + aggregateMessage.algoScoreListSorted.size());


//                记录错误码信息等
                HashMap <String, String> error_code_map = new HashMap<>();
                boolean udf_has_error = false;
                for (Map.Entry<String, UDFResult> e: sorted) {
                    String pid = e.getKey();
                    int error_code = e.getValue().status_code;
                    if ( error_code > 0) {
                        udf_has_error = true;
                    }
                    String old_value = error_code_map.getOrDefault("" + error_code, "");
                    error_code_map.put(""+ error_code , old_value + ", " + pid);
                }
                if (udf_has_error) {
                    traceMsg.addEvent("udf_has_error", "");
                    aggregateMessage.udf_has_error = true;
                } else {
                    traceMsg.addEvent("udf_not_has_error", "");
                }
                for (Map.Entry<String, String> e: error_code_map.entrySet()) {
                    String t = e.getKey();
                    String mtype = "udf_status_code_" + t;
                    String msg = "udf_status_code: " + t + ", the place ids: " + e.getValue();
                    traceMsg.addEvent(mtype, msg);
                }

//                for (Map.Entry<String, String> e: error_code_map.entrySet()) {
//                    traceMsg.addEvent("udf_status_code_" + e.getKey(), e.getValue());
//                }



                key = sorted.get(0).getKey();
                max_score = sorted.get(0).getValue().score;

                es_max_score = max_score;

                traceMsg.addEvent("max_score_index_found_key", "key: " + key + ", score: " + max_score.toString());

                if (max_score >= config.sim_threshold) {
                    OutputMessage outputMessage = aggregateMessage.outputMessage;
                    outputMessage.aggregate_info.index_id = key;

                    traceMsg.addEvent("bind_to_index", key);
                    traceMsg.index_id = key;

//                    统计milvus效果
                    if (this.processMilvusData && aggregateMessage.needRecallMilvus) {
                        String milvus_ids_surpass_threshold = "";
                        String es_ids_surpass_threshold = "";
                        for (Map.Entry<String, UDFResult> e: sorted) {
                            String pid = e.getKey();
                            UDFResult r = e.getValue();
                            if (r.score > config.sim_threshold) {
                                if (r.recalled_by.contains("milvus")) {
                                    milvus_ids_surpass_threshold = milvus_ids_surpass_threshold + " " + pid;
                                }
                            }
                        }
                        for (Map.Entry<String, UDFResult> e: sorted) {
                            String pid = e.getKey();
                            UDFResult r = e.getValue();
                            if (r.score > config.sim_threshold) {
                                if (r.recalled_by.contains("elasticsearch")) {
                                    es_ids_surpass_threshold = es_ids_surpass_threshold + " " + pid;
                                }
                            }
                        }

                        if (milvus_ids_surpass_threshold.length() > 0) {
                            traceMsg.addEvent("milvus_has_ids_surpass_threshold", milvus_ids_surpass_threshold);
                        } else {
                            traceMsg.addEvent("milvus_not_has_ids_surpass_threshold", milvus_ids_surpass_threshold);
                        }

                        if (es_ids_surpass_threshold.length() > 0) {
                            traceMsg.addEvent("es_has_ids_surpass_threshold", es_ids_surpass_threshold);
                        } else {
                            traceMsg.addEvent("es_not_has_ids_surpass_threshold", es_ids_surpass_threshold);
                        }

                        if (aggregateMessage.vectorRecalledIndexIds.contains(key)) {
                            if (!aggregateMessage.esRecalledIndexIds.contains(key)) {
                                traceMsg.addEvent("milvus_recalled_binded_exclusive", "index: " + key + ", is only recalled by milvus");
                            } else {
                                traceMsg.addEvent("milvus_recalled_binded_not_exclusive", "index: " + key + ", is recalled by es and milvus");
                            }
                        }else {
                            traceMsg.addEvent("milvus_recalled_not_binded", "");
                        }

                        for (Map.Entry<String, UDFResult> e: sorted) {
                            String pid = e.getKey();
                            UDFResult r = e.getValue();
                            if (r.recalled_by.contains("elasticsearch")) {
                                es_max_score = r.score;
                                break;
                            }
                        }
                        for (Map.Entry<String, UDFResult> e: sorted) {
                            String pid = e.getKey();
                            UDFResult r = e.getValue();
                            if (r.recalled_by.contains("milvus")) {
                                milvus_max_score = r.score;
                                break;
                            }
                        }
                        if (milvus_max_score > es_max_score) {
                            traceMsg.addEvent("milvus_score_bigger_than_es", "milvus max score: " + milvus_max_score + ", es max score: " + es_max_score);
                        } else {
                            traceMsg.addEvent("milvus_score_not_bigger_than_es", "milvus max score: " + milvus_max_score + ", es max score: " + es_max_score);
                        }
                    }
                }else {
                    String msg = "threshold: " + config.sim_threshold + ", current max_score: " + max_score;
                    traceMsg.addEvent("max_score_lower_than_threshold", msg);

                }
            } else {
                traceMsg.addEvent("similarity_result_array_empty", "" + aggregateMessage.similarityResult);
            }
        }
    }

// udf不支持th，使用该函数
// udf不支持的地区都可以使用该函数，从es召回的第一个数据作为被聚合的index，要求es召回的时候采用某种完全匹配的query，一般使用formatted_address、place_type完全匹配的query
    public void bindTHIndex(AggregateMessage aggregateMessage) {
        String key = "";
        TraceMsg traceMsg = aggregateMessage.traceMessage;

        if (aggregateMessage.esDatas.size() == 0) {

            OutputMessage outputMessage = aggregateMessage.outputMessage;
            outputMessage.aggregate_info.index_id = "";

            traceMsg.message_type = "no_binded_index";
            traceMsg.message_content = "no recalled data from es, so no binded index";
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
        } else {
            key = aggregateMessage.esDatas.get(0).getInfo().getPlace_id();

//            traceMsg.message_type = "all_es_data";
//            traceMsg.message_content = GsonUtil.BeanToJson(aggregateMessage.esDatas);
//            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);


            if (null != aggregateMessage.inputMessage.control_info.reverseIndexIds && aggregateMessage.inputMessage.control_info.reverseIndexIds.contains(key)) {
                traceMsg.message_type = "index_is_filtered_by_reverse_ids";
                traceMsg.message_content = key + ": " + aggregateMessage.inputMessage.control_info.reverseIndexIds;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            } else {
                OutputMessage outputMessage = aggregateMessage.outputMessage;
                outputMessage.aggregate_info.index_id = key;

                traceMsg.message_type = "bind_to_index";
                traceMsg.message_content = key;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            }

        }

        return;
    }

    public void bindVNIndex(AggregateMessage aggregateMessage) {
        bindTHIndex(aggregateMessage);
        return;
    }

    //    udf已经支持vn，该逻辑与id相同，单独作为vn的bind函数，为了方便后续再升级
    public void bindVNIndex2(AggregateMessage aggregateMessage) {
        bindIDIndex(aggregateMessage);
        return;
    }

    public void bindPHIndex(AggregateMessage aggregateMessage) {
        bindTHIndex(aggregateMessage);
        return;
    }

    //    udf已经支持ph，该逻辑与id相同，单独作为ph的bind函数，为了方便后续再升级
    public void bindPHIndex2(AggregateMessage aggregateMessage) {
        bindIDIndex(aggregateMessage);
        return;
    }

    public void bindMYIndex(AggregateMessage aggregateMessage) {
        bindTHIndex(aggregateMessage);
        return;
    }

    public void bindBRIndex1(AggregateMessage aggregateMessage) {
        bindTHIndex(aggregateMessage);
        return;
    }

    public void bindBRIndex2(AggregateMessage aggregateMessage) {
        bindIDIndex(aggregateMessage);
        return;
    }

    public void bindTWIndex1(AggregateMessage aggregateMessage) {
        bindTHIndex(aggregateMessage);
        return;
    }
    public void bindSGIndex1(AggregateMessage aggregateMessage) {
        bindTHIndex(aggregateMessage);
        return;
    }

    //    udf已经支持my，该逻辑与id相同，单独作为ph的bind函数，为了方便后续再升级
    public void bindMYIndex2(AggregateMessage aggregateMessage) {
        bindIDIndex(aggregateMessage);
        return;
    }

//    udf已经支持th，该逻辑与id相同，单独作为th的bind函数，为了方便后续再升级
    public void bindTHIndex2(AggregateMessage aggregateMessage) {
        bindIDIndex(aggregateMessage);
        return;
    }

    public ArrayList<String> removeReverseIndex(List<String> reverseIndexIds, Map<String, UDFResult> simResult) {
        Iterator itr = simResult.entrySet().iterator();
        ArrayList<String> removed = new ArrayList<String>(){};
        while(itr.hasNext()){
            Map.Entry<String,Object>e=(Map.Entry<String,Object>)itr.next();
            if(reverseIndexIds !=null
                    &&reverseIndexIds.contains(e.getKey())){
                removed.add(e.getKey());
                itr.remove();
            }
        }
        return removed;
    }

    public void prepareOutput(AggregateMessage aggregateMessage) {

        if (AccessUtil.statLable.equals(aggregateMessage.priority)) {
//            extent output message
            prepareOutputForExtent(aggregateMessage);
        } else {
//            normal pipeline message
            prepareOutputForControl(aggregateMessage);
        }
//        prepareOutputForAccess(aggregateMessage);
    }

    public void prepareOutputForControl(AggregateMessage aggregateMessage) {
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        aggregateMessage.outputMessageJson = null;
        aggregateMessage.outputMessage.send_time = CommonUtil.getTimeStamp();
        String output = GsonUtil.BeanToJson(aggregateMessage.outputMessage);
        aggregateMessage.outputMessageJson = output;

        traceMsg.message_type = "can_send_to_kafka_topic";
        switch (aggregateMessage.priority) {
            case AggregateConst.highLabel:
                traceMsg.message_content = aggregateMessage.priority + ": " + this.config.kafka_output_topic_high;
                break;
            case AggregateConst.midLabel:
                traceMsg.message_content = aggregateMessage.priority + ": " + this.config.kafka_output_topic_mid;
                break;
            case AggregateConst.lowLable:
                traceMsg.message_content = aggregateMessage.priority + ": " + this.config.kafka_output_topic_low;
                break;
            case AccessUtil.statLable:
                traceMsg.message_content = aggregateMessage.priority + ": " + this.config.kafka_output_topic_extent;
                break;
        }

        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        traceMsg.message_type = "can_send_to_kafka_data";
        traceMsg.message_content = output;
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
    }

    public void prepareOutputForExtent(AggregateMessage aggregateMessage) {
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        PPSchema pp = aggregateMessage.pp;

        aggregateMessage.outputMessageJson = null;
        aggregateMessage.outputMessage.send_time = CommonUtil.getTimeStamp();
        aggregateMessage.pp.getExtra_info().put(AggregateConst.pp_extra_key_binded_index, aggregateMessage.outputMessage.aggregate_info.index_id);
        aggregateMessage.pp.getExtra_info().put(AggregateConst.pp_extra_key_from_module, AggregateConst.AGGR_MSG_PRODUCER);
        // aggregateMessage.pp.getExtra_info().replace("ner_result_json", "");
        aggregateMessage.pp.getExtra_info().put("agg_has_error", "" + traceMsg.has_error);
        aggregateMessage.pp.getExtra_info().put("trace_id", "" + traceMsg.trace_id);

//        String ret = GsonUtil.BeanToJson(aggregateMessage.esDatas);
//        pp.getExtra_info().put("es_recall_data", ret);
        pp.getExtra_info().put("udf_result", aggregateMessage.similarityResult);
        List<String> code_list = new ArrayList<>(traceMsg.error_code_set);
        if (code_list.size() > 0) {
            aggregateMessage.pp.getExtra_info().put("agg_error_code_set", code_list.get(0));
        } else {
            aggregateMessage.pp.getExtra_info().put("agg_error_code_set", "");
        }

        switch (aggregateMessage.region) {
            case Region.BR:
            case Region.ID:
            case Region.MY:
            case Region.TH:
            case Region.PH:
            case Region.VN:
                makeBrStatInfo1(aggregateMessage);
                break;
//            case Region.PH:
//                makePhStatInfo1(aggregateMessage);
//                break;
        }


        aggregateMessage.outputMessage.pp_json = GsonUtil.BeanToJson(aggregateMessage.pp);
        String output = GsonUtil.BeanToJson(aggregateMessage.outputMessage);
        aggregateMessage.outputMessageJson = output;

        traceMsg.message_type = "can_send_to_kafka_topic";
        switch (aggregateMessage.priority) {
            case AggregateConst.highLabel:
                traceMsg.message_content = aggregateMessage.priority + ": " + this.config.kafka_output_topic_high;
                break;
            case AggregateConst.midLabel:
                traceMsg.message_content = aggregateMessage.priority + ": " + this.config.kafka_output_topic_mid;
                break;
            case AggregateConst.lowLable:
                traceMsg.message_content = aggregateMessage.priority + ": " + this.config.kafka_output_topic_low;
                break;
            case AccessUtil.statLable:
                traceMsg.message_content = aggregateMessage.priority + ": " + this.config.kafka_output_topic_extent;
                break;
        }

        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        traceMsg.message_type = "can_send_to_kafka_data";
        traceMsg.message_content = output;
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
    }

    // 支持算法BR spx 统计需求 2024-10-25
    public void makeBrStatInfo1(AggregateMessage aggregateMessage) {
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        Gson gson = new Gson();
        Type type = new TypeToken<Map<String, UDFResult>>(){}.getType();
        Map<String, UDFResult> simResult = gson.fromJson(aggregateMessage.similarityResult, type);

        ArrayList<BrData>  brDataList = new ArrayList<>();
        ArrayList<BrData>  allBrDataList = new ArrayList<>(); // 记录所有es召回数据及其udf打分
        int recall_top_size = 10;

        if (simResult==null || simResult.isEmpty()) {

            OutputMessage outputMessage = aggregateMessage.outputMessage;
            outputMessage.aggregate_info.index_id = "";

            int i = 0;
            for (i=0; i<(recall_top_size+1+2); i++) {
                BrData brData = new BrData();
                brDataList.add(brData);
            }

        } else {
            for (Map.Entry<String, UDFResult> e : simResult.entrySet()) {
                e.getValue().index_id = e.getKey();
            }

            ArrayList<String> removed = this.removeReverseIndex(aggregateMessage.inputMessage.control_info.reverseIndexIds, simResult);
            Map<String, Double> es_score_map = new HashMap<String, Double>();
            for (AggregateScore e: aggregateMessage.esDatasScoreListSorted) {
                es_score_map.put(e.place_id, e.es_score);
            }

            if (simResult.size() > 0) {
                ArrayList<Map.Entry<String, UDFResult>> sorted = CommonUtil.sortByValue(simResult);

                // record all es and udf score
                for (int i = 0; i < aggregateMessage.esDatas.size(); i++) {
                    BrData brData = null;
                    double udf_score = -0.1d;
                    IndexESSchema esSchema = aggregateMessage.esDatas.get(i);
                    String index_id = esSchema.getPlace_id();
                    double es_score = es_score_map.getOrDefault(index_id, -0.1);
                    if (simResult.containsKey(index_id)) {
                        udf_score = simResult.get(index_id).score;
                    }
                    brData = new BrData(esSchema.getPlace_id(), esSchema.getAddress().getFormatted_address(), esSchema.getLocation().getLat(), esSchema.getLocation().getLon(), es_score, udf_score);
                    brData.location_confidence= esSchema.getInfo().getLocation_confidence();
                    allBrDataList.add(brData);
                }

                // 统计top 10 for br

                String udfTop1ID = sorted.get(0).getKey();
                UDFResult tmp = sorted.get(0).getValue();
                double udfTop1Score = tmp.score;

                // 针对region为br的数据，如果udf打分top1的score小于5，则需要重新获取udf打分top1
                if (Region.BR.equals(aggregateMessage.region)) {
                    String udfTop1IDOld =  udfTop1ID;
                    double udfTop1ScoreOld = udfTop1Score;
                    int index = getBrUdfTop1(sorted);
                    if (index > 0) {
                        udfTop1ID = sorted.get(index).getKey();
                        udfTop1Score = sorted.get(index).getValue().score;
                    }
                    if (!udfTop1ID.equals(udfTop1IDOld)) {
                        traceMsg.addEvent("br_udf_top1_id_changed", udfTop1IDOld + " -> " + udfTop1ID);
                        traceMsg.addEvent("br_udf_top1_score_changed", udfTop1ScoreOld + " -> " + udfTop1Score);
                    }
                }


                int i = 0;
                BrData udfTop1 = null;
                for (i = 0; i < recall_top_size; i++) {
                    BrData brData = null;
                    if (i >= aggregateMessage.esDatas.size()) {
                        brData = new BrData();
                    } else {
                        double udf_score = -0.1d;
                        IndexESSchema esSchema = aggregateMessage.esDatas.get(i);
                        String index_id = esSchema.getPlace_id();
                        double es_score = es_score_map.getOrDefault(index_id, -0.1);
                        if (simResult.containsKey(index_id)) {
                            udf_score = simResult.get(index_id).score;
                        }
                        brData = new BrData(esSchema.getPlace_id(), esSchema.getAddress().getFormatted_address(), esSchema.getLocation().getLat(), esSchema.getLocation().getLon(), es_score, udf_score);
                        brData.location_confidence= esSchema.getInfo().getLocation_confidence();
                    }
                    brDataList.add(brData);
                }
                // recall_top_size + 1, add 1
                for (IndexESSchema esSchema : aggregateMessage.esDatas) {
                    if (esSchema.getPlace_id().equals(udfTop1ID)) {
                        double es_score = es_score_map.getOrDefault(esSchema.getPlace_id(), -0.1);
                        udfTop1 = new BrData(esSchema.getPlace_id(), esSchema.getAddress().getFormatted_address(), esSchema.getLocation().getLat(), esSchema.getLocation().getLon(), es_score, udfTop1Score);
                        udfTop1.location_confidence = esSchema.getInfo().getLocation_confidence();
                        brDataList.add(udfTop1);
                        break;
                    }
                }

                // recall_top_size + 1 + 2, add two

                if (allBrDataList.size() > 0) {
                    Comparator<BrData> compactor1 = new Comparator<BrData>() {
                        @Override
                        public int compare(BrData recall1, BrData recall2) {
                            if (recall1.location_confidence != recall2.location_confidence){
                                return Integer.compare(recall1.location_confidence,recall2.location_confidence);
                            } else if (recall1.es_score != recall2.es_score) {
                                return Double.compare(recall1.es_score,recall2.es_score);
                            } else return recall1.place_id.compareTo(recall2.place_id);
                        }
                    };
                    BrData res1 = allBrDataList.stream().max(compactor1).get();
                    brDataList.add(res1);

                    Comparator<BrData> compactor2 = new Comparator<BrData>() {
                        @Override
                        public int compare(BrData recall1, BrData recall2) {
                            if (recall1.location_confidence != recall2.location_confidence) {
                                return Integer.compare(recall1.location_confidence, recall2.location_confidence);
                            } else return recall1.place_id.compareTo(recall2.place_id);
                        }
                    };
                    Optional<BrData> resTmp = allBrDataList.stream().filter(e -> e.udf_score >= 0.8).max(compactor2);
                    if (resTmp.isPresent()){
                        BrData res2 = resTmp.get();
                        brDataList.add(res2);
                    } else {
                        BrData brData = new BrData();
                        brDataList.add(brData);
                    }

                } else {
                    BrData brData = new BrData();
                    brDataList.add(brData);
                    brData = new BrData();
                    brDataList.add(brData);
                }


                // 统计top 10 +1 +2 for br done
            }
        }

        String ret = GsonUtil.BeanToJson(brDataList);
        traceMsg.addEvent("pipeline_recall_info", ret);
        aggregateMessage.pp.getExtra_info().put("pipeline_recall_stat_info", ret);
        aggregateMessage.pp.getExtra_info().put("all_recall_and_udf", GsonUtil.BeanToJson(allBrDataList));
    }

    // 针对region为Br的数据，获取udf打分top1时，过滤掉udf score小于等于5 (BadLocation)的
    // 输入为sorted datas list, 返回结果为对应找到的符合条件的udf打分top1 在sorted 中位置索引
    // 第二个输入参数为  ArrayList<Map.Entry<String, UDFResult>> sorted
    public int getBrUdfTop1(ArrayList<Map.Entry<String, UDFResult>> sorted) {
        // 构建place_id到IndexESSchema的映射
        int i = 0;
        for (Map.Entry<String, UDFResult> entry : sorted) {
            UDFResult udfResult = entry.getValue();
            if (udfResult != null && udfResult.score > FillPPSchemaBR.br_confidence.get(FillPPSchemaBR.BadLocation)) {
                return i;
            }
            i++;
        }
        if (i >= sorted.size()) {
            return 0;
        } else {
            return i;
        }
    }



    // 支持算法ph spx 统计需求 2024-11-18
    // https://confluence.shopee.io/pages/viewpage.action?pageId=2535435583
    public void makePhStatInfo1(AggregateMessage aggregateMessage) {
        TraceMsg traceMsg = aggregateMessage.traceMessage;

        ArrayList<BrData>  brDataList = new ArrayList<>();

        // 统计top 10 for br
        Map<String, Double> es_score_map = new HashMap<String, Double>();
        for (AggregateScore e: aggregateMessage.esDatasScoreListSorted) {
            es_score_map.put(e.place_id, e.es_score);
        }
        int i = 0;
        BrData udfTop1 = null;
        for (i = 0; i < 10; i++) {
            BrData brData = null;
            if (i >= aggregateMessage.esDatas.size()) {
                brData = new BrData();
            } else {
                IndexESSchema esSchema = aggregateMessage.esDatas.get(i);
                String index_id = esSchema.getPlace_id();
                double es_score = es_score_map.getOrDefault(index_id, 0.0);
                brData = new BrData(esSchema.getPlace_id(), esSchema.getAddress().getFormatted_address(), esSchema.getLocation().getLat(), esSchema.getLocation().getLon(), es_score, 0.0);
            }
            brDataList.add(brData);
        }

        boolean hasSameFmt = false;
        PPSchema pp = aggregateMessage.pp;
        String fmt = pp.getFormattedAddress(Region.getLangCode(pp.getRegion()));
        for (IndexESSchema esSchema : aggregateMessage.esDatas) {
            if (esSchema.getAddress().getFormatted_address().equals(fmt)) {
                OutputMessage outputMessage = aggregateMessage.outputMessage;
                outputMessage.aggregate_info.index_id = esSchema.getPlace_id();

                traceMsg.addEvent("bind_to_index", esSchema.getPlace_id());
                traceMsg.index_id = esSchema.getPlace_id();

                double es_score = es_score_map.getOrDefault(esSchema.getPlace_id(), 0.0);
                udfTop1 = new BrData(esSchema.getPlace_id(), esSchema.getAddress().getFormatted_address(), esSchema.getLocation().getLat(), esSchema.getLocation().getLon(), es_score, 0.0d);
                brDataList.add(udfTop1);
                hasSameFmt = true;
                break;
            }
        }

        if (!hasSameFmt) {
            // no fmt matched es data， just put empty one
            BrData brData = new BrData();
            brDataList.add(brData);
        }
        // 统计top 10 for br done

        if ("".equals(aggregateMessage.outputMessage.aggregate_info.index_id)) {
            traceMsg.addErrorCode(AggregateConst.SCODE_INDEX_BINDING_SUCCEED_AS_NEW);
        } else {
            traceMsg.error_code_set.clear();
            traceMsg.addErrorCode(AggregateConst.SCODE_INDEX_BINDING_SUCCEED_TO_EXISTED);
        }

        String ret = GsonUtil.BeanToJson(brDataList);
        traceMsg.addEvent("pipeline_recall_stat_info", ret);
        aggregateMessage.pp.getExtra_info().put("pipeline_recall_stat_info", ret);
    }
        


//    只去es召回的前两个，如果fmt address 相同，就下发给access
    public void prepareOutputForAccess(AggregateMessage aggregateMessage) {
        aggregateMessage.outputMessageToAccess = null;
        aggregateMessage.outputMessageToAccessJson = null;
        AggregateConfig config = GsonUtil.GsonToBean(this.config_json, AggregateConfig.class);
        String outputJsonToControl = GsonUtil.BeanToJson(aggregateMessage.outputMessage);
        OutputMessage outputMessageToAccess = GsonUtil.GsonToBean(outputJsonToControl, OutputMessage.class);
        outputMessageToAccess.message_type = AggregateConst.AGGR_MSG_TYPE_INDEX_TO_MERGE;

        TraceMsg traceMsg = aggregateMessage.traceMessage;

        if (aggregateMessage.esDatasScoreListSorted.size() >= 2) {

            AggregateScore score1 = aggregateMessage.esDatasScoreListSorted.get(0);
            AggregateScore score2 = aggregateMessage.esDatasScoreListSorted.get(1);
            String pid1 = score1.place_id;
            String pid2 = score2.place_id;


            IndexESSchema place1 = null, place2 = null;

            for (IndexESSchema place: aggregateMessage.esDatas) {
                if (place.getPlace_id().equals(pid1)) {
                    place1 = place;
                    continue;
                }
                if (place.getPlace_id().equals(pid2)) {
                    place2 = place;
                    continue;
                }
            }

            Boolean hasSameScore = false;
            if (score1.es_score == score2.es_score) {
                traceMsg.message_type = "top2_has_same_score_by_es";
                traceMsg.message_content = score1.place_id + ":" + score1.es_score + ", " + score2.place_id + ":" + score2.es_score;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                hasSameScore = true;
            }

            if (hasSameScore && place1 != null && place2 != null && place1.GetFormattedAddress().equals(place2.GetFormattedAddress())) {
                outputMessageToAccess.aggregate_info_for_access = new AggregateInfoForAccess(pid1, pid2);
                aggregateMessage.outputMessageToAccess = outputMessageToAccess;
                aggregateMessage.outputMessageToAccessJson = GsonUtil.BeanToJson(aggregateMessage.outputMessageToAccess);

                traceMsg.message_type = "prepare_data_for_merge";
//                switch (aggregateMessage.priority) {
//                    case AggregateConst.highLabel:
//                        traceMsg.message_content = aggregateMessage.priority + ": " + this.config.access_kafka_input_topic_high;
//                        break;
//                    case AggregateConst.midLabel:
//                        traceMsg.message_content = aggregateMessage.priority + ": " + this.config.access_kafka_input_topic_mid;
//                        break;
//                    case AggregateConst.lowLable:
//                        traceMsg.message_content = aggregateMessage.priority + ": " + this.config.access_kafka_input_topic_low;
//                        break;
//                }
//                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
//
//                traceMsg.message_type = "send_merge_index_msg_to_access";
                traceMsg.message_content = aggregateMessage.outputMessageToAccessJson;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            }
        }
    }

    // 如果有算法打分，就把算法打分的最高分2个进行检查，如果分值高且fmt address相同，下发给access （目前不使用这个逻辑： 20230630）
    public void prepareOutputForAccess1(AggregateMessage aggregateMessage) {
        aggregateMessage.outputMessageToAccess = null;
        aggregateMessage.outputMessageToAccessJson = null;
        AggregateConfig config = GsonUtil.GsonToBean(this.config_json, AggregateConfig.class);
        String outputJsonToControl = GsonUtil.BeanToJson(aggregateMessage.outputMessage);
        OutputMessage outputMessageToAccess = GsonUtil.GsonToBean(outputJsonToControl, OutputMessage.class);
        outputMessageToAccess.message_type = AggregateConst.AGGR_MSG_TYPE_INDEX_TO_MERGE;

        TraceMsg traceMsg = aggregateMessage.traceMessage;

        if (aggregateMessage.algoScoreListSorted.size() >= 2) {

            AggregateScore score1 = aggregateMessage.algoScoreListSorted.get(0);
            AggregateScore score2 = aggregateMessage.algoScoreListSorted.get(1);
            String pid1 = score1.place_id;
            String pid2 = score2.place_id;


            IndexESSchema place1 = null, place2 = null;

            for (IndexESSchema place: aggregateMessage.esDatas) {
                if (place.getPlace_id().equals(pid1)) {
                    place1 = place;
                    continue;
                }
                if (place.getPlace_id().equals(pid2)) {
                    place2 = place;
                    continue;
                }
            }

            Boolean hasSameScore = false;
            if (score1.calSimilarityByMap && score2.calSimilarityByMap && score1.sim_score > 0 && score1.sim_score == score2.sim_score) {
                if (score1.sim_score > 0.9) {
                    hasSameScore = true;
                    traceMsg.message_type = "top2_has_same_score_by_map_similarity_high";
                    traceMsg.message_content = score1.place_id + ":" + score1.sim_score + ", " + score2.place_id + ":" + score2.sim_score;;
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                } else {
                    traceMsg.message_type = "top2_has_same_score_by_map_similarity_low";
                    traceMsg.message_content = score1.place_id + ":" + score1.sim_score + ", " + score2.place_id + ":" + score2.sim_score;
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                }

            }
            if (!score1.calSimilarityByMap && !score2.calSimilarityByMap && score1.es_score == score2.es_score) {
                traceMsg.message_type = "top2_has_same_score_by_es";
                traceMsg.message_content = score1.place_id + ":" + score1.es_score + ", " + score2.place_id + ":" + score2.es_score;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                hasSameScore = true;
            }

            if (hasSameScore && place1 != null && place2 != null && place1.GetFormattedAddress().equals(place2.GetFormattedAddress())) {
                outputMessageToAccess.aggregate_info_for_access = new AggregateInfoForAccess(pid1, pid2);
                aggregateMessage.outputMessageToAccess = outputMessageToAccess;
                aggregateMessage.outputMessageToAccessJson = GsonUtil.BeanToJson(aggregateMessage.outputMessageToAccess);

                traceMsg.message_type = "send_to_kafka_topic_for_access";
                switch (aggregateMessage.priority) {
                    case AggregateConst.highLabel:
                        traceMsg.message_content = aggregateMessage.priority + ": " + this.config.access_kafka_input_topic_high;
                        break;
                    case AggregateConst.midLabel:
                        traceMsg.message_content = aggregateMessage.priority + ": " + this.config.access_kafka_input_topic_mid;
                        break;
                    case AggregateConst.lowLable:
                        traceMsg.message_content = aggregateMessage.priority + ": " + this.config.access_kafka_input_topic_low;
                        break;
                }
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                traceMsg.message_type = "send_merge_index_msg_to_access";
                traceMsg.message_content = aggregateMessage.outputMessageToAccessJson;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            }
        }
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
//        default env is test
//        config = AggregateConfig.getInstance(this.isTestEnv);
        hbase = new HbaseUtil(config.hbase_security_passwd, this.isTestEnv);

    }

    @Override
    public void close() throws Exception {
        super.close();
        if (hbase != null) {
            hbase.close();
            logger.info("recall pp end success");
        }
    }
}



