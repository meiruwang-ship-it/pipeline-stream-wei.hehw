package com.shopee.map.aggregate;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import com.shopee.map.schema.IndexESSchema;
import com.shopee.map.schema.IndexSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.*;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;

public class RecallMilvusProcessFunction extends RichFlatMapFunction<AggregateMessage, AggregateMessage> {

    public AggregateConfig config;
    static ElasticsearchClient es;
    private static final Logger logger= LoggerFactory.getLogger(RecallProcessFunction.class);
    Boolean isTestEnv;
    public com.shopee.map.fusion.HbaseUtil hbase;

    public RecallMilvusProcessFunction(Boolean isTestEnv, AggregateConfig conf) {
        this.isTestEnv = isTestEnv;
        config = conf;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
//        super.open(parameters);
//        default env is test
//        config = AggregateConfig.getInstance(this.isTestEnv);
        es = ESUtil.getESClient(this.config.es_user, this.config.es_passwd, this.config.es_domain, this.config.es_port);
        TraceMsg trace = TraceMsg.newAggregateTraceMsg();
        trace.version = "aggregate_running_" + CommonUtil.getTodayString();
        if (es == null) {
            trace.addEvent("init_es_client_failed", "");

        }else {
            trace.addEvent("init_es_client_succeed", es.toString());

        }
        trace.writeEvents();

    }

    @Override
    public void close() throws Exception {
//        super.close();
        if (es != null) {
            es.shutdown();
        }
        logger.info("recall es success");
    }

    @Override
    public void flatMap(AggregateMessage aggregateMessage, Collector<AggregateMessage> collector) {
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        try {
            if (!config.enable_vector) {
                traceMsg.addEvent("enable_vector_false", "");
                collector.collect(aggregateMessage);
                return;
            }

            if (config.enable_vector_region.containsKey(aggregateMessage.region) && config.enable_vector_region.get(aggregateMessage.region)) {
                traceMsg.addEvent("region_support_vector", "" + config.enable_vector_region);
            } else {
                traceMsg.addEvent("region_not_support_vector", "" + config.enable_vector_region);
                aggregateMessage.needRecallMilvus = false;
                collector.collect(aggregateMessage);
                return;
            }

            if (aggregateMessage.outputMessage.aggregate_info.index_id.length() > 0) {
                traceMsg.addEvent("no_need_to_recall_milvus", "binded index: " + aggregateMessage.outputMessage.aggregate_info.index_id);
                aggregateMessage.needRecallMilvus = false;
                collector.collect(aggregateMessage);
                return;
            }
            traceMsg.addEvent("need_recall_milvus", "");
            aggregateMessage.needRecallMilvus = true;
            traceMsg.addEvent("enable_vector_true", "");
            if (!aggregateMessage.traceMessage.has_error) {
////                if es has recalled data, no need do milvus recall
//                if (aggregateMessage.esRecalledIndexIds.size() > 0) {
//                    aggregateMessage.traceMessage.addEvent("do_not_need_recall_milvus", "");
//                    collector.collect(aggregateMessage);
//                    return;
//                } else {
//                    aggregateMessage.traceMessage.addEvent("do_need_recall_milvus", "");
//                }

                PPSchema pp = aggregateMessage.pp;
                String vector_json = pp.getExtra_info().getOrDefault("pp_vector_list_json", "[]");
                List<Float> vector = GsonUtil.GsonToBean(vector_json, List.class);
                if (vector == null || vector.isEmpty()) {
                    traceMsg.addEvent("pp_vector_is_empty", vector_json);
                    traceMsg.addErrorCode(AggregateConst.ECODE_PP_NOT_FOUND);
                    collector.collect(aggregateMessage);
                    return;
                } else {
//                    recall by milvus
                    traceMsg.addEvent("pp_vector_not_empty", vector_json);
                    long startTime = Instant.now().toEpochMilli();
                    HashMap<String, String> recalledIndexes = MilvusUtil.search(aggregateMessage.region, vector, pp.getAdmin3(), traceMsg, this.isTestEnv);
                    long endTime = Instant.now().toEpochMilli();
//                    traceMsg.recall_es_time = endTime - startTime;
                    traceMsg.addEvent("milvus_search_millisecond", "" + (endTime - startTime));
                    if (recalledIndexes.isEmpty()) {
                        traceMsg.addEvent("milvus_recall_empty", "size: 0");
                        collector.collect(aggregateMessage);
                        return;
                    }
                    traceMsg.addEvent("milvus_recall_not_empty", "size: " + recalledIndexes.size());
                    HashMap<String, String> existedIndexMap = new HashMap<>();
                    for (IndexESSchema e : aggregateMessage.esDatas) {
                        existedIndexMap.put(e.getPlace_id(), e.getPlace_id());
                    }
                    List<String> sameIds = new ArrayList<>();
                    List<String> notSameIds = new ArrayList<>();
                    for ( Map.Entry<String, String> entry : recalledIndexes.entrySet()) {
//                        IndexSchema index = null;
                        String indexID = entry.getKey();
//                        String indexJson = entry.getValue();
//                        if (indexJson == null || "".equals(indexJson)) {
////                            poi json is "" from milvus (which means poi json is more than 65535)
//                            traceMsg.addEvent("milvus_poi_json_empty", "need to read index data from hbase");
////                            index = hbase.readFromIndexTable(indexID, aggregateMessage.region, traceMsg);
//                            esBatchSearchIDs.add(indexID);
//                        } else {
////                            poi json is not empty from milvus
//                            traceMsg.addEvent("milvus_poi_json_exist", indexJson);
//                            index = GsonUtil.GsonToBean(indexJson, IndexSchema.class);
//                        }

                        aggregateMessage.vectorRecalledIndexIds.add(indexID);
                        if (existedIndexMap.containsKey(indexID)) {
                            sameIds.add(indexID);
                            continue;
                        } else {
                            notSameIds.add(indexID);
                        }
                    }

                    traceMsg.addEvent("ids_has_been_recalled_by_es", "size: " + sameIds.size());
                    traceMsg.addEvent("ids_has_not_been_recalled_by_es", "size: " + notSameIds.size());

                    if (!notSameIds.isEmpty()) {
//                    query es to get the vector recalled index data
                        traceMsg.addEvent("milvus_to_recall_es_ids", "" + notSameIds);
                        Recall.batchRequestByIndexID(aggregateMessage, es, Recall.getIndex(aggregateMessage.region, config), notSameIds, traceMsg);
                        if (aggregateMessage.vectorEsDatas.isEmpty()) {
                            traceMsg.addEvent("vector_es_recalled_data_empty", "should check");
                            aggregateMessage.vectorRecallEmpty = true;
                        }else {
                            aggregateMessage.vectorRecallEmpty = false;
                            traceMsg.addEvent("vector_es_recalled_data_not_empty", "size: " + aggregateMessage.vectorEsDatas.size());
//                            traceMsg.addEvent("vector_es_recalled_data_detail", GsonUtil.BeanToJson(aggregateMessage.vectorEsDatas));
                        }
                    }

                }

            } else {
                traceMsg.addEvent("recall_milvus_skipped", "there are error, skip recall milvus process");
            }
        } catch (Exception e) {
            traceMsg.addEvent("recall_milvus_process_exception", CommonUtil.getStackTrace(e));

        }
//        if (aggregateMessage.vectorRecalledIndexIds.size() > 0) {
// just for test delete operation
//            String indexID = aggregateMessage.vectorRecalledIndexIds.get(0);
//            boolean ret = MilvusUtil.delete(aggregateMessage.region, indexID, traceMsg);
//            traceMsg.addEvent("delete_milvus_vector_result", "delete succeed? " + ret);
//        }
        collector.collect(aggregateMessage);

    }
}

