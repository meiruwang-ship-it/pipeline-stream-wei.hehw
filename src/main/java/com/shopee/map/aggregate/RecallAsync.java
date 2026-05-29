package com.shopee.map.aggregate;

import co.elastic.clients.elasticsearch.ElasticsearchAsyncClient;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import com.shopee.map.schema.IndexESSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.awt.event.ActionEvent;
import java.awt.event.ActionListener;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;

public class RecallAsync {

    private static final Logger logger= LoggerFactory.getLogger(RecallAsync.class);

    public static Future<SearchResponse<IndexESSchema>>  recallByPP(AggregateMessage aggregateMessage, ElasticsearchAsyncClient es, PPSchema pp, String region, int recallSizeArg, TraceMsg traceMsg, AggregateConfig config) {

        try {

            if (region.equals(Region.PH_RISK)) {
                if ("".equals(pp.getPartialFormattedAddress(Region.getLangCode(Region.PH_RISK)))) {
                    ArrayList<IndexESSchema> recalledESData = new ArrayList<>();
                    ArrayList<AggregateScore> scoreList = new ArrayList<>();
                    aggregateMessage.esDatas = recalledESData;
                    aggregateMessage.esDatasScoreListSorted = scoreList;
                    aggregateMessage.esRecallEmpty = true;
                    traceMsg.message_type = "es_recall_skip_because_partialFormattedAddress_is_empty";
                    traceMsg.message_content = "";
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                    return null;
                }
            }

            String index = Recall.getIndex(region,config);
            int recallSize = recallSizeArg;
            if (AccessUtil.statLable.equals(aggregateMessage.priority)) {
//                如果是扩展通道的处理数据，从pp中获取index和size
                index = Recall.getEsIndexFromPP(pp);
                recallSize = Recall.getEsRecallNumFromPP(pp);
                traceMsg.addEvent("get_es_config_from_pp", "index: " + index + ", recall_size: " + recallSize);
                String pfmt = pp.getPartialFormattedAddress(Region.getLangCode(Region.PH));
                if ("".equals(pfmt)) {
                    pp.getExtra_info().put("pfmt_is_empty", "" + true);
                    traceMsg.addEvent("pfmt_is_empty", "" + true);
                }
            }

            SearchResponse<IndexESSchema> search = null;
            Date date1 = new Date();
            //This method returns the time in millis
//            SearchRequest request = getRequest(pp, index, recallSize);
//            SearchRequest request = getRegionRequest(region, pp, index, recallSize);

            // for test data analysis
//            String pfmt = pp.getPartialFormattedAddress(Region.getLangCode(pp.getRegion()));
//            if (pfmt.equals("")) {
//                traceMsg.addEvent("pp_pfmt_empty", pfmt);
//            }else {
//                traceMsg.addEvent("pp_pfmt_not_empty", pfmt);
//            }
//            String raw = pp.getRawAddress();
//            String ner_json = pp.getExtra_info().get("ner_result_json");
//            traceMsg.addEvent("pp_raw_ner", raw + ", ner_json: " + ner_json);
//            traceMsg.index_id = raw + ", ner_json: " + ner_json;
//            String ad4 = pp.getAdmin4();
//            if (raw.toLowerCase().equals(ad4.toLowerCase())) {
//                traceMsg.addEvent("pp_raw_equal_ad4", "raw: " + raw + ", ad4: " + ad4);
//            }

            SearchRequest request = Recall.getRegionRequest(region, pp, index, recallSize, traceMsg);
            String queryJson = request.toString();
            traceMsg.addEvent("recall_es_async_request", queryJson);
            aggregateMessage.pp.getExtra_info().put("es_query", queryJson);
            String house_number = pp.GetHouseNum();
            if ("".equals(house_number)) {
                traceMsg.addEvent("es_query_not_has_house_number", house_number);
            } else {
                traceMsg.addEvent("es_query_has_house_number", house_number);
            }
            long timeMilli1 = date1.getTime();

            CompletableFuture<SearchResponse<IndexESSchema>> future = es.search(request, IndexESSchema.class);

            Date date2 = new Date();
            //This method returns the time in millis
            long timeMilli12 = date2.getTime();
            long diff = timeMilli12 - timeMilli1;

            traceMsg.message_type = "es_send_async_request_time";
            traceMsg.message_content = diff + "";
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

            return future;


        } catch (Exception e) {
            traceMsg.message_type = "es_async_query_exception";
            traceMsg.message_content = CommonUtil.getStackTrace(e);
            traceMsg.has_error = true;
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            traceMsg.addErrorCode(AggregateConst.ECODE_ES_EXCEPTION);
            return null;
        }
    }
}
