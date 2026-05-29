package com.shopee.map.aggregate;

import co.elastic.clients.elasticsearch.ElasticsearchAsyncClient;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import com.shopee.map.schema.IndexESSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.ESUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;
import java.util.function.Supplier;
import java.util.Collection;


public class RecallESProcessFunctionAsync extends RichAsyncFunction<AggregateMessage, Tuple2<AggregateMessage, AggregateMessage>> {

    public AggregateConfig config;
    static ElasticsearchAsyncClient es;
    private static final Logger logger= LoggerFactory.getLogger(RecallProcessFunction.class);
    private static final Executor executor = Executors.newFixedThreadPool(100);
    Boolean isTestEnv;

    public RecallESProcessFunctionAsync(Boolean isTestEnv, AggregateConfig conf) {
        this.isTestEnv = isTestEnv;
        this.config = conf;
    }

    @Override
    public void timeout(AggregateMessage aggregateMessage, ResultFuture<Tuple2<AggregateMessage, AggregateMessage>> resultFuture) throws Exception {
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        traceMsg.message_type = "es_async_query_timeout";
        traceMsg.message_content = resultFuture.toString();
        traceMsg.has_error = true;
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
        traceMsg.addErrorCode(AggregateConst.ECODE_ES_TIMEOUT);

        resultFuture.complete(Collections.singleton(new Tuple2<>(aggregateMessage, aggregateMessage)));

    }

    @Override
    public void asyncInvoke (AggregateMessage aggregateMessage, final ResultFuture<Tuple2<AggregateMessage, AggregateMessage>> resultFuture) throws Exception {
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        traceMsg.message_type = "es_query_async";
        traceMsg.message_content = "async call es";
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        final Future<SearchResponse<IndexESSchema>> future  = RecallAsync.recallByPP(aggregateMessage, es, aggregateMessage.pp, aggregateMessage.region, this.config.es_recall_size, traceMsg, config);
        CompletableFuture.supplyAsync(new Supplier<AggregateMessage>() {

            @Override
            public AggregateMessage get() {
                ArrayList<IndexESSchema> recalledESData = new ArrayList<>();
                ArrayList<AggregateScore> scoreList = new ArrayList<>();
                if (future == null) {
                    return aggregateMessage;
                }
                try {
                    SearchResponse<IndexESSchema> response = future.get();

                    long took = response.took();
                    traceMsg.query_es_time = took;
                    traceMsg.addEvent("es_query_async_took", "" + took);
//                    traceMsg.addEvent("es_query_response", "" + response.hits());

                    if (response.shards().failed().intValue() > 0) {
                        traceMsg.has_error = true;
                        traceMsg.addEvent("es_has_failed_shards", "es_failed_shards_number: " + response.shards().failed().toString());
                        traceMsg.addErrorCode(AggregateConst.ECODE_ES_EXCEPTION_FAILED_SHARDS);
                    }
                    for (Hit<IndexESSchema> hit : response.hits().hits()) {
                        IndexESSchema tmp = hit.source();
                        aggregateMessage.esDatas.add(hit.source());
                        aggregateMessage.esDatasScoreListSorted.add(new AggregateScore(hit.source().getPlace_id(), hit.score()));
                        aggregateMessage.esRecalledIndexIds.add(hit.source().getPlace_id());
                    }


                    if (aggregateMessage.esDatas.size()>0) {
                        traceMsg.addEvent("es_recall_data_len", "" + aggregateMessage.esDatas.size());
//                        traceMsg.addEvent("es_recall_score_list", GsonUtil.BeanToJson(aggregateMessage.esDatasScoreListSorted));
                    } else {
                        aggregateMessage.esRecallEmpty = true;
                        traceMsg.addEvent("es_recall_no_data", "");
                    }


//                    traceMsg.message_type = "es_response";
//                    traceMsg.message_content = response.toString();
//                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                } catch (Exception e) {
                    // Normally handled explicitly.
                    traceMsg.has_error = true;
                    traceMsg.addEvent("es_async_query_exception", CommonUtil.getStackTrace(e));
                    traceMsg.addErrorCode(AggregateConst.ECODE_ES_EXCEPTION);
                }

                return aggregateMessage;

            }
        }, executor).thenAccept((AggregateMessage aggregateMsg) -> {
            try {
                resultFuture.complete(Collections.singleton(new Tuple2<>(aggregateMsg, aggregateMsg)));
            } catch (Exception e) {
                String errorMsg = CommonUtil.getStackTrace(e);
                logger.error("Error completing async result in RecallESProcessFunctionAsync", errorMsg);
                // Fallback: Complete exceptionally to prevent stuck futures
                if (aggregateMsg != null) {
                    aggregateMsg.traceMessage.has_error = true;
                    aggregateMsg.traceMessage.addEvent("es_async_query_exception", errorMsg);
                    aggregateMsg.traceMessage.addErrorCode(AggregateConst.ECODE_ES_EXCEPTION);
                    resultFuture.complete(Collections.singleton(new Tuple2<>(aggregateMsg, aggregateMsg)));
                } else {
                    logger.error("Error completing async result in RecallESProcessFunctionAsync, aggregateMsg is null");
                }
                
            }
        });

    }


    @Override
    public void open(Configuration parameters) throws Exception {
//        super.open(parameters);
//        default env is test
//        config = AggregateConfig.getInstance(this.isTestEnv);
        es = ESUtil.getAsyncESClient(this.config.es_user, this.config.es_passwd, this.config.es_domain, this.config.es_port);
        TraceMsg trace = TraceMsg.newAggregateTraceMsg();
        trace.version = "aggregate_running_" + CommonUtil.getTodayString();
        if (es == null) {
            trace.addEvent("init_es_async_client_failed", "");

        }else {
            trace.addEvent("init_es_async_client_succeed", es.toString());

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
}

