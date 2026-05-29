package com.shopee.map.aggregate;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.ESUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

public class RecallESProcessFunction extends RichFlatMapFunction<AggregateMessage, AggregateMessage> {

    public AggregateConfig config;
    static ElasticsearchClient es;
    private static final Logger logger= LoggerFactory.getLogger(RecallProcessFunction.class);
    Boolean isTestEnv;

    public RecallESProcessFunction(Boolean isTestEnv, AggregateConfig conf) {
        this.isTestEnv = isTestEnv;
        config = conf;
    }

    @Override
    public void flatMap(AggregateMessage aggregateMessage, Collector<AggregateMessage> collector) {
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        long startTime = Instant.now().toEpochMilli();
        try {
            if (!aggregateMessage.traceMessage.has_error) {
                PPSchema pp = aggregateMessage.pp;
                if (pp == null || pp.getPp_id() == null || "".equals(pp.getPp_id())) {
                    traceMsg.has_error = true;
                    traceMsg.message_type = "pp_should_exist_but_not";
                    traceMsg.message_content = GsonUtil.BeanToJson(pp);
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                    traceMsg.addErrorCode(AggregateConst.ECODE_PP_NOT_FOUND);
                } else {
                    RecallResult recallResult = Recall.recallByPP(aggregateMessage, es, pp, aggregateMessage.region, config.es_recall_size, traceMsg, config);
                    aggregateMessage.esDatas = recallResult.esDataList;
                    aggregateMessage.esDatasScoreListSorted = recallResult.esDataScoreList;
                    if (aggregateMessage.esDatas.size() == 0) {
                        aggregateMessage.esRecallEmpty = true;
                        traceMsg.message_type = "es_recall_no_data";
                        traceMsg.message_content = "";
                        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                    }
                    traceMsg.message_type = "es_recall_score_list";
                    traceMsg.message_content = GsonUtil.BeanToJson(aggregateMessage.esDatasScoreListSorted);
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                    if (aggregateMessage.esDatas.size()>1) {
                        traceMsg.message_type = "es_recall_multiple_data";
                        traceMsg.message_content = "";
                        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                    }

                }
            } else {
                traceMsg.message_type = "recall_es_skipped";
                traceMsg.message_content = "there are error, skip recall es process";
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            }
        } catch (Exception e) {
            traceMsg.has_error = true;
            traceMsg.message_type = "recall_es_exception";
            String ExceptionStackMsg = CommonUtil.getStackTrace(e);
            traceMsg.message_content = ExceptionStackMsg;
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            traceMsg.addErrorCode(AggregateConst.ECODE_RECALL_ES_EXCEPTION);

            traceMsg.message_type = AggregateConst.ERROR_TYPE_SET_ERROR;
            traceMsg.message_content = this.getClass().toString();
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
        }
        traceMsg.recall_es_time = Instant.now().toEpochMilli() - startTime;
        collector.collect(aggregateMessage);

    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
//        default env is test
//        config = AggregateConfig.getInstance(this.isTestEnv);
        es = ESUtil.getESClient(config.es_user, config.es_passwd, config.es_domain, config.es_port);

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
        super.close();
        es.shutdown();
        logger.info("recall es success");
    }
}

