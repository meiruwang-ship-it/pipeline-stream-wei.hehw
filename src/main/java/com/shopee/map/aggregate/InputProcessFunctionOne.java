package com.shopee.map.aggregate;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceEvent;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.ESUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.concurrent.CopyOnWriteArrayList;

public class InputProcessFunctionOne extends RichFlatMapFunction<String, Tuple5<AggregateMessage, String, String, String, String>> {

    private static final Logger logger= LoggerFactory.getLogger(InputProcessFunctionOne.class);
    long last_start_counting_time;
    long processed_num_in_10s;
    int control_num_in_10s;
    TraceMsg traceMsg;
    String priority;
    public AggregateConfig config;
    Boolean isTestEnv;
    static com.shopee.map.fusion.HbaseUtil hbase;
    static ElasticsearchClient es;
    RecallProcessFunction recallProcessFunction;



    public InputProcessFunctionOne(String priority, int processNumInTenSeconds, Boolean isTestEnv, AggregateConfig conf) {
        String msg = "init_InputProcessFunctionNew: " + priority + ", address: " + this.hashCode();
        logger.error(msg);
        this.priority = priority;
        this.control_num_in_10s = processNumInTenSeconds;
        this.last_start_counting_time = System.currentTimeMillis();
        this.processed_num_in_10s = 0;
        this.traceMsg = TraceMsg.newAggregateTraceMsg();
        this.traceMsg.version = "aggregate_running_" + CommonUtil.getTodayString();
        this.isTestEnv = isTestEnv;
        config = conf;
        recallProcessFunction = new RecallProcessFunction(this.isTestEnv, config, true, false);
    }

    @Override
    public void flatMap(String inputMsg, Collector<Tuple5<AggregateMessage, String, String, String, String>> collector) {
        AggregateMessage aggregateMessage;
        aggregateMessage = this.parseInput(inputMsg);
        if (aggregateMessage != null) {
            aggregateMessage = recallPP(aggregateMessage);
            aggregateMessage = recallES(aggregateMessage);
            Tuple5<AggregateMessage, String, String, String, String> resultTuple5;

            resultTuple5 = genAlgoInput(aggregateMessage);
            collector.collect(resultTuple5);
        }

    }

    public AggregateMessage parseInput(String inputMsg) {
        String msg = "receiver_msg: " + inputMsg;
        logger.error(msg);
        AggregateMessage aggregateMessage;
        try {

            if (control_num_in_10s > 0) {
//                默认为-1，不限速。如果在命令行中设置了改参数，才会进行限速
                long current_ms = System.currentTimeMillis();
                if (current_ms - last_start_counting_time >= 10*1000) {
//                超过了10s的间隔，需要重置
                    last_start_counting_time = current_ms;
                    processed_num_in_10s = 0;
                }else {
//                在10s的时间间隔内
                    processed_num_in_10s ++;
                    if (processed_num_in_10s > control_num_in_10s) {
                        long diff =10*1000 - (current_ms - last_start_counting_time);
                        traceMsg.addEvent("exceed_control_num_in_10s", "will sleep ms: " + diff);
                        Thread.sleep(diff);
                        traceMsg.addEvent("exceed_control_num_in_10s", "wake up");
                        traceMsg.writeEvents();
//                        traceMsg.event_list = new ArrayList<TraceEvent>();
                        traceMsg.event_list = new CopyOnWriteArrayList<TraceEvent>();
                        last_start_counting_time = System.currentTimeMillis();
                        processed_num_in_10s = 1;
                    }
                }
            }


            long startTime = Instant.now().toEpochMilli();
            aggregateMessage = new AggregateMessage(inputMsg, this.priority);
            if (!aggregateMessage.traceMessage.has_error) {
                if (AggregateConst.CONTROL_MSG_PRODUCER.equals(aggregateMessage.rawInputMessage.producer)) {
                    TraceMsg traceMsg = aggregateMessage.traceMessage;
                    traceMsg.message_type = "message_producer_check_succeed";
                    traceMsg.message_content = aggregateMessage.rawInputMessage.producer;
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                } else {
                    TraceMsg traceMsg = aggregateMessage.traceMessage;
                    traceMsg.has_error = true;
                    traceMsg.message_type = "message_producer_check_failed";
                    traceMsg.message_content = aggregateMessage.rawInputMessage.producer + ": " + aggregateMessage.rawInputMessage.producer;
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                    traceMsg.addErrorCode(AggregateConst.ECODE_PRODUCER_CHECK_FAILED);

                    traceMsg.message_type = AggregateConst.ERROR_TYPE_SET_ERROR;
                    traceMsg.message_content = this.getClass().toString();
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                }
            }
            aggregateMessage.traceMessage.input_process_time = Instant.now().toEpochMilli() - startTime;
            return aggregateMessage;
        } catch (Exception e) {
            logger.error("bad_input: \ninput: " + inputMsg + "\nexception: " + e.toString());
            traceMsg.raw_message = inputMsg;
            traceMsg.has_error = true;
            traceMsg.addErrorCode(AggregateConst.ECODE_INPUT_PROCESS_EXCEPTION);

            traceMsg.message_type = "transform_input_msg_exception";
            traceMsg.message_content = CommonUtil.getStackTrace(e);
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            traceMsg.writeEvents();
            return null;
        }
    }

    public AggregateMessage recallPP(AggregateMessage aggregateMessage) {
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        long startTime = Instant.now().toEpochMilli();
        try {
            if (!aggregateMessage.traceMessage.has_error) {

                if (AccessUtil.TestAGGModule.equals(aggregateMessage.rawInputMessage.message_type)) {
//                    aggregate test, received message is generated by AggregateInputGenerator
                    PPSchema pp = GsonUtil.GsonToBean(aggregateMessage.rawInputMessage.raw_msg, PPSchema.class);
                    aggregateMessage.pp = pp;

                    traceMsg.message_type = "pp_read_from_kafka_message";
                    traceMsg.message_content = GsonUtil.BeanToJson(pp);
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

                    return aggregateMessage;
                }

                PPSchema pp = hbase.readFromPPTable(aggregateMessage.inputMessage.pp_id, aggregateMessage.region, traceMsg);
                aggregateMessage.pp = pp;
                if (pp == null || pp.getPp_id() == null || "".equals(pp.getPp_id())) {
                    traceMsg.has_error = true;
                    traceMsg.message_type = "pp_not_found";
                    traceMsg.message_content = GsonUtil.BeanToJson(pp);
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                    traceMsg.addErrorCode(AggregateConst.ECODE_PP_NOT_FOUND);

                    traceMsg.message_type = AggregateConst.ERROR_TYPE_SET_ERROR;
                    traceMsg.message_content = this.getClass().toString();
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                } else {
                    traceMsg.message_type = "pp_found";
                    traceMsg.message_content = GsonUtil.BeanToJson(pp);
                    traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                }
            } else {
                traceMsg.message_type = "recall_pp_skipped";
                traceMsg.message_content = "there are error, skip recall pp process";
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            }
        } catch (Exception e) {
            traceMsg.has_error = true;
            traceMsg.message_type = "recall_pp_exception";
            String ExceptionStackMsg = CommonUtil.getStackTrace(e);
            traceMsg.message_content = ExceptionStackMsg;
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            traceMsg.addErrorCode(AggregateConst.ECODE_RECALL_PP_EXCEPTION);

            traceMsg.message_type = AggregateConst.ERROR_TYPE_SET_ERROR;
            traceMsg.message_content = this.getClass().toString();
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
        }
        traceMsg.recall_pp_time = Instant.now().toEpochMilli() - startTime;
        return aggregateMessage;
    }

    public AggregateMessage recallES(AggregateMessage aggregateMessage) {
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
                    RecallResult recallResult = Recall.recallByPP(null, es, pp, aggregateMessage.region, config.es_recall_size, traceMsg, config);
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
        return aggregateMessage;
    }

    public Tuple5<AggregateMessage, String, String, String, String> genAlgoInput(AggregateMessage aggregateMessage) {
        String region = aggregateMessage.region;
        TraceMsg traceMsg = aggregateMessage.traceMessage;
        long startTime = Instant.now().toEpochMilli();
        ArrayList<String> result = new ArrayList<>();
        String ppJson = "{}";
        String esJson = "[]";
        result.add(ppJson);
        result.add(esJson);
        try {
            if (!aggregateMessage.traceMessage.has_error) {
                switch (aggregateMessage.region) {
                    case Region.ID:
                        result = this.recallProcessFunction.genIDPreparedJson(aggregateMessage);
                        break;
                    case Region.TH:
                        result = this.recallProcessFunction.genTHPreparedJson(aggregateMessage);
                        break;
                    case Region.MY:
                        result = this.recallProcessFunction.genMYPreparedJson(aggregateMessage);
                        break;
                    case Region.VN:
                        result = this.recallProcessFunction.genVNPreparedJson(aggregateMessage);
                        break;
                    case Region.PH:
                    case Region.PH_RISK:
                        result = this.recallProcessFunction.genPHPreparedJson(aggregateMessage);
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

        traceMsg.message_type = "data_to_udf_pp";
        traceMsg.message_content = ppJson;
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
        traceMsg.message_type = "data_to_udf_es";
        traceMsg.message_content = esJson;
        traceMsg.addEvent(traceMsg.message_type, "");
        traceMsg.message_type = "data_to_udf_region";
        traceMsg.message_content = region;
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        traceMsg.recall_process_time = Instant.now().toEpochMilli() - startTime;
        traceMsg.call_udf_time = Instant.now().toEpochMilli();
        String region_to_udf = region;
        if (Region.PH_RISK.equals(aggregateMessage.region)) {
            region_to_udf = Region.PH;
        }
        return new Tuple5<>(aggregateMessage, ppJson, esJson, region_to_udf, region);
    }




    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
//        default env is test
//        config = AggregateConfig.getInstance(this.isTestEnv);
        hbase = new com.shopee.map.fusion.HbaseUtil(config.hbase_security_passwd, this.isTestEnv);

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
        if (hbase != null) {
            hbase.close();
            logger.info("recall pp end success");
        }
        if (es != null) {
            es.shutdown();
            logger.info("recall es success");
        }


    }

}
