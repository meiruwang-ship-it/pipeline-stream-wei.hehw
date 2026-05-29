package com.shopee.map.aggregate;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceEvent;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;


public class InputProcessFunctionNew implements FlatMapFunction<String, AggregateMessage> {

    private static final Logger logger= LoggerFactory.getLogger(InputProcessFunctionNew.class);
    long last_start_counting_time;
    long processed_num_in_10s;
    int control_num_in_10s;
    TraceMsg traceMsg;
    String priority;
    boolean isTestEnv;

    public InputProcessFunctionNew(String priority, int processNumInTenSeconds, boolean isTestEnv) {
        String msg = "init_InputProcessFunctionNew: " + priority + ", address: " + this.hashCode();
        logger.error(msg);
        this.priority = priority;
        this.control_num_in_10s = processNumInTenSeconds;
        this.last_start_counting_time = System.currentTimeMillis();
        this.processed_num_in_10s = 0;
        this.traceMsg = TraceMsg.newAggregateTraceMsg();
        this.traceMsg.version = "aggregate_running_" + CommonUtil.getTodayString();
        this.isTestEnv = isTestEnv;
    }

    @Override
    public void flatMap(String inputMsg, Collector<AggregateMessage> collector) {

        String msg = "receiver_msg: " + inputMsg;
        TraceMsg.InitTrace(this.isTestEnv);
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
                if (AggregateConst.CONTROL_MSG_PRODUCER.equals(aggregateMessage.rawInputMessage.producer)
                        || AggregateConst.STANDARD_MSG_PRODUCER.equals(aggregateMessage.rawInputMessage.producer)
                ) {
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
            String stdTag = aggregateMessage.inputMessage.debug_info.extra_info.getOrDefault("extent_only_need_std", "no").toLowerCase(Locale.ROOT);
            if ("yes".equals(stdTag)) {
                aggregateMessage.traceMessage.addEvent("extent_only_need_std", stdTag + ", no need porcessing");
                aggregateMessage.traceMessage.writeEvents();
                return;
            }
            collector.collect(aggregateMessage);
        } catch (Exception e) {
                logger.error("bad_input: \ninput: " + inputMsg + "\nexception: " + e.toString());
                traceMsg.raw_message = inputMsg;
                traceMsg.has_error = true;
                traceMsg.addErrorCode(AggregateConst.ECODE_INPUT_PROCESS_EXCEPTION);

                traceMsg.message_type = "transform_input_msg_exception";
                traceMsg.message_content = CommonUtil.getStackTrace(e);
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                traceMsg.writeEvents();
        }
    }

}
