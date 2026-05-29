package com.shopee.map.schema;

import com.shopee.map.aggregate.Init;
import com.shopee.map.utils.GsonUtil;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TraceMsgTest {

    public static void main(String[] args) throws Exception {
//        Init.initTraceConfig("traceConfigProdEnv.json");
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        traceMsg.message_type = "test";
        traceMsg.message_content = "test content";
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        traceMsg.message_type = "new test";
        traceMsg.message_content = "new test content";
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        traceMsg.input_process_time = 1;
        traceMsg.recall_pp_time = 2;
        traceMsg.query_es_time = 3;
        traceMsg.recall_es_time = 4;
        traceMsg.recall_process_time = 5;
        traceMsg.call_udf_time = 6;
        traceMsg.sim_process_time = 7;
        traceMsg.total_time = 8;


        traceMsg.addErrorCode("erro_1");
        traceMsg.addErrorCode("erro_2");
        traceMsg.addErrorCode("erro_1");
        traceMsg.addErrorCode("erro_2");
        String msg = GsonUtil.BeanToJson(traceMsg);
        String text = traceMsg.getEventsJson();
//        traceMsg.writeEvents();

        System.out.println(msg);
        System.out.println(text);
//        traceMsg.writeEvents();

//        try {
//            Thread.sleep(5*1000);
//        } catch (Exception e) {
//            e.printStackTrace();
//        }

    }

    @Test
    void addEvent() {
        TraceMsg traceMsg = TraceMsg.newAggregateTraceMsg();
        traceMsg.message_type = "test";
        traceMsg.message_content = "test content";
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
        System.out.println("ok");
    }

    @Test
    void writeEvents() {
        TraceMsg traceMsg = TraceMsg.newAggregateTraceMsg();
        traceMsg.message_type = "test";
        traceMsg.message_content = "test content";
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        traceMsg.message_type = "new test";
        traceMsg.message_content = "new test content";
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        System.out.println("ok");
        traceMsg.write();
        traceMsg.writeEvents();
    }

    @Test
    void sendToKafka() {
        TraceMsg traceMsg = TraceMsg.newAggregateTraceMsg();
        traceMsg.message_type = "test";
        traceMsg.message_content = "test content";
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        traceMsg.message_type = "new test";
        traceMsg.message_content = "new test content";
        traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

        String msg = GsonUtil.BeanToJson(traceMsg);
        System.out.println(msg);
        traceMsg.sendToKafka(traceMsg.trace_id, msg);
    }
}