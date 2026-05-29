package com.shopee.map.aggregate;


//import io.milvus.v2.client.ConnectConfig;
//import io.milvus.v2.client.MilvusClientV2;
//import io.milvus.v2.service.collection.request.GetCollectionStatsReq;
//import io.milvus.v2.service.collection.response.GetCollectionStatsResp;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;





class AggregateMessageTest {


    @Test
    void vector1() {
        System.out.println("done");
    }

    @Test
    void vector2() {
//        ConnectConfig connectConfig = ConnectConfig.builder()
//                .uri("http://nonlive-milvus.data-infra.shopee.io:80")
////                .uri("http://100.64.16.67:80")
////                .uri("http://172.16.86.130:19530")
//                .username("map_poi")
//                .password("1qYevsICJePB")
//                .dbName("map_poi")
//                .build();
//
//        MilvusClientV2 milvusClient = new MilvusClientV2(connectConfig);
//
//
//        GetCollectionStatsResp statsResp = milvusClient.getCollectionStats(GetCollectionStatsReq.builder().collectionName("id_vector").build());
//        System.out.println(statsResp);
    }

    @Test
    void getRawInputMessage() {
        try {
            InputStream is;
            is = Thread.currentThread().getContextClassLoader().getResourceAsStream("test_resource/aggregateInputMsg.json");
            BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8));
            String text = new BufferedReader(
                    new InputStreamReader(is, StandardCharsets.UTF_8))
                    .lines()
                    .collect(Collectors.joining("\n"));
            RawInputMessage rawInputMessage = RawInputMessage.getRawInputMessage(text);
            System.out.println(rawInputMessage.pp_id);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Test
    void getInputMessage() {
        try {
            InputStream is;
            is = Thread.currentThread().getContextClassLoader().getResourceAsStream("test_resource/aggregateInputMsg.json");
            BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8));
            String text = new BufferedReader(
                    new InputStreamReader(is, StandardCharsets.UTF_8))
                    .lines()
                    .collect(Collectors.joining("\n"));
            RawInputMessage raw = RawInputMessage.getRawInputMessage(text);
            InputMessage inputMessage = InputMessage.getInputMessage(raw);
            System.out.println(inputMessage);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Test
    void getAggregateMessage() {
        try {
            InputStream is;
            is = Thread.currentThread().getContextClassLoader().getResourceAsStream("test_resource/aggregateInputMsg.json");
            BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8));
            String text = new BufferedReader(
                    new InputStreamReader(is, StandardCharsets.UTF_8))
                    .lines()
                    .collect(Collectors.joining("\n"));
            AggregateMessage aggregateMessage = new AggregateMessage(text, "test");
            System.out.println(aggregateMessage);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Test
    void toJsonTest() {
        try {
            InputStream is;
            is = Thread.currentThread().getContextClassLoader().getResourceAsStream("test_resource/aggregateInputMsg.json");
            BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8));
            String text = new BufferedReader(
                    new InputStreamReader(is, StandardCharsets.UTF_8))
                    .lines()
                    .collect(Collectors.joining("\n"));
            AggregateMessage aggregateMessage = new AggregateMessage(text, "test");
            String j = aggregateMessage.outputMessage.toJson();
            System.out.println(j);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Test
    void test() {
//        String json = "{\"producer\":\"CONTROL\",\"pp_id\":\"1050086992185917440\",\"send_time\":1670915583,\"debug_info\":{\"trace_id\":\"08173541-1fbe-44ac-8d45-c5128763855c\"},\"standard_info\":{\"pp_id\":\"1050086992185917440\",\"index_id\":\"zyzU1oL3vQID\",\"source\":\"operation\",\"message_type\":\"split\"},\"control_info\":{\"ControlAggregateSchema\":{\"pp_id\":\"1050086992185917440\",\"reverse_index_ids\":[\"zyzU1oL3vQID\"]},\"firstControlFusionSchema\":{\"index_id\":\"zyzU1oL3vQID\",\"pp_ids\":[\"1050434589991895040\"],\"reverse_pp_id\":\"1050086992185917440\"}}}";
        String json = "aaa";
        AggregateMessage aggregateMessage = new AggregateMessage(json, "Low");
        System.out.println(aggregateMessage);
    }

}

