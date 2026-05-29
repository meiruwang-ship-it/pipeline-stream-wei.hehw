package com.shopee.map.standardization;

import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import kong.unirest.HttpResponse;
import kong.unirest.Unirest;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.flink.api.java.tuple.Tuple2;

class FilterPoiResponse {
    public Integer result_code;
    public String result_reason;
}

public class PoiFilterUtil {

    public static Tuple2<Integer, String> filterPoi(String region, String placeName, String raw_address, TraceMsg traceMsg) {

        // 调用http接口，POST数据为JSON，发送poiName, address, region三个字段
        // 返回格式如: {"result_code": 0, "result_reason": "no_match"}
        String url = "http://filter.poi.map.shopee.io/poi_filter";

        Map<String, String> requestBody = new HashMap<>();
        requestBody.put("place_name", placeName);
        requestBody.put("raw_address", raw_address);
        requestBody.put("region", region);

        String requestBodyJson = GsonUtil.BeanToJson(requestBody);

        try {
            HttpResponse<String> response = Unirest.post(url)
                    .header("Content-Type", "application/json")
                    .body(requestBodyJson)
                    .asString();

            int statusCode = response.getStatus();
            String body = response.getBody();
            traceMsg.addEvent("filter_poi_http_request", String.format("url: %s, request: %s,  response status: %d, reponse body: %s", url, requestBodyJson, statusCode, body));

            FilterPoiResponse respObj = GsonUtil.GsonToBean(body, FilterPoiResponse.class);
            if (statusCode == 200 && respObj != null) {
                return Tuple2.of(respObj.result_code, respObj.result_reason);
            } else {
                traceMsg.addEvent("filter_poi_http_request_fail", "Non-200 response: " + statusCode + ", body: " + body);
                return Tuple2.of(99, "http error: " + statusCode);
            }
        } catch (Exception e) {
            traceMsg.addEvent("filter_poi_http_exception", CommonUtil.getStackTrace(e));
            return Tuple2.of(99, "exception: " + e.getMessage());
        }
    }


    public static void main(String[] args) {
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        Tuple2<Integer, String> result = filterPoi("VN", "Nguyen Hieu", "123 Nguyen Hue, Ho Chi Minh City, Vietnam", traceMsg);
        System.out.println("result: " + result);
        System.out.println("events: " + GsonUtil.BeanToJson(traceMsg.event_list));
    }

}


