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
import java.math.BigInteger;

public class RgcUtil {
    public static String rgcUrl = "https://http-gateway.spex.shopee.sg/sprpc/map.admindivision.get_division_hierarchy_by_geo";
    public static String adminNameToDivisionUrlTest = "https://http-gateway.spex.test.shopee.sg/sprpc/map.admindivision.match_name_to_division";
    public static String adminNameToDivisionUrlLive = "https://http-gateway.spex.shopee.sg/sprpc/map.admindivision.match_name_to_division";
    public static String distanceToPolygonUrlTest = "https://http-gateway.spex.test.shopee.sg/sprpc/map.admindivision.get_distance_between_boundary_and_point";
    public static String distanceToPolygonUrlLive = "https://http-gateway.spex.shopee.sg/sprpc/map.admindivision.get_distance_between_boundary_and_point";
    public static String zipcodeUrlLive = "https://http-gateway.spex.shopee.sg/sprpc/map.admindivision.get_zipcode_list_by_division";
    public static String divisionUrlLive = "https://http-gateway.spex.shopee.sg/sprpc/map.admindivision.match_name_to_division";

    public static String rgcUrlTest = "https://http-gateway.spex.test.shopee.sg/sprpc/map.admindivision.get_division_hierarchy_by_geo";

    public static RgcOutPut Rgc(RgcInput rgcInput) throws Exception {
        String inputStr = GsonUtil.BeanToJson(rgcInput);
        HttpResponse<String> response = null;
        List<String> err = null;
        try {
             String url = rgcUrl;
             String sdu = "map.admindivision.global.live.master.default";
             String serviceKey = "5faf1c01c3350f36f1a607440536059a";
             if (rgcInput.country.equals(Region.VN)) {
                // vn 暂时使用uat环境
                url = rgcUrlTest;
                sdu = "map.admindivision.global.uat.master.default";
                serviceKey = "061967bf21665e5d0d2cde76c4eba297";
             }

            response = Unirest.post(url)
                    .header("Content-Type", "application/json")
                    .header("x-sp-sdu", sdu)
                    .header("x-sp-servicekey", serviceKey)
                    .header("x-sp-timeout", "6000")
                    .header("x-sp-processid", "process_1")
                    .body(inputStr)
                    .asString();
            err = response.getHeaders().get("X-Sp-Error");
        } catch (Exception e) {
            throw new CallApiError("RGC TIMEOUT");
        }
        RgcOutPut rgcOutPut = new RgcOutPut();
        if (!err.get(0).equals("0")) {
            rgcOutPut.setHasError(true);
            Map<String,String> map = GsonUtil.GsonToBean(response.getBody(), Map.class);
            if (map.containsKey("debug_msg") && map.get("debug_msg").contains("No Division Found"))
                rgcOutPut.setError("No Division Found");
            return rgcOutPut;
        }
        try {
            rgcOutPut = GsonUtil.GsonToBean(response.getBody(), RgcOutPut.class);
        } catch (Exception e){
            rgcOutPut.setHasError(true);
            Map<String,String> map = GsonUtil.GsonToBean(response.getBody(), Map.class);
            if (map.containsKey("debug_msg") && map.get("debug_msg").contains("No Division Found"))
                rgcOutPut.setError("No Division Found");
        }
        return rgcOutPut;
    }

    public static RgcOutPut RgcForZipcode(RgcInput rgcInput, TraceMsg traceMsg) throws Exception {
        String inputStr = GsonUtil.BeanToJson(rgcInput);
        HttpResponse<String> response = null;
        List<String> err = null;
        try {
            response = Unirest.post(rgcUrl)
                    .header("Content-Type", "application/json")
                    .header("x-sp-sdu", "map.admindivision.global.live.master.default")
                    .header("x-sp-servicekey", "5faf1c01c3350f36f1a607440536059a")
                    .header("x-sp-timeout", "6000")
                    .header("x-sp-processid", "process_1")
                    .body(inputStr)
                    .asString();
            err = response.getHeaders().get("X-Sp-Error");
        } catch (Exception e) {
            throw new CallApiError("RGC TIMEOUT");
        }
        String responseBody = response.getBody();
        traceMsg.addEvent("rgc_for_zipcode_response", responseBody);
        RgcOutPut rgcOutPut = new RgcOutPut();
        if (!err.get(0).equals("0")) {
            rgcOutPut.setHasError(true);
            Map<String,String> map = GsonUtil.GsonToBean(responseBody, Map.class);
            if (map.containsKey("debug_msg") && map.get("debug_msg").contains("No Division Found"))
                rgcOutPut.setError("No Division Found");
            return rgcOutPut;
        }
        try {
            rgcOutPut = GsonUtil.GsonToBean(responseBody, RgcOutPut.class);
        } catch (Exception e){
            rgcOutPut.setHasError(true);
            Map<String,String> map = GsonUtil.GsonToBean(responseBody, Map.class);
            if (map.containsKey("debug_msg") && map.get("debug_msg").contains("No Division Found"))
                rgcOutPut.setError("No Division Found");
        }
        return rgcOutPut;
    }


    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class RgcInput {
        public double lon;
        public double lat;
        public int division_level;
        public String country;
        public String lang;
        public int request_type;
        public String use_case;
        public boolean need_zipcode;
        public String vn_data_version;

        // doc : https://confluence.shopee.io/pages/viewpage.action?spaceKey=MAP&title=Admin+Division+SPEX+Services+Access+V3.0#AdminDivisionSPEXServicesAccessV3.0-1.map.admindivision.get_division_hierarchy_by_geo
        // 这里需要额外说明的点是，需要使用vn_data_version=NEW来指定使用新服务。
        public RgcInput(double lon, double lat, String country,String lang,int division_level) {
            this.division_level = division_level;
            this.lang = lang;
            this.request_type = 1;
            this.use_case = "be.map.internal_poi";
            this.lon = lon;
            this.lat = lat;
            this.country = country;
            this.vn_data_version = "NEW";
}

        public RgcInput(double lon, double lat, String country,String lang,int division_level,boolean need_zipcode) {
            this.division_level = division_level;
            this.lang = lang;
            this.request_type = 1;
            this.use_case = "be.map.internal_poi";
            this.lon = lon;
            this.lat = lat;
            this.country = country;
            this.need_zipcode = need_zipcode;
            this.vn_data_version = "NEW";
        }
    }


    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class RgcOutPut {
        public int level;
        public boolean hasError;
        public String error = "";
        public List<Division> division_info_list;
        public String zipcode;
        public String zipcode_confidence;
        public String zipcode_source;

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Division {
            long id;
            String division_name;
            long division_level;
            long parent_id;
            String translated_name;
        }
    }


    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DivisionInfo {
        private List<Division> division;
        private String version;
        private boolean is_newest_version;

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class Division {
            private long id;
            private String division_name;
            private int division_level;
            private int division_status;
            private long parent_id;
            private String translated_name;
            private ExtraData extra_data;
        }

        @Data
        @AllArgsConstructor
        @NoArgsConstructor
        public static class ExtraData {
            private int division_tag;
            private boolean is_codified;
        }
    }

    public static long getDivisionIDLevel2(String region, String ad1, String ad2, TraceMsg traceMsg, boolean isTestEnv) {
        String userCase = "map.be.iplocation";
        String bodyPattern = "{\n" +
                "    \"names\": [\n" +
                "        \"%s\",\"%s\"\n" +
                "    ],\n" +
                "    \"region\": \"%s\",\n" +
                "    \"input_lang\": null,\n" +
                "    \"get_valid_only\": null,\n" +
                "    \"version\": null,\n" +
                "    \"use_case\": \"de.map.data_internal\"\n" +
                "}";
        String body = String.format(bodyPattern, ad1, ad2, region);
        traceMsg.addEvent("division_to_id_post_body", body);
        HttpResponse<String> response = null;
        List<String> err = null;
        String responseBody = "";
        try {
            if (isTestEnv) {
                response = Unirest.post(adminNameToDivisionUrlTest)
                        .header("Content-Type", "application/json")
                        .header("x-sp-sdu", "map.admindivision.global.test.master.default")
                        .header("x-sp-servicekey", "061967bf21665e5d0d2cde76c4eba297")
                        .header("x-sp-timeout", "6000")
                        .header("x-sp-processid", "process_1")
                        .body(body)
                        .asString();
            } else {
                response = Unirest.post(adminNameToDivisionUrlLive)
                        .header("Content-Type", "application/json")
                        .header("x-sp-sdu", "map.admindivision.global.liveish.master.default")
                        .header("x-sp-servicekey", "5faf1c01c3350f36f1a607440536059a")
                        .header("x-sp-timeout", "6000")
                        .header("x-sp-processid", "process_1")
                        .body(body)
                        .asString();

            }
            responseBody = response.getBody();
            traceMsg.addEvent("division_name_to_id_response", "" + responseBody);
            err = response.getHeaders().get("X-Sp-Error");
        } catch (Exception e) {
            traceMsg.addEvent("division_name_to_id_exception", CommonUtil.getStackTrace(e));
            return 0l;
        }
        DivisionInfo divisionInfo = new DivisionInfo();
        if (!err.get(0).equals("0")) {
            return 0l;
        }
        try {
            divisionInfo = GsonUtil.GsonToBean(responseBody, DivisionInfo.class);
        } catch (Exception e){
            traceMsg.addEvent("division_name_to_id_json_exception", CommonUtil.getStackTrace(e));
            return 0l;
        }
        if (divisionInfo.division.size() < 3) {
            traceMsg.addEvent("division_name_to_id_bad_level", "division list size: " + divisionInfo.division.size());
            return 0l;
        }
        traceMsg.addEvent("level_2_division_info", "" + divisionInfo.division.get(2));
        return divisionInfo.division.get(2).id;

    }

    public static double GetDistanceToAdmin2Polygon(String region, String ad1, String ad2, double lat, double lng, TraceMsg traceMsg, boolean isTestEnv) {
        try {
            long divisionID = getDivisionIDLevel2(region, ad1, ad2, traceMsg, isTestEnv);
            double distance = getDistanceToPolygon(region, lat, lng, divisionID, traceMsg, isTestEnv);
            return distance;
        } catch (Exception e) {
            traceMsg.addEvent("get_distance_to_admin2_exception", CommonUtil.getStackTrace(e));
            return 0l;
        }

    }

    public static double getDistanceToPolygon(String region, double lat, double lng, long divisionID, TraceMsg traceMsg, boolean isTestEnv) {
        double distance = 0d;
        String userCase = "BE.FOMS.merchant_address";
        String bodyPattern = "{\n" +
                "    \"use_case\": \"de.map.data_internal\",\n" +
                "    \"region\": \"%s\",\n" +
                "    \"lat\": %6f,\n" +
                "    \"lon\": %6f,\n" +
                "    \"division_id\": %d\n" +
                "}";
        String body = String.format(bodyPattern, region, lat, lng, divisionID);
        traceMsg.addEvent("distance_to_polygon_post_body", body);
        HttpResponse<String> response = null;
        List<String> err = null;
        String responseBody = "";
        try {
            if (isTestEnv) {
                response = Unirest.post(distanceToPolygonUrlTest)
                        .header("Content-Type", "application/json")
                        .header("x-sp-sdu", "map.admindivision.global.test.master.default")
                        .header("x-sp-servicekey", "061967bf21665e5d0d2cde76c4eba297")
                        .header("x-sp-timeout", "6000")
                        .header("x-sp-processid", "process_1")
                        .body(body)
                        .asString();
            } else {
                response = Unirest.post(distanceToPolygonUrlLive)
                        .header("Content-Type", "application/json")
                        .header("x-sp-sdu", "map.admindivision.global.liveish.master.default")
                        .header("x-sp-servicekey", "5faf1c01c3350f36f1a607440536059a")
                        .header("x-sp-timeout", "6000")
                        .header("x-sp-processid", "process_1")
                        .body(body)
                        .asString();
            }
            responseBody = response.getBody();
            traceMsg.addEvent("distance_to_polygon_response", "" + responseBody);
            err = response.getHeaders().get("X-Sp-Error");
        } catch (Exception e) {
            traceMsg.addEvent("distance_to_polygon_exception", CommonUtil.getStackTrace(e));
            return 0d;
        }
        if (!err.get(0).equals("0")) {
            traceMsg.addEvent("distance_to_polygon_error_code", "" + err);
            return 0d;
        }
        try {
            Map<String, Double> ret = GsonUtil.GsonToBean(responseBody, Map.class);
            if (ret.containsKey("distance")) {
                distance = ret.get("distance");
            } else {
                traceMsg.addEvent("distance_not_in_response", "" + ret);
            }
        } catch (Exception e){
            traceMsg.addEvent("distance_to_polygon_json_exception", CommonUtil.getStackTrace(e));
            return 0d;
        }
        return distance;
    }


    // 通过division_id获取邮编列表

    public static class ZipcodeRequest {
        public Long division_id;
        
        public String country;
        
        public String use_case;
        
        // 构造函数
        public ZipcodeRequest(Long divisionId, String country) {
            this.division_id = divisionId;
            this.country = country;
            this.use_case = "be.map.internal_poi";
        }
    }
    
    // 响应类
    public static class ZipcodeResponse {
        public List<ZipcodeInfo> zipcodes;
        public String version;
        
        public Boolean is_newest_version;
    }
    
    // 邮编信息类
    public static class ZipcodeInfo {
        public String region;
        
        public Long division_id;
        
        public String zipcode;
        public Integer status;
        public Object extinfo;
        
        public Integer division_status;
        
        public Integer division_level;
        
        public String division_name;
        
        public ExtraData extra_data;
        
        public Long parent_id;
        
        public String translated_name;

    }

    // 额外数据类
    public static class ExtraData {
        public Integer division_tag;
        
        public String center;
        
    }

    /**
     * 使用Unirest调用API获取邮编列表
     */
    public static ZipcodeResponse getZipcodeList(Long divisionId, String country, TraceMsg traceMsg) throws Exception {
        try {
            // 创建请求对象
            ZipcodeRequest request = new ZipcodeRequest(divisionId, country);
            
            // 转换为JSON
            String jsonBody = GsonUtil.BeanToJson(request);
            
            // 使用Unirest发送POST请求
            traceMsg.addEvent("getZipcodeList_post_body", jsonBody);
            HttpResponse<String> response = Unirest.post(zipcodeUrlLive)
                    .header("Content-Type", "application/json")
                    .header("x-sp-sdu", "map.admindivision.global.live.master.default")
                    .header("x-sp-servicekey", "5faf1c01c3350f36f1a607440536059a")
                    .header("x-sp-timeout", "6000")
                    .header("x-sp-processid", "process_1")
                    .body(jsonBody)
                    .asString();
            
            // 检查响应状态
            if (response.getStatus() != 200) {
                throw new RuntimeException("HTTP请求失败，状态码: " + response.getStatus());
            }
            String responseBody = response.getBody();
            // traceMsg.addEvent("getZipcodeList_response", responseBody);
            // 解析响应
            return GsonUtil.GsonToBean(responseBody, ZipcodeResponse.class);
            
        } catch (Exception e) {
            throw new RuntimeException("处理请求时发生错误: " + e.getMessage(), e);
        }
    }

    // 通过division_id获取邮编列表 done

    // 通过division name获取division_id（level2）
    public static long getDivisionID2(String region, String ad1, String ad2, String ad3, String lang, TraceMsg traceMsg) {
        // 根据输入的region, ad1, ad2，调用API获取division_id（level2）
        try {
            // 构造请求body
            Map<String, Object> requestBody = new HashMap<>();
            List<String> names = new ArrayList<>();
            if (ad1 != null) names.add(ad1);
            if (ad2 != null) names.add(ad2);
            if (region.equals("ID") && ad3 != null) names.add(ad3);
            requestBody.put("names", names);
            requestBody.put("region", region);
            requestBody.put("get_valid_only", false);
            requestBody.put("input_valid_only", false);
            requestBody.put("input_lang", lang);
            requestBody.put("use_case", "be.map.internal_poi");

            String jsonBody = GsonUtil.BeanToJson(requestBody);
            traceMsg.addEvent("getDivisionID2_post_body", jsonBody);

            // 这里假设有一个divisionUrlLive常量，和getZipcodeList类似
            HttpResponse<String> response = Unirest.post(divisionUrlLive)
                    .header("Content-Type", "application/json")
                    .header("x-sp-sdu", "map.admindivision.global.live.master.default")
                    .header("x-sp-servicekey", "5faf1c01c3350f36f1a607440536059a")
                    .header("x-sp-timeout", "6000")
                    .header("x-sp-processid", "process_1")
                    .body(jsonBody)
                    .asString();

            if (response.getStatus() != 200) {
                traceMsg.addEvent("getDivisionID2_http_error", "status: " + response.getStatus());
                return 0l;
            }
            String responseBody = response.getBody();
            traceMsg.addEvent("getDivisionID2_response", responseBody);

            // 解析返回
            Map<String, Object> respMap = GsonUtil.GsonToBean(responseBody, Map.class);
            if (respMap == null || !respMap.containsKey("division")) {
                traceMsg.addEvent("getDivisionID2_no_division", "no division in response");
                return 0l;
            }
            List<?> divisionList = (List<?>) respMap.get("division");
            if (divisionList == null || divisionList.size() == 0) {
                traceMsg.addEvent("getDivisionID2_empty_division", "division list is empty");
                return 0l;
            }
            // 找到level=2的division
            int targetLevel = 2;
            if (region.equals("ID") && ad3 != null) targetLevel = 3;
            for (Object obj : divisionList) {
                if (obj instanceof Map) {
                    Map<?, ?> div = (Map<?, ?>) obj;
                    // division_level 是整数，id用long
                    Object levelObj = div.get("division_level");
                    Object idObj = div.get("id");
                    if (levelObj != null && idObj != null) {
                        try {
                            int level = 0;
                            if (levelObj instanceof Number) {
                                level = ((Number) levelObj).intValue();
                            } else {
                                level = Integer.parseInt(levelObj.toString());
                            }
                            if (level == targetLevel) {
                                long longId;
                                if (idObj instanceof Number) {
                                    longId = ((Number) idObj).longValue();
                                } else {
                                    longId = Long.parseLong(idObj.toString());
                                }
                                traceMsg.addEvent("getDivisionID2_found_long", "division_id: " + longId);
                                return longId;
                            }
                        } catch (Exception e) {
                            traceMsg.addEvent("getDivisionID2_level_or_id_parse_error", CommonUtil.getStackTrace(e));
                        }
                    }
                }
            }
            traceMsg.addEvent("getDivisionID2_no_level2", "no level2 division found");
            return 0l;
        } catch (Exception e) {
            traceMsg.addEvent("getDivisionID2_exception", e.getMessage());
            return 0l;
        }
    }


    public static void main(String[] args) {
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();

//        long id = getDivisionIDLevel2("BR", "santa catarina", "araranguá", traceMsg, true);
//        System.out.println("division id: " + id);
//        System.out.println("division id: " + String.format("%d",id));
//        double distance = getDistanceToPolygon("MY", 2.9344492d, 103.3587956d, 102416362340214l, traceMsg, true);
//        System.out.println("distance: " + String.format("%4f",distance));
//        System.out.println("if < 2000: " + (distance < 2000));,
//

//        double distance = GetDistanceToAdmin2Polygon("BR", "São Paulo", "Santana de Parnaíba", -23.4259134d, -46.826049d, traceMsg, true);
//        System.out.println("distance test: " + distance);

//         double distance = GetDistanceToAdmin2Polygon("BR", "São Paulo", "Santana de Parnaíba", -23.4259134d, -46.826049d, traceMsg, false);
// //        double distance = GetDistanceToAdmin2Polygon("BR", "São Paulo", "Santana de Parnaíba", -23.415130615234375d, -46.887786865234375d, traceMsg, true);
//         System.out.println("distance live: " + distance);
        // try {
        //     ZipcodeResponse zipcodeResponse = getZipcodeList(101449679869874l, "ID", "de.map.data_internal");
        //     System.out.println("zipcodeResponse: " + GsonUtil.BeanToJson(zipcodeResponse));
        // } catch (Exception e) {
        //     System.out.println("error: " + e.getMessage());
        // }
        // RgcInput rgcInput = new RgcInput(100.259606, 1.829779d, "ID", "en", 4, true);
        // try {
        //     RgcOutPut rgcOutPut = Rgc(rgcInput);
        //     System.out.println("rgcOutPut: " + GsonUtil.BeanToJson(rgcOutPut));
        // } catch (Exception e) {
        //     System.out.println("error: " + e.getMessage());
        // }


        // long id = getDivisionID2("TH", "จังหวัดอุดรธานี", "อำเภอนายูง", "", "th", traceMsg);
        // System.out.println("id: " + id);
        // System.out.println("id: " + String.format("%d",id));
        // -8.310482, 114.341327

        RgcInput rgcInput = new RgcInput(114.341327,  -8.310482, "ID", "en", 4);
        try {
            RgcOutPut rgcOutPut = Rgc(rgcInput);
            System.out.println("rgcOutPut: " + GsonUtil.BeanToJson(rgcOutPut));
        } catch (Exception e) {
            System.out.println("error: " + CommonUtil.getStackTrace(e));
        }
        
    }


}


