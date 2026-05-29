package com.shopee.map.utils;

import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.shopee.map.aggregate.UDFResult;
import com.shopee.map.schema.ODSFoodySchemaTH;
import com.shopee.map.schema.TraceMsg;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Map;

import com.google.gson.Gson;
import java.lang.reflect.Type;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class GsonUtilTest {

    class FmtAdmingMapping {
        public String admin_division_1 = "";
        public String admin_division_2 = "";
        public String admin_division_3 = "";
        public double admin_division_3_confidence = -1d;
        public double admin_division_1_confidence = -1d;
        public double admin_division_2_confidence = -1d;
    }

    @Test
    void gsonToBeanNew() {
        String s = "{\n" +
                "\t\"admin1\": \"ha noi city\",\n" +
                "\t\"admin2\": \"hai ba trung\",\n" +
                "\t\"admin3\": \"\",\n" +
                "\t\"cluster_ratio\": \"\",\n" +
                "\t\"complete_time\": \"\",\n" +
                "\t\"id\": \"1899901c4e5a4b4883b8d32a92d343d3\",\n" +
                "\t\"lat\": \"21.0052559\",\n" +
                "\t\"lng\": \"105.8632464\",\n" +
                "\t\"order_id\": \"341828469\",\n" +
                "\t\"raw_address\": \"[số nhà 2b] [ngách 203/41 kim ngưu, số nhà 2b] [số nhà 2b] [ngách 203/41 kim ngưu, số nhà 2b] ngh. 203/41 kim ngưu, thanh lương, hai bà trưng, hà nội, việt nam\",\n" +
                "\t\"source\": \"foody_no_aggregate\",\n" +
                "\t\"total_size\": \"1\",\n" +
                "\t\"type\": \"buyer\"\n" +
                "}";
        ODSFoodySchemaTH result = GsonUtil.GsonToBean(s, ODSFoodySchemaTH.class);
        String a = String.valueOf(result.getCluster_ratio());
        String b = String.valueOf(result.getTotal_size());
        System.out.println(result.getSource());
    }

    @Test
    void testGson() {
        String s = "{\"formatted_address\":\"117/39, Nguy\\u1ec5n H\\u1eefu C\\u1ea3nh, Ph\\u01b0\\u1eddng 25, Qu\\u1eadn B\\u00ecnh Th\\u1ea1nh, TP. H\\u1ed3 Ch\\u00ed Minh, Vi\\u1ec7t Nam\",\"admin_division_1\":\"Tp. H\\u1ed3 Ch\\u00ed Minh\",\"admin_division_2\":\"Qu\\u1eadn B\\u00ecnh Th\\u1ea1nh\",\"admin_division_3\":\"Ph\\u01b0\\u1eddng 22\",\"admin_division_1_confidence\":0.00879011681553456,\"admin_division_2_confidence\":0.00879011681553456,\"admin_division_3_confidence\":0.00879011681553456}";
        s = "{\"formatted_address\":\"#Ciel, Số 2 Block Ciel, Bát Nàn, Phường Thạnh Mỹ Lợi, Thành Phố Thủ Đức, TP. Hồ Chí Minh, Việt Nam\",\"admin_division_1\":\"\",\"admin_division_2\":\"\",\"admin_division_3\":\"\",\"admin_division_1_confidence\":1.0,\"admin_division_2_confidence\":1.0,\"admin_division_3_confidence\":1.0}";
        s = "{\n" +
                "\t\"formatted_address\": \"Đình Phú Thạnh, Số 199, Cách Mạng Tháng 8, Phường Cát Lái, Thành Phố Thủ Đức, TP. Hồ Chí Minh, Việt Nam\",\n" +
                "\t\"admin_division_1\": \"Long An\",\n" +
                "\t\"admin_division_2\": \"Huyện Cần Giuộc\",\n" +
                "\t\"admin_division_3\": \"Xã Phước Lý\",\n" +
                "\t\"admin_division_1_confidence\": 0.8879310344827587,\n" +
                "\t\"admin_division_2_confidence\": 0.8879310344827587,\n" +
                "\t\"admin_division_3_confidence\": 0.8879310344827587\n" +
                "}";

        FmtAdmingMapping a = new FmtAdmingMapping();
        FmtAdmingMapping fmtAdmingMapping = GsonUtil.GsonToBean(s, FmtAdmingMapping.class);
        System.out.println(fmtAdmingMapping);
    }

    @Test
    void gsonToBean() {
        String s = "{\n" +
                "  \"10ID$SEP$ID00000WC586\": {\n" +
                "    \"score\": 0.95,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"9dIDR4PPB1TvM9nBvo\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"75ID$SEP$ID00001F9RBK\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"ffID$SEP$ID000016PNMV\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"71IDGvyma7h9rWDAEn\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"77IDeMqYE4FQxjQ1o1\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"13IDG4xd2Nf9rvboy2\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"8aIDy7GyOAI9wEEZak\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"1dID7xzODXUd1X4V7P\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"9cIDLrdnMzSNYMwq22\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"06ID$SEP$ID00001GIUF6\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"f9ID$SEP$ID00001L0VZW\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"02ID$SEP$ID00000BVFQ3\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"4aIDoYxYM4fed0aoOr\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"16ID1YmOVAcaAdpYaB\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"86ID$SEP$ID00001PIJSQ\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"8fIDXnKVPzSVXMKD9k\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"59ID$SEP$ID00000L6EG8\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"f8ID6MKaoGF9ZNj9LV\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"e7IDyD1ajos9wEnMq9\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"5aID7jqYyOcd0Pvznn\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"20IDQ6e9V8c0k9k9dK\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"76ID$SEP$ID00001S2W91\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"58ID91yqLOswYQb2yX\": {\n" +
                "    \"score\": 0.95,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"84IDkYQLj4hzRwob9b\": {\n" +
                "    \"score\": 0.5106382978723405,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"a2ID7MQ0yMId0yemWM\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"f0IDMNbEz4fRZvXxYv\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"75IDeX7WbWSQL3jPb0\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"cfIDnPLoE9uA80Yyjx\": {\n" +
                "    \"score\": 0.95,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"66IDe8DB3LCQxDepZq\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"b2ID4YqenRTEA6yanG\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"12IDLr1wYACAEY31ry\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"b0IDjAZRn8SBAEZQVm\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 3,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"a0IDDLKB67SD0bYAyR\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 2,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  },\n" +
                "  \"bcIDz3Nx99iO7xWqra\": {\n" +
                "    \"score\": 0.0,\n" +
                "    \"status_code\": 0,\n" +
                "    \"error_info\": null,\n" +
                "    \"single_cal_time_ms\": 1,\n" +
                "    \"time_cost_statistics\": 0,\n" +
                "    \"service_request\": \"no_request\",\n" +
                "    \"algo_version\": \"1.2.7\",\n" +
                "    \"total_single_time_ms\": 53,\n" +
                "    \"total_time_ms\": 58\n" +
                "  }\n" +
                "}";
        Gson gson = new Gson();
        Type type = new TypeToken<Map<String, UDFResult>>(){}.getType();
        Map<String, UDFResult> simResult = gson.fromJson(s, type);
        for (Map.Entry<String, UDFResult> e : simResult.entrySet()) {
            e.getValue().index_id = e.getKey();
        }
        ArrayList<Map.Entry<String, UDFResult>> sorted = CommonUtil.sortByValue(simResult);
        ArrayList<UDFResult> sortedForTrace = new ArrayList<>();
        for (Map.Entry<String, UDFResult> e: sorted) {
            sortedForTrace.add(e.getValue());
        }
//        Map<String, UDFResult> simResult = GsonUtil.GsonToBean(s, Map.class);
        String ss = GsonUtil.BeanToJson(sortedForTrace);
        System.out.println(ss);
    }

    @Test
    void TestGsonToBean(){
        String s = "{\"admin1\":\"w.p. kuala lumpur\",\"admin2\":\"w.p. kuala lumpur\",\"admin3\":\"\",\"cluster_ratio\":\"\",\"complete_time\":\"1678088053\",\"id\":\"d9c1a3bd2cf34964b148c76ec6c09c3e\",\"lat\":\"3.11937\",\"lng\":\"101.6666361\",\"order_id\":\"SPXMY031276687243\",\"raw_address\":\"ivf unit block a 3rd floor hospital pantai kuala lumpur. no.8 jalan bukit pantai\",\"source\":\"foody_no_aggregate\",\"total_size\":\"1\",\"type\":\"buyer\"}\n";
        s = "{\n" +
                "  \"admin1\": \"w.p. kuala lumpur\",\n" +
                "  \"admin2\": \"w.p. kuala lumpur\",\n" +
                "  \"admin3\": \"\",\n" +
                "  \"cluster_ratio\": 0,\n" +
                "  \"complete_time\": \"1678088053\",\n" +
                "  \"id\": \"d9c1a3bd2cf34964b148c76ec6c09c3e\",\n" +
                "  \"lat\": \"3.11937\",\n" +
                "  \"lng\": \"101.6666361\",\n" +
                "  \"order_id\": \"SPXMY031276687243\",\n" +
                "  \"raw_address\": \"ivf unit block a 3rd floor hospital pantai kuala lumpur. no.8 jalan bukit pantai\",\n" +
                "  \"source\": \"foody_no_aggregate\",\n" +
                "  \"total_size\": \"1\",\n" +
                "  \"type\": \"buyer\"\n" +
                "}";
        ODSFoodySchemaTH result = GsonUtil.GsonToBean(s, ODSFoodySchemaTH.class);
        System.out.println(result);
    }
}