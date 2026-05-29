package com.shopee.map.utils;

import com.google.gson.reflect.TypeToken;
import com.shopee.map.aggregate.UDFResult;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.NerSchema;
import com.shopee.map.standardization.NerUtil;
import com.shopee.map.standardization.POICategoryMapping;
import com.shopee.map.standardization.RgcUtil;
import org.junit.jupiter.api.Test;

import java.util.*;

import static com.shopee.map.standardization.PPUser.getPOICategory;
import static com.shopee.map.standardization.PPUser.isExactMatch;
import static com.shopee.map.utils.CommonUtil.isChineseNumeric;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;


public class CommonUtilTest {

    public static void main(String[] args) {
        Map<String, Float> m = new HashMap<String, Float>();
        m.put("key1", 0.1f);
        m.put("key2", 0.2f);
        m.put("key3", 0.5f);
        m.put("key4", 0.3f);
        m.put("key5", 0.4f);
        ArrayList<Map.Entry<String, Float>> entries = new ArrayList<Map.Entry<String, Float>>(m.entrySet());
        Collections.sort(entries, (o1, o2) -> o1.getValue() < o2.getValue()? 1:-1);
    }

    @Test
    void TestChineseNumberic() {
        String str = "壹貳參肆伍";
        boolean isChineseNumeric = isChineseNumeric(str);
        System.out.println("Is the string Chinese numeric? " + isChineseNumeric);
    }

    @Test
    void TestFindAndReplaceUnmatchedParentheses() {
        String s = "hahah) hello";
        s = CommonUtil.FindAndReplaceUnmatchedParentheses(s);
        System.out.println(s);
    }

    @Test
    void TestGetSubString() {
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        String s = "[shophouse 33, đường số 2, xuân vinh ] [xuân vinh ] [shophouse 33, đường số 2, xuân vinh ] [xuân vinh ] [shophouse 33, đường số 2, xuân vinh ] [xuân vinh ] [shophouse 33, đường số 2, xuân vinh ] [xuân vinh ] [shophouse 33, đường số 2, xuân vinh ] 62 tố hữu, phường xuân phú, tp. huế, huế";
        String ret = CommonUtil.DeleteBracketInVnFoodyRawAddress(s, traceMsg);
        System.out.println(s);
        System.out.println(ret);
    }

    @Test
    void TestSha256() {
//        String pp_str = "{\"pp_id\":\"1cBRw5N1XWT2RkjlAa\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"admin_division_1\":\"Pará\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-br-10618300001-f899c77ff-pdsn2\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"pará\\\",\\\"original_value\\\":\\\"Pará\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"ananindeua\\\",\\\"original_value\\\":\\\"Ananindeua\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"coqueiro\\\",\\\"original_value\\\":\\\"Coqueiro\\\",\\\"confidence\\\":0.95,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"169\\\",\\\"original_value\\\":\\\"169\\\",\\\"confidence\\\":0.95,\\\"start\\\":4,\\\"end\\\":5,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"alameda deus proverá\\\",\\\"original_value\\\":\\\"alameda deus proverá\\\",\\\"confidence\\\":0.9,\\\"start\\\":0,\\\"end\\\":3,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"alameda deus proverá, 169, ananindeua - pará, brazil\\\",\\\"rest_info\\\":[[\\\"próximo\\\",6.0],[\\\"a\\\",7.0],[\\\"perfal\\\",8.0],[\\\"vidraçaria\\\",9.0]]}}\",\"ods_id\":\"b1474_user_413200ef90b6893cf34b8a06b17c6c3884ad76f062bb587c43e9618b6e29e238\",\"admin_division_4\":\"\",\"admin_division_2\":\"Ananindeua\",\"admin_division_3\":\"Coqueiro\",\"raw_address\":\"Alameda Deus Proverá, 169, Próximo a perfal vidraçaria\"},\"common_info\":{\"confidence\":18,\"copyright\":true,\"source_name\":\"user\",\"source_version\":\"test_20240829-1756\"},\"poi_info\":{\"name_info\":{\"name\":{\"pt\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"pt\":\"Alameda Deus Proverá, 169, Coqueiro, Ananindeua-Pará, 67015264, Brasil\"},\"partial_formatted_address\":{\"pt\":\"Alameda Deus Proverá, 169, Coqueiro\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{},\"street_info\":{\"street_1\":{\"pt\":{\"street_name\":\"Alameda Deus Proverá\",\"lang_code\":\"pt\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"Alameda Deus Proverá\"}}},\"building_number\":\"\",\"house_number\":\"169\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"Alameda Deus Proverá, 169, Próximo A Perfal Vidraçaria\",\"lang_code\":\"pt\"}]},\"admin_info\":{\"zipcode\":[\"67015264\"],\"admin_division\":{\"region\":\"BR\",\"admin_division_1\":{\"value\":\"Pará\"},\"admin_division_2\":{\"value\":\"Ananindeua\"},\"admin_division_3\":{\"value\":\"Coqueiro\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":18,\"lat\":0.0,\"lon\":0.0},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"08a03236-fc8c-4f62-88cb-73f0c88676b5\"],\"health_check\":[],\"ctime\":1724928150132,\"mtime\":1724928150132,\"message_type\":\"new_poi\",\"version\":\"test_20240829-1756\"}}";
//        PPSchema pp = GsonUtil.GsonToBean(pp_str, PPSchema.class);
//        try {
//            String s = pp.getZipcode() + "_" + pp.getAdmin1() + "_" + pp.getAdmin2();
//            String cache_key = CommonUtil.sha256(s);
//            System.out.println(s);
//            System.out.println(cache_key);
//        } catch (Exception e) {
//        }

//        String fmt = "101-A11, Ngách 97/31 Đức Giang, Tổ 27, Phường Thượng Thanh, Quận Long Biên, Hà Nội, Việt Nam";
//        String fmt = "68744290_Pará_Castanhal";
        String fmt = "66077665_Pará_Belém";
        String key = CommonUtil.sha256(fmt);
        System.out.println(key);
    }


    @Test
    void sortByValue() {
        String json = "{\"xOncQLBkZ6ID\":1.0,\"ID00000YC7M9\":0.0,\"ID00000WYXFY\":0.0,\"ID00001OE5JU\":0.0,\"ID00000QBMNF\":0.0,\"ID00000R4E3M\":0.0,\"ID00000YMSZP\":0.0,\"ID00001KPXXR\":0.0,\"ID000003H55F\":0.0,\"ID00000SA7GY\":0.0,\"ID00001LN97B\":0.0,\"ID000013KZ4L\":0.0,\"ID00000WH4QA\":0.0,\"ID00000RJKK0\":0.0,\"ID00000D0EK4\":0.0,\"ID00001GQL5J\":0.0,\"ID00000NH8MM\":0.0,\"ID0000006WY4\":0.0,\"ID00000SNZ5H\":0.0,\"ID00000MM13H\":0.0,\"ID00001GS9Z5\":0.0,\"ID00001LVM2N\":0.0,\"ID00000Z91KJ\":0.0,\"ID00001HXI1O\":0.0,\"ID000011CWQD\":0.0,\"ID00000FNADR\":0.0,\"ID00000NEUH1\":0.0,\"ID00001KUDTJ\":0.0,\"ID000007TU8N\":0.0,\"ID0000031X66\":0.0,\"ID00000C569I\":0.0,\"ID00000P21LP\":0.0,\"ID00001MZD20\":0.0,\"ID000001JAC2\":0.0,\"ID00000TYVDO\":0.0,\"ID00000LCA5M\":0.0,\"ID000019HW5P\":0.0,\"ID00000DQ0I9\":0.0,\"ID00000F0UQV\":0.0,\"ID0000054DFE\":0.0,\"ID00000GEPVZ\":0.0,\"ID0000195SOQ\":0.0,\"ID00000GVAL8\":0.0,\"ID00000EHMNC\":0.0,\"ID0000069CTY\":0.0,\"ID0000027O9E\":0.0,\"ID000012LN5N\":0.0,\"ID000015YQ8X\":0.0,\"ID00000IGCMC\":0.0,\"ID00000ZT65E\":0.0}";
//        Map<String, Double> m = new HashMap<String, Double>();
//        m.put("key1", 0.1d);
//        m.put("key2", 0.2d);
//        m.put("key3", 0.5d);
//        m.put("key4", 0.3d);
//        m.put("key5", 0.4d);
//        Map<String, Double> m = GsonUtil.GsonToBean(json, Map.class);
//        ArrayList<Map.Entry<String, Double>> stringFloatMap = CommonUtil.sortByValue(m);
//        Map.Entry<String, Double> e = stringFloatMap.get(0);
//        System.out.println(e.getKey());
//        System.out.println(e.getValue());
    }

    @Test
    void sortByValue2() {
        Map<String, Float> m = new HashMap<String, Float>();
        m.put("key1", 0.1f);
        m.put("key2", 0.2f);
        m.put("key3", 0.5f);
        m.put("key4", 0.3f);
        m.put("key5", 0.4f);
        ArrayList<Map.Entry<String, Float>> entries = new ArrayList<Map.Entry<String, Float>>(m.entrySet());
        Collections.sort(entries, (o1, o2) -> o1.getValue() > o2.getValue()? 1:-1);
        System.out.println(entries);
    }

    @Test
    void TestJsonMap() {
        Map<String, Object> m = new HashMap<String, Object>();
        String s = "{\n" +
                "\t\"admin_division_1\": \"\",\n" +
                "\t\"admin_division_2\": \"\",\n" +
                "\t\"admin_division_3\": \"\",\n" +
                "\t\"admin_division_confidence\": 0.04316780266147355\n" +
                "}";
        HashMap<String, Object> data = GsonUtil.GsonToBean(s, HashMap.class);

        String ss = GsonUtil.BeanToJson(data);
        System.out.println(ss);
    }

    @Test
    void testSort() {
        String s = "{\n" +
                "\t\"99VNxywBNEsyELLGBL\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"d0VNWvkLEBiyNG5KAM\": {\n" +
                "\t\t\"score\": 0.6451612903225806,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"5eVNRyz9zJTJR5vZ6W\": {\n" +
                "\t\t\"score\": 0.7407407407407407,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 6,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"13VNlAZaWBHz3R3Xv8\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"88VNPQpqBbT8vV7XKn\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"b8VN6VbQEjcQeXRXN1\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 6,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"f3VNXm906qu8O8RWe8\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"bfVN8DXmX8hka1a7X0\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"96VN0nP7Pbum8ZKezq\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"f3VNA85eNvF2e5ZB6L\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 6,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"84VNl02v4pspEl56qm\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"34VNO2Pj47UO847GLA\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"3dVNBDWWbBs369OaRW\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"f0VN2254vrtx8EARBA\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 6,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"f9VNJmJwXIDaL7z9q\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"feVNlXW62Xuz3RwKb6\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"17VNyPXBveSWKkbNn3\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"44VNkOE95ZTlKjjnz7\": {\n" +
                "\t\t\"score\": 0.625,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 7,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"d2VNjXDWZ3UDvKQ1V9\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 2,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"a9VN6lGnLnH6OBZj6A\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 6,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"b9VNGmBb4JSJjnayry\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 2,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"96VN9XEaKjHB4rQmX1\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"9cVNBAaPEwh4zjEK6D\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"e0VNAajyDDU2XGApek\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"e8VN8mrmOFkavmlz5\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"01VNwZE40Kh7j4jBR5\": {\n" +
                "\t\t\"score\": 0.9,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"49VNmmEbxvHB94meza\": {\n" +
                "\t\t\"score\": 0.7692307692307692,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"0cVNm5zwPPh23xWqa1\": {\n" +
                "\t\t\"score\": 0.9,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"91VN3EB0DmtGwPknAZ\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"adVNV85RLxFP0ZWvRp\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"b2VN0r673kUm8EVpLN\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"44VN5qwWRUM417k6A\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"44VN3xWzZMt9vb6lJ0\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"6bVNK05R41SlG7n8jp\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 0,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"e2VNwOAklytWq9GBJ7\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"f6VNMyb1G1UDexm6b2\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"beVN0kyJVim8EqlD1\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"5bVNO5NLvyhGzjz6ra\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"beVNRB8xlNtZ7mpDKB\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"f0VNAqzQGJiyB8zRPM\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"30VNenAz76fZejJJ9G\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"4eVNZ8aL3GTM1GZ225\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"d1VNJOwaeeurV6Z3Kr\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"d9VNDWWbLqsZqJRxvl\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"b7VNX7M5RGh8Dq4z32\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"f2VN46ODGrSpxJ5rnP\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"e3VNpD9QGKIZDVvJq3\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"09VN46EXbnspxEMwG3\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"8bVNw1O0p2F7jejGB3\": {\n" +
                "\t\t\"score\": 0.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t},\n" +
                "\t\"c1VNEvkqN2u0yG4502\": {\n" +
                "\t\t\"score\": 1.0,\n" +
                "\t\t\"status_code\": 0,\n" +
                "\t\t\"single_cal_time_ms\": 1,\n" +
                "\t\t\"total_time_ms\": 99,\n" +
                "\t\t\"total_single_time_ms\": 82,\n" +
                "\t\t\"time_cost_statistics\": 0.0\n" +
                "\t}\n" +
                "}";

        Gson gson = new Gson();
        Map<String, UDFResult> simResult = gson.fromJson(s, new TypeToken<Map<String, UDFResult>>() {}.getType());
        ArrayList<Map.Entry<String, UDFResult>> sorted = CommonUtil.sortByValue(simResult);
        System.out.println("done");

    }

       @Test
    void TestRemoveGPlus() {
        String addr = "H4R7+7P Khuan Maphrao, Mueang Phatthalung District, Phatthalung, Thailand";
        System.out.println(addr);
        addr = CommonUtil.removeGPlus(addr);
        System.out.println(addr);
    }

    @Test
    void TestisGPlusCode() {
        String addr = "H4R7+7P";
        System.out.println(addr);
        boolean temp = CommonUtil.isGPlusCode(addr);
        System.out.println(temp);
    }

    @Test
    void TestremovePhoneAddress() {
        String addr = "H4R7+7P 62-356976329";
        System.out.println(addr);
        String temp = CommonUtil.removePhoneAddress(addr);
        System.out.println(temp);
    }


    @Test
    void TestGetRawAddress() {
        String addr = "H4R7+7P Khuan Maphrao, Mueang Phatthalung District, Phatthalun 62-356976329";
        System.out.println(addr);
        addr = CommonUtil.removePhoneAddress(addr);
        System.out.println(addr);
        addr = CommonUtil.removeGPlus(addr);
        System.out.println(addr);
    }


    @Test
    void TestGetLocationConfidence() {
        // user(Confirm | Adjust Null) 15
        System.out.println(CommonUtil.getLocationConfidence(AccessUtil.User, null, null, null));
        // user(verify null) 15
        System.out.println(CommonUtil.getLocationConfidence(AccessUtil.User, false, false, null));
        // user(Confirm False) 17
        System.out.println(CommonUtil.getLocationConfidence(AccessUtil.User, false, null, null));
        // user(Confirm & Adjust Not Null) 17
        System.out.println(CommonUtil.getLocationConfidence(AccessUtil.User, false, false, null));
        // user(verify true) 20
        System.out.println(CommonUtil.getLocationConfidence(AccessUtil.User, null, null, true));
        // user (Adjust False) 35
        System.out.println(CommonUtil.getLocationConfidence(AccessUtil.User, null, false, null));
        // user (Verify False) 38
        System.out.println(CommonUtil.getLocationConfidence(AccessUtil.User, null, false, false));
        // user (Confirm & Adjust False) 40
        System.out.println(CommonUtil.getLocationConfidence(AccessUtil.User, false, false, false));
        // user (Confirm | Adjust True) 45
        System.out.println(CommonUtil.getLocationConfidence(AccessUtil.User, true, false, false));
        // user (Confirm & Adjust True)  55
        System.out.println(CommonUtil.getLocationConfidence(AccessUtil.User, true, true, true));

    }

    @Test
    void TestNer() {
        try {
            NerSchema.ExistingEntities existingEntities = new NerSchema.ExistingEntities(
                    "JAWA BARAT",
                    "KAB. MALANG",
                    "LAWANG"
            );
            NerSchema.NerInput nerInput = new NerSchema.NerInput(
                    "jalan sumber mlaten rt 05 rw 13 kalirejo lawang malang",
                    existingEntities
            );

            NerSchema.NerOutput output = NerUtil.idNer(nerInput);

            System.out.println(output);

        } catch (Exception e) {
            System.out.println(e);
        }
    }

    @Test
    void TestMapping() {
        POICategoryMapping.POICategoryMappingNew();
    }

    @Test
    void TestgetPOICategory() {
        List<String> cList = getPOICategory("RSUD Sibuhuan sdf");
        System.out.println("code:" + cList.get(0));
        System.out.println("value:" + cList.get(1));
    }

    @Test
    void TestIsExactMatch() {
        Boolean r = isExactMatch("fuck", "fuck");
        assert r;

        r = isExactMatch("fuck", "fuck you");
        assert r;

        r = isExactMatch("fuck", "you fuck");
        assert r;

        r = isExactMatch("fuck", "i fuck you");
        assert r;

        r = isExactMatch("fuck", "fucker");
        assert !r;

        System.out.println(System.currentTimeMillis() / 1000);
    }

    @Test
    void TestRGC() {
        try {
            RgcUtil.RgcInput rgcInput = new RgcUtil.RgcInput();
            rgcInput.setCountry("ID");
            rgcInput.setLang("en");
            rgcInput.setDivision_level(3);
            rgcInput.setRequest_type(1);
            rgcInput.setUse_case("be.map.rgc_admin");
            rgcInput.setLon(107.6144342);
            rgcInput.setLat(-6.9431072);

            RgcUtil.RgcOutPut rgcOutPut = RgcUtil.Rgc(rgcInput);

            System.out.println("rgcOutPut:" + rgcOutPut);

        } catch (Exception e) {
            System.out.println(e.toString());
        }

    }

    @Test
    void TestGetTimeStamp() {
        long t = CommonUtil.getTimeStamp();
        System.out.println(t);
    }

    @Test
    void TestjsonToMap() {
        String a = "";
        Map<String, Object> m = CommonUtil.jsonToMap(a);
        System.out.println(m);

        m = CommonUtil.jsonToMap(null);
        System.out.println(m);

        a = "{\"name\":\"tom\", \"books\":[\"book1\", \"book2\"], \"age\": 13}";
        m = CommonUtil.jsonToMap(a);
        System.out.println(m);
    }

    @Test
    void TestjsonToObject() {
        String a = "";
        Object m = CommonUtil.jsonToObject(a);
        System.out.println(m);

        m = CommonUtil.jsonToObject(null);
        System.out.println(m);

        a = "{\"name\":\"tom\", \"books\":[\"book1\", \"book2\"], \"age\": 13}";
        m = CommonUtil.jsonToObject(a);
        System.out.println(m);

        a = "{\"entities\":[{\"type\":\"zipcode\",\"target_value\":\"12120\",\"original_value\":\"12120\",\"confidence\":0.75,\"start\":13,\"end\":14,\"source\":\"regex\"},{\"type\":\"subdistrict\",\"target_value\":\"ตำบล khlong sam\",\"original_value\":\"tambon khlong sam\",\"confidence\":0.9,\"start\":3,\"end\":6,\"source\":\"model\"},{\"type\":\"street\",\"target_value\":\"ถนน เลียบคลองระบายที่3\",\"original_value\":\"ถนน เลียบคลองระบายที่3\",\"confidence\":0.9,\"start\":1,\"end\":3,\"source\":\"model\"},{\"type\":\"street_name\",\"target_value\":\"ถนน เลียบคลองระบายที่\",\"original_value\":\"ถนน เลียบคลองระบายที่3\",\"confidence\":0.9,\"start\":-1,\"end\":-1,\"source\":\"model\"},{\"type\":\"street_number\",\"target_value\":\"3\",\"original_value\":\"ถนน เลียบคลองระบายที่3\",\"confidence\":0.9,\"start\":-1,\"end\":-1,\"source\":\"model\"},{\"type\":\"admin_division_1\",\"target_value\":\"จังหวัดปทุมธานี\",\"confidence\":1.0,\"start\":-1,\"end\":-1,\"source\":\"input\"},{\"type\":\"admin_division_2\",\"target_value\":\"อำเภอ คลองหลวง\",\"confidence\":1.0,\"start\":-1,\"end\":-1,\"source\":\"input\"},{\"type\":\"house_number\",\"target_value\":\"เลขที่ 99\",\"original_value\":\"99\",\"confidence\":0.75,\"start\":0,\"end\":1,\"source\":\"regex\"},{\"type\":\"street_name\",\"target_value\":\"ถนน sam amphoe khlong luang chang wat pathum thani\",\"original_value\":\"sam amphoe khlong luang chang wat pathum thani\",\"confidence\":0.75,\"start\":-1,\"end\":-1,\"source\":\"regex\"}],\"formatted_address\":\"เลขที่ 99 ถนน เลียบคลองระบายที่3 12120 ประเทศไทย\"}";
        m = CommonUtil.jsonToObject(a);
        System.out.println(m);
    }

    @Test
    void TestgetTodayString() {
        String s = CommonUtil.getTodayString();
        System.out.println(s);
    }

    @Test
    void TestintToRoman(){
        String s = "494989071711";
        String r = CommonUtil.intToRoman(s);
        System.out.println(r);
    }
}