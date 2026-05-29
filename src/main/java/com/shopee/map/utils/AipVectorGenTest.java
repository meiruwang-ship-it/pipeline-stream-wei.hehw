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
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;


public class AipVectorGenTest {

    public static void main(String[] args) {
//        String shortAddress = "kontrakan h. marhali, jalan cemerlang ii, jatibening baru, , ,  , indonesia";
        String shortAddress = "Pt Dwimitra Ekatama Mandiri, Jalan Pantai Indah Barat Blok C No. 18 19, Kamal Muara";
//        String longAddress = "Jawa Barat@#$*&@#Kota Bekasi@#$*&@#Pondok Gede@#$*&@#17417@#$*&@#@#$*&@#@#$*&@#kontrakan h. marhali@#$*&@#cemerlang 2@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#";
        String longAddress = "Dki Jakarta@#$*&@#Kota Jakarta Utara@#$*&@#Penjaringan@#$*&@#14470@#$*&@#kamal muara@#$*&@#@#$*&@#pt dwimitra ekatama mandiri@#$*&@#jalan pantai indah barat@#$*&@#@#$*&@#18 19@#$*&@#@#$*&@#@#$*&@#c@#$*&@#@#$*&@#@#$*&@#";

        List<Float> vector = AipVectorGen.getVector("ID", shortAddress, longAddress, TraceMsg.newStandardizationTraceMsg());
        System.out.println(GsonUtil.BeanToJson(vector));
        vector = AipVectorGen.getVector("ID", shortAddress.toLowerCase(), longAddress.toLowerCase(), TraceMsg.newStandardizationTraceMsg());
        System.out.println(GsonUtil.BeanToJson(vector));
    }

    @Test
    void test_prepareInputFromPPForID() {
        String j = "{\n" +
                "\t\"pp_id\": \"14ID02ojmRHjemA1BM\",\n" +
                "\t\"is_deleted\": false,\n" +
                "\t\"place_type\": 0,\n" +
                "\t\"extra_info\": {\n" +
                "\t\t\"raw_addr_admin\": \"jl. wahana bakti rt 03/01 des. mangun jaya kontrakan tingkat bpk. akmaludin no pintu 22  Kab. Bekasi Jawa Barat\",\n" +
                "\t\t\"admin_division_1\": \"jawa barat\",\n" +
                "\t\t\"pp_vector_list_json\": \"[0.6923828,0.29663086,0.16674805,0.119140625,1.53125,-1.7988281,0.83251953,2.265625,1.5019531,1.5419922,1.7871094,0.15356445,0.7807617,-0.9042969,-0.12084961,1.7226562,0.90283203,-0.5654297,0.31982422,-1.03125,0.07409668,-0.6376953,-0.47827148,0.9897461,-2.5449219,1.5097656,-0.5517578,-1.2734375,-0.07910156,1.265625,-0.40820312,-1.8574219,-0.1430664,1.1083984,-0.08105469,-0.79052734,-0.6953125,1.8125,-0.6435547,-0.5800781,1.1699219,-0.23730469,0.6542969,-2.0488281,1.7109375,0.20800781,-1.1875,0.5449219,1.5371094,-0.3564453,-0.80371094,-0.7783203,-0.8330078,1.6484375,1.1669922,-1.6171875,-0.43188477,-1.3291016,-0.9248047,0.8261719,0.8828125,0.6245117,0.40234375,-2.1191406]\",\n" +
                "\t\t\"ner_result_json\": \"{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"jawa barat\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"kab. bekasi\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"tambun selatan\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"rt\\\",\\\"target_value\\\":\\\"3\\\",\\\"original_value\\\":\\\"3\\\",\\\"confidence\\\":0.9,\\\"start\\\":4,\\\"end\\\":5,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"rw\\\",\\\"target_value\\\":\\\"1\\\",\\\"original_value\\\":\\\"1\\\",\\\"confidence\\\":0.9,\\\"start\\\":6,\\\"end\\\":7,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"des. mangun jaya\\\",\\\"original_value\\\":\\\"des . mangun jaya\\\",\\\"confidence\\\":0.8,\\\"start\\\":7,\\\"end\\\":11,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"place_name\\\",\\\"target_value\\\":\\\"kontrakan tingkat bpk. akmaludin\\\",\\\"original_value\\\":\\\"kontrakan tingkat bpk . akmaludin\\\",\\\"confidence\\\":0.8,\\\"start\\\":11,\\\"end\\\":16,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"jalan\\\",\\\"target_value\\\":\\\"jalan wahana bakti\\\",\\\"original_value\\\":\\\"jalan wahana bakti\\\",\\\"confidence\\\":0.9,\\\"start\\\":0,\\\"end\\\":3,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"Kontrakan Tingkat Bpk. Akmaludin, Jalan Wahana Bakti, RT.3/RW.1, Des. Mangun Jaya, Tambun Selatan, Kab. Bekasi, Jawa Barat, Indonesia\\\",\\\"rest_info\\\":[[\\\"rt\\\",3.0],[\\\"no\\\",16.0],[\\\"pintu\\\",17.0],[\\\"22\\\",18.0]]}\",\n" +
                "\t\t\"fmt_ner_result_json\": \"{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"Jawa Barat\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"Kab. Bekasi\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"Tambun Selatan\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"rt\\\",\\\"target_value\\\":\\\"3\\\",\\\"original_value\\\":\\\"3\\\",\\\"confidence\\\":0.9,\\\"start\\\":11,\\\"end\\\":12,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"rw\\\",\\\"target_value\\\":\\\"1\\\",\\\"original_value\\\":\\\"1\\\",\\\"confidence\\\":0.9,\\\"start\\\":13,\\\"end\\\":14,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"zipcode\\\",\\\"target_value\\\":\\\"17510\\\",\\\"original_value\\\":\\\"17510\\\",\\\"confidence\\\":0.9,\\\"start\\\":29,\\\"end\\\":30,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"des. mangun jaya\\\",\\\"original_value\\\":\\\"des . mangun jaya\\\",\\\"confidence\\\":0.8,\\\"start\\\":15,\\\"end\\\":19,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"place_name\\\",\\\"target_value\\\":\\\"kontrakan tingkat bpk. akmaludin\\\",\\\"original_value\\\":\\\"kontrakan tingkat bpk . akmaludin\\\",\\\"confidence\\\":0.8,\\\"start\\\":0,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"jalan\\\",\\\"target_value\\\":\\\"jalan wahana bakti\\\",\\\"original_value\\\":\\\"jalan wahana bakti\\\",\\\"confidence\\\":0.9,\\\"start\\\":6,\\\"end\\\":9,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"Kontrakan Tingkat Bpk. Akmaludin, Jalan Wahana Bakti, RT.3/RW.1, Des. Mangun Jaya, Tambun Selatan, Kab. Bekasi, Jawa Barat 17510, Indonesia\\\",\\\"rest_info\\\":[[\\\"rt\\\",10.0],[\\\"rw\\\",12.0],[\\\"tambun\\\",20.0],[\\\"selatan\\\",21.0],[\\\"kab\\\",23.0],[\\\".\\\",24.0],[\\\"bekasi\\\",25.0],[\\\"jawa\\\",27.0],[\\\"barat\\\",28.0],[\\\"indonesia\\\",31.0]]}\",\n" +
                "\t\t\"ods_id\": \"49be1_7a27c50824a0a8cb5bcfa18a4ff555dce96d50091a6d72c6bf825f4e84369908\",\n" +
                "\t\t\"parsed_ner_result\": \"{}\",\n" +
                "\t\t\"admin_division_4\": \"\",\n" +
                "\t\t\"completeness_type\": \"5\",\n" +
                "\t\t\"admin_division_2\": \"kab. bekasi\",\n" +
                "\t\t\"admin_division_3\": \"tambun selatan\",\n" +
                "\t\t\"raw_address\": \"jl. wahana bakti rt 03/01 des. mangun jaya kontrakan tingkat bpk. akmaludin no pintu 22 \"\n" +
                "\t},\n" +
                "\t\"common_info\": {\n" +
                "\t\t\"confidence\": 15,\n" +
                "\t\t\"copyright\": true,\n" +
                "\t\t\"source_name\": \"user\",\n" +
                "\t\t\"source_version\": \"test_20240618-1449\"\n" +
                "\t},\n" +
                "\t\"poi_info\": {\n" +
                "\t\t\"name_info\": {\n" +
                "\t\t\t\"name\": {\n" +
                "\t\t\t\t\"id\": \"Kontrakan Tingkat Bpk. Akmaludin\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"alias_name\": []\n" +
                "\t\t},\n" +
                "\t\t\"category\": {\n" +
                "\t\t\t\"value\": \"\",\n" +
                "\t\t\t\"code\": \"\"\n" +
                "\t\t}\n" +
                "\t},\n" +
                "\t\"address_info\": {\n" +
                "\t\t\"formatted_address\": {\n" +
                "\t\t\t\"id\": \"Kontrakan Tingkat Bpk. Akmaludin, Jalan Wahana Bakti, RT.3/RW.1, Des. Mangun Jaya, Tambun Selatan, Kab. Bekasi, Jawa Barat 17510, Indonesia\"\n" +
                "\t\t},\n" +
                "\t\t\"partial_formatted_address\": {\n" +
                "\t\t\t\"id\": \"Kontrakan Tingkat Bpk. Akmaludin, Jalan Wahana Bakti, RT.3/RW.1, Des. Mangun Jaya\"\n" +
                "\t\t},\n" +
                "\t\t\"alias_formatted_address\": [],\n" +
                "\t\t\"address_component\": {\n" +
                "\t\t\t\"area_info\": {\n" +
                "\t\t\t\t\"area_1\": {\n" +
                "\t\t\t\t\t\"id\": {\n" +
                "\t\t\t\t\t\t\"value\": \"1\",\n" +
                "\t\t\t\t\t\t\"lang_code\": \"id\",\n" +
                "\t\t\t\t\t\t\"area_number\": \"\",\n" +
                "\t\t\t\t\t\t\"tag\": \"rw\"\n" +
                "\t\t\t\t\t}\n" +
                "\t\t\t\t},\n" +
                "\t\t\t\t\"area_3\": {\n" +
                "\t\t\t\t\t\"id\": {\n" +
                "\t\t\t\t\t\t\"value\": \"\",\n" +
                "\t\t\t\t\t\t\"lang_code\": \"id\",\n" +
                "\t\t\t\t\t\t\"area_number\": \"\",\n" +
                "\t\t\t\t\t\t\"tag\": \"block\"\n" +
                "\t\t\t\t\t}\n" +
                "\t\t\t\t},\n" +
                "\t\t\t\t\"area_2\": {\n" +
                "\t\t\t\t\t\"id\": {\n" +
                "\t\t\t\t\t\t\"value\": \"3\",\n" +
                "\t\t\t\t\t\t\"lang_code\": \"id\",\n" +
                "\t\t\t\t\t\t\"area_number\": \"\",\n" +
                "\t\t\t\t\t\t\"tag\": \"rt\"\n" +
                "\t\t\t\t\t}\n" +
                "\t\t\t\t}\n" +
                "\t\t\t},\n" +
                "\t\t\t\"street_info\": {\n" +
                "\t\t\t\t\"street_1\": {\n" +
                "\t\t\t\t\t\"id\": {\n" +
                "\t\t\t\t\t\t\"street_name\": \"Jalan Wahana Bakti\",\n" +
                "\t\t\t\t\t\t\"lang_code\": \"id\",\n" +
                "\t\t\t\t\t\t\"street_number\": \"\",\n" +
                "\t\t\t\t\t\t\"tag\": \"jalan\",\n" +
                "\t\t\t\t\t\t\"value\": \"Jalan Wahana Bakti\"\n" +
                "\t\t\t\t\t}\n" +
                "\t\t\t\t},\n" +
                "\t\t\t\t\"street_2\": {\n" +
                "\t\t\t\t\t\"id\": {\n" +
                "\t\t\t\t\t\t\"street_name\": \"\",\n" +
                "\t\t\t\t\t\t\"lang_code\": \"id\",\n" +
                "\t\t\t\t\t\t\"street_number\": \"\",\n" +
                "\t\t\t\t\t\t\"tag\": \"gang\",\n" +
                "\t\t\t\t\t\t\"value\": \"\"\n" +
                "\t\t\t\t\t}\n" +
                "\t\t\t\t}\n" +
                "\t\t\t},\n" +
                "\t\t\t\"building_number\": \"\",\n" +
                "\t\t\t\"house_number\": \"\",\n" +
                "\t\t\t\"floor_number\": \"\",\n" +
                "\t\t\t\"room_number\": \"\",\n" +
                "\t\t\t\"others\": {\n" +
                "\t\t\t\t\"poi_name\": \"Kontrakan Tingkat Bpk. Akmaludin\"\n" +
                "\t\t\t}\n" +
                "\t\t},\n" +
                "\t\t\"raw_address\": [{\n" +
                "\t\t\t\"value\": \"jl. wahana bakti rt 03/01 des. mangun jaya kontrakan tingkat bpk. akmaludin no pintu 22 \",\n" +
                "\t\t\t\"lang_code\": \"id\"\n" +
                "\t\t}]\n" +
                "\t},\n" +
                "\t\"admin_info\": {\n" +
                "\t\t\"zipcode\": [\"17510\"],\n" +
                "\t\t\"admin_division\": {\n" +
                "\t\t\t\"region\": \"ID\",\n" +
                "\t\t\t\"admin_division_1\": {\n" +
                "\t\t\t\t\"value\": \"Jawa Barat\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_2\": {\n" +
                "\t\t\t\t\"value\": \"Kab. Bekasi\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_3\": {\n" +
                "\t\t\t\t\"value\": \"Tambun Selatan\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_4\": {\n" +
                "\t\t\t\t\"value\": \"Des. Mangun Jaya\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_5\": {\n" +
                "\t\t\t\t\"value\": \"\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_6\": {\n" +
                "\t\t\t\t\"value\": \"\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_7\": {\n" +
                "\t\t\t\t\"value\": \"\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_8\": {\n" +
                "\t\t\t\t\"value\": \"\"\n" +
                "\t\t\t}\n" +
                "\t\t}\n" +
                "\t},\n" +
                "\t\"location_info\": {\n" +
                "\t\t\"center\": {\n" +
                "\t\t\t\"confidence\": 15,\n" +
                "\t\t\t\"lat\": -6.247647,\n" +
                "\t\t\t\"lon\": 107.056454\n" +
                "\t\t},\n" +
                "\t\t\"geometry\": \"\"\n" +
                "\t},\n" +
                "\t\"debug_info\": {\n" +
                "\t\t\"trace_id\": [\"b789f0fc-f0f8-428a-bf9c-704ce6e2cc28\"],\n" +
                "\t\t\"health_check\": [],\n" +
                "\t\t\"ctime\": 1718698089951,\n" +
                "\t\t\"mtime\": 1718698089951,\n" +
                "\t\t\"message_type\": \"new_poi\",\n" +
                "\t\t\"version\": \"test_20240618-1449\"\n" +
                "\t}\n" +
                "}";
        PPSchema pp = GsonUtil.GsonToBean(j, PPSchema.class);
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        List<String> ret = AipVectorGen.prepareInputFromPPForID(pp, traceMsg);
        System.out.println( "" + ret);
        System.out.println("done");
    }
}