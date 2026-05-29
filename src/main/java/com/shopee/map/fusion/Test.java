package com.shopee.map.fusion;

import com.amazonaws.services.s3.model.JSONOutput;
import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.shopee.map.filter.Filter;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.*;
import com.shopee.map.standardization.UnivasalOperator.GenerateFmt;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.utils.GsonUtil;
import okhttp3.*;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.hashids.Hashids;

import java.io.*;
import java.lang.reflect.Type;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.stream.Collectors;

import static com.shopee.map.standardization.IDProcess.StandarlizeComponentsID.ner_street_split;
import static com.shopee.map.utils.CommonUtil.*;

public class Test {

    @org.junit.Test
    public void testMapSort(){
        Comparator<PPSchema> AddressComparator = new Comparator<PPSchema>() {
            @Override
            public int compare(PPSchema p1, PPSchema p2) {
                if (Integer.parseInt(p1.getExtra_info().get("completeness_type")) !=  Integer.parseInt(p2.getExtra_info().get("completeness_type")))
                    return Integer.compare(Integer.parseInt(p1.getExtra_info().get("completeness_type")),Integer.parseInt(p2.getExtra_info().get("completeness_type")));
                if (Double.parseDouble(p1.getExtra_info().get("admin_division_3_confidence")) != Double.parseDouble(p2.getExtra_info().get("admin_division_3_confidence")))
                    return Double.compare(Double.parseDouble(p1.getExtra_info().get("admin_division_3_confidence")),Double.parseDouble(p2.getExtra_info().get("admin_division_3_confidence")));
                return Integer.compare(p1.getCommon_info().getConfidence(),p2.getCommon_info().getConfidence());
            }
        };
        String s = "{\"pp_id\":\"e6VNAZrejqF15Wzv6a\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"admin_division_1\":\"Hà Nội\",\"ner_result_json\":\"{\\\"Err_Num\\\":0,\\\"Err_Msg\\\":\\\"Ok\\\",\\\"Host\\\":\\\"Address-Ner-Vn-3914900010-D4cd6fc4b-Swh2f\\\",\\\"Result\\\":{\\\"Entities\\\":[{\\\"Type\\\":\\\"Admin_Division_1\\\",\\\"Target_Value\\\":\\\"Hà Nội\\\",\\\"Confidence\\\":1.0,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Input\\\"},{\\\"Type\\\":\\\"Admin_Division_2\\\",\\\"Target_Value\\\":\\\"Quận Hoàng Mai\\\",\\\"Confidence\\\":1.0,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Input\\\"},{\\\"Type\\\":\\\"Admin_Division_3\\\",\\\"Target_Value\\\":\\\"Phường Thanh Trì\\\",\\\"Confidence\\\":1.0,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Input\\\"},{\\\"Type\\\":\\\"Alley\\\",\\\"Target_Value\\\":\\\"Ngõ 200\\\",\\\"Original_Value\\\":\\\"Ngõ 200\\\",\\\"Confidence\\\":0.98,\\\"Start\\\":1,\\\"End\\\":3,\\\"Source\\\":\\\"Regex\\\"},{\\\"Type\\\":\\\"Street\\\",\\\"Target_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Original_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Confidence\\\":0.86,\\\"Start\\\":3,\\\"End\\\":5,\\\"Source\\\":\\\"Model\\\"},{\\\"Type\\\":\\\"Street_Name\\\",\\\"Target_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Original_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Confidence\\\":0.86,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Model\\\"},{\\\"Type\\\":\\\"House_Number\\\",\\\"Target_Value\\\":\\\"200/2\\\",\\\"Original_Value\\\":\\\"200/2\\\",\\\"Confidence\\\":0.93,\\\"Start\\\":0,\\\"End\\\":1,\\\"Source\\\":\\\"Regex\\\"}],\\\"Formatted_Address\\\":\\\"\\\",\\\"Rest_Info\\\":[]}}\",\"admin_division_1_confidence\":\"0.019354839\",\"pp_vector_list_json\":\"[0.061176986,1.5217824,0.83035266,0.0552655,-0.24504542,-0.34598017,0.48116016,1.072614,-0.27208996,0.50882316,-0.22631535,-0.624536,2.2444212,0.2797406,-1.0066894,-0.28962374,-0.91721797,1.4226183,0.014013886,1.1396943,0.60122895,1.1878117,-0.94962764,0.6791871,-0.7640102,-0.048932284,1.1508439,-1.1604117,0.29523382,-1.280067,0.62272906,-0.9638772,-0.70896256,4.9915724,-0.14690386,0.16004077,2.3162613,1.2935079,-1.1220821,-0.45306495,-0.11618975,0.6723356,2.364537,-1.0765753,1.2260067,1.2979637,-1.1173953,0.22547036,-0.12898499,-0.37535772,0.34123868,-1.366351,0.55844796,0.025940001,-0.013777733,0.25044584,-0.46187067,-0.54634136,0.32903665,2.343127,1.9355198,0.29726362,1.26043,0.23282129]\",\"fmt_ner_result_json\":\"{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"Hà Nội\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"Quận Hoàng Mai\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"Phường Vĩnh Hưng\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"alley\\\",\\\"target_value\\\":\\\"Ngõ 200\\\",\\\"original_value\\\":\\\"ngõ 200\\\",\\\"confidence\\\":0.98,\\\"start\\\":2,\\\"end\\\":4,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"vĩnh hưng\\\",\\\"original_value\\\":\\\"vĩnh hưng\\\",\\\"confidence\\\":0.86,\\\"start\\\":4,\\\"end\\\":6,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"vĩnh hưng\\\",\\\"original_value\\\":\\\"vĩnh hưng\\\",\\\"confidence\\\":0.86,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"200/2\\\",\\\"original_value\\\":\\\"200/2\\\",\\\"confidence\\\":0.93,\\\"start\\\":0,\\\"end\\\":1,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"Quận hoàng mai\\\",\\\"original_value\\\":\\\"quận hoàng mai\\\",\\\"confidence\\\":0.85,\\\"start\\\":11,\\\"end\\\":14,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"Phường vĩnh hưng\\\",\\\"original_value\\\":\\\"phường vĩnh hưng\\\",\\\"confidence\\\":0.81,\\\"start\\\":7,\\\"end\\\":10,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"\\\",\\\"rest_info\\\":[[\\\",\\\",1.0],[\\\",\\\",6.0],[\\\",\\\",10.0],[\\\",\\\",14.0],[\\\"hà\\\",15.0],[\\\"nội\\\",16.0],[\\\",\\\",17.0],[\\\"việt\\\",18.0],[\\\"nam\\\",19.0]]}\",\"admin_division_2_confidence\":\"0.019354839\",\"admin_division_3_confidence\":\"0.020\",\"describe\":\"\",\"ods_id\":\"836b8_1471835936_565396988\",\"admin_division_4\":\"\",\"completeness_type\":\"4\",\"admin_division_2\":\"Quận Hoàng Mai\",\"admin_division_3\":\"Phường Thanh Trì\",\"raw_address\":\"200/2 Ngõ 200 Vĩnh Hưng\"},\"common_info\":{\"confidence\":18,\"copyright\":true,\"source_name\":\"user\",\"source_version\":\"20240710test\"},\"poi_info\":{\"name_info\":{\"name\":{\"vi\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"vi\":\"200/2, Ngõ 200 Vĩnh Hưng, Phường Vĩnh Hưng, Quận Hoàng Mai, Hà Nội, Việt Nam\"},\"partial_formatted_address\":{\"vi\":\"200/2, Ngõ 200 Vĩnh Hưng\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"neighborhood\"}},\"area_4\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"block\"}},\"area_3\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"lot\"}},\"area_2\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"group\"}}},\"street_info\":{\"street_1\":{\"vi\":{\"street_name\":\"Vĩnh Hưng\",\"lang_code\":\"vi\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"Vĩnh Hưng\"}},\"street_2\":{\"vi\":{\"street_name\":\"\",\"lang_code\":\"vi\",\"street_number\":\"\",\"tag\":\"alley\",\"value\":\"Ngõ 200\"}}},\"building_number\":\"\",\"house_number\":\"200/2\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"200/2 Ngõ 200 Vĩnh Hưng\",\"lang_code\":\"vi\"}]},\"admin_info\":{\"zipcode\":[\"\"],\"admin_division\":{\"region\":\"VN\",\"admin_division_1\":{\"value\":\"Hà Nội\"},\"admin_division_2\":{\"value\":\"Quận Hoàng Mai\"},\"admin_division_3\":{\"value\":\"Phường Vĩnh Hưng\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":18,\"lat\":20.99045737910029,\"lon\":105.8823280222714},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"603ad275-cda3-4ab5-bcea-8f7a53178d16\"],\"health_check\":[],\"ctime\":1720597647063,\"mtime\":1720597647063,\"message_type\":\"new_poi\",\"version\":\"20240710test\"}}";
        String s1 = "{\"pp_id\":\"e6VNAZrejqF15Wzv6a\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"admin_division_1\":\"Hà Nội\",\"ner_result_json\":\"{\\\"Err_Num\\\":0,\\\"Err_Msg\\\":\\\"Ok\\\",\\\"Host\\\":\\\"Address-Ner-Vn-3914900010-D4cd6fc4b-Swh2f\\\",\\\"Result\\\":{\\\"Entities\\\":[{\\\"Type\\\":\\\"Admin_Division_1\\\",\\\"Target_Value\\\":\\\"Hà Nội\\\",\\\"Confidence\\\":1.0,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Input\\\"},{\\\"Type\\\":\\\"Admin_Division_2\\\",\\\"Target_Value\\\":\\\"Quận Hoàng Mai\\\",\\\"Confidence\\\":1.0,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Input\\\"},{\\\"Type\\\":\\\"Admin_Division_3\\\",\\\"Target_Value\\\":\\\"Phường Thanh Trì\\\",\\\"Confidence\\\":1.0,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Input\\\"},{\\\"Type\\\":\\\"Alley\\\",\\\"Target_Value\\\":\\\"Ngõ 200\\\",\\\"Original_Value\\\":\\\"Ngõ 200\\\",\\\"Confidence\\\":0.98,\\\"Start\\\":1,\\\"End\\\":3,\\\"Source\\\":\\\"Regex\\\"},{\\\"Type\\\":\\\"Street\\\",\\\"Target_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Original_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Confidence\\\":0.86,\\\"Start\\\":3,\\\"End\\\":5,\\\"Source\\\":\\\"Model\\\"},{\\\"Type\\\":\\\"Street_Name\\\",\\\"Target_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Original_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Confidence\\\":0.86,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Model\\\"},{\\\"Type\\\":\\\"House_Number\\\",\\\"Target_Value\\\":\\\"200/2\\\",\\\"Original_Value\\\":\\\"200/2\\\",\\\"Confidence\\\":0.93,\\\"Start\\\":0,\\\"End\\\":1,\\\"Source\\\":\\\"Regex\\\"}],\\\"Formatted_Address\\\":\\\"\\\",\\\"Rest_Info\\\":[]}}\",\"admin_division_1_confidence\":\"0.019354839\",\"pp_vector_list_json\":\"[0.061176986,1.5217824,0.83035266,0.0552655,-0.24504542,-0.34598017,0.48116016,1.072614,-0.27208996,0.50882316,-0.22631535,-0.624536,2.2444212,0.2797406,-1.0066894,-0.28962374,-0.91721797,1.4226183,0.014013886,1.1396943,0.60122895,1.1878117,-0.94962764,0.6791871,-0.7640102,-0.048932284,1.1508439,-1.1604117,0.29523382,-1.280067,0.62272906,-0.9638772,-0.70896256,4.9915724,-0.14690386,0.16004077,2.3162613,1.2935079,-1.1220821,-0.45306495,-0.11618975,0.6723356,2.364537,-1.0765753,1.2260067,1.2979637,-1.1173953,0.22547036,-0.12898499,-0.37535772,0.34123868,-1.366351,0.55844796,0.025940001,-0.013777733,0.25044584,-0.46187067,-0.54634136,0.32903665,2.343127,1.9355198,0.29726362,1.26043,0.23282129]\",\"fmt_ner_result_json\":\"{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"Hà Nội\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"Quận Hoàng Mai\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"Phường Vĩnh Hưng\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"alley\\\",\\\"target_value\\\":\\\"Ngõ 200\\\",\\\"original_value\\\":\\\"ngõ 200\\\",\\\"confidence\\\":0.98,\\\"start\\\":2,\\\"end\\\":4,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"vĩnh hưng\\\",\\\"original_value\\\":\\\"vĩnh hưng\\\",\\\"confidence\\\":0.86,\\\"start\\\":4,\\\"end\\\":6,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"vĩnh hưng\\\",\\\"original_value\\\":\\\"vĩnh hưng\\\",\\\"confidence\\\":0.86,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"200/2\\\",\\\"original_value\\\":\\\"200/2\\\",\\\"confidence\\\":0.93,\\\"start\\\":0,\\\"end\\\":1,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"Quận hoàng mai\\\",\\\"original_value\\\":\\\"quận hoàng mai\\\",\\\"confidence\\\":0.85,\\\"start\\\":11,\\\"end\\\":14,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"Phường vĩnh hưng\\\",\\\"original_value\\\":\\\"phường vĩnh hưng\\\",\\\"confidence\\\":0.81,\\\"start\\\":7,\\\"end\\\":10,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"\\\",\\\"rest_info\\\":[[\\\",\\\",1.0],[\\\",\\\",6.0],[\\\",\\\",10.0],[\\\",\\\",14.0],[\\\"hà\\\",15.0],[\\\"nội\\\",16.0],[\\\",\\\",17.0],[\\\"việt\\\",18.0],[\\\"nam\\\",19.0]]}\",\"admin_division_2_confidence\":\"0.019354839\",\"admin_division_3_confidence\":\"0.020\",\"describe\":\"\",\"ods_id\":\"836b8_1471835936_565396988\",\"admin_division_4\":\"\",\"completeness_type\":\"3\",\"admin_division_2\":\"Quận Hoàng Mai\",\"admin_division_3\":\"Phường Thanh Trì\",\"raw_address\":\"200/2 Ngõ 200 Vĩnh Hưng\"},\"common_info\":{\"confidence\":18,\"copyright\":true,\"source_name\":\"user\",\"source_version\":\"20240710test\"},\"poi_info\":{\"name_info\":{\"name\":{\"vi\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"vi\":\"200/2, Ngõ 200 Vĩnh Hưng, Phường Vĩnh Hưng, Quận Hoàng Mai, Hà Nội, Việt Nam\"},\"partial_formatted_address\":{\"vi\":\"200/2, Ngõ 200 Vĩnh Hưng\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"neighborhood\"}},\"area_4\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"block\"}},\"area_3\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"lot\"}},\"area_2\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"group\"}}},\"street_info\":{\"street_1\":{\"vi\":{\"street_name\":\"Vĩnh Hưng\",\"lang_code\":\"vi\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"Vĩnh Hưng\"}},\"street_2\":{\"vi\":{\"street_name\":\"\",\"lang_code\":\"vi\",\"street_number\":\"\",\"tag\":\"alley\",\"value\":\"Ngõ 200\"}}},\"building_number\":\"\",\"house_number\":\"200/2\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"200/2 Ngõ 200 Vĩnh Hưng\",\"lang_code\":\"vi\"}]},\"admin_info\":{\"zipcode\":[\"\"],\"admin_division\":{\"region\":\"VN\",\"admin_division_1\":{\"value\":\"Hà Nội\"},\"admin_division_2\":{\"value\":\"Quận Hoàng Mai\"},\"admin_division_3\":{\"value\":\"Phường Vĩnh Hưng\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":18,\"lat\":20.99045737910029,\"lon\":105.8823280222714},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"603ad275-cda3-4ab5-bcea-8f7a53178d16\"],\"health_check\":[],\"ctime\":1720597647063,\"mtime\":1720597647063,\"message_type\":\"new_poi\",\"version\":\"20240710test\"}}";
        String s2 = "{\"pp_id\":\"e6VNAZrejqF15Wzv6a\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"admin_division_1\":\"Hà Nội\",\"ner_result_json\":\"{\\\"Err_Num\\\":0,\\\"Err_Msg\\\":\\\"Ok\\\",\\\"Host\\\":\\\"Address-Ner-Vn-3914900010-D4cd6fc4b-Swh2f\\\",\\\"Result\\\":{\\\"Entities\\\":[{\\\"Type\\\":\\\"Admin_Division_1\\\",\\\"Target_Value\\\":\\\"Hà Nội\\\",\\\"Confidence\\\":1.0,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Input\\\"},{\\\"Type\\\":\\\"Admin_Division_2\\\",\\\"Target_Value\\\":\\\"Quận Hoàng Mai\\\",\\\"Confidence\\\":1.0,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Input\\\"},{\\\"Type\\\":\\\"Admin_Division_3\\\",\\\"Target_Value\\\":\\\"Phường Thanh Trì\\\",\\\"Confidence\\\":1.0,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Input\\\"},{\\\"Type\\\":\\\"Alley\\\",\\\"Target_Value\\\":\\\"Ngõ 200\\\",\\\"Original_Value\\\":\\\"Ngõ 200\\\",\\\"Confidence\\\":0.98,\\\"Start\\\":1,\\\"End\\\":3,\\\"Source\\\":\\\"Regex\\\"},{\\\"Type\\\":\\\"Street\\\",\\\"Target_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Original_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Confidence\\\":0.86,\\\"Start\\\":3,\\\"End\\\":5,\\\"Source\\\":\\\"Model\\\"},{\\\"Type\\\":\\\"Street_Name\\\",\\\"Target_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Original_Value\\\":\\\"Vĩnh Hưng\\\",\\\"Confidence\\\":0.86,\\\"Start\\\":-1,\\\"End\\\":-1,\\\"Source\\\":\\\"Model\\\"},{\\\"Type\\\":\\\"House_Number\\\",\\\"Target_Value\\\":\\\"200/2\\\",\\\"Original_Value\\\":\\\"200/2\\\",\\\"Confidence\\\":0.93,\\\"Start\\\":0,\\\"End\\\":1,\\\"Source\\\":\\\"Regex\\\"}],\\\"Formatted_Address\\\":\\\"\\\",\\\"Rest_Info\\\":[]}}\",\"admin_division_1_confidence\":\"0.019354839\",\"pp_vector_list_json\":\"[0.061176986,1.5217824,0.83035266,0.0552655,-0.24504542,-0.34598017,0.48116016,1.072614,-0.27208996,0.50882316,-0.22631535,-0.624536,2.2444212,0.2797406,-1.0066894,-0.28962374,-0.91721797,1.4226183,0.014013886,1.1396943,0.60122895,1.1878117,-0.94962764,0.6791871,-0.7640102,-0.048932284,1.1508439,-1.1604117,0.29523382,-1.280067,0.62272906,-0.9638772,-0.70896256,4.9915724,-0.14690386,0.16004077,2.3162613,1.2935079,-1.1220821,-0.45306495,-0.11618975,0.6723356,2.364537,-1.0765753,1.2260067,1.2979637,-1.1173953,0.22547036,-0.12898499,-0.37535772,0.34123868,-1.366351,0.55844796,0.025940001,-0.013777733,0.25044584,-0.46187067,-0.54634136,0.32903665,2.343127,1.9355198,0.29726362,1.26043,0.23282129]\",\"fmt_ner_result_json\":\"{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"Hà Nội\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"Quận Hoàng Mai\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"Phường Vĩnh Hưng\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"alley\\\",\\\"target_value\\\":\\\"Ngõ 200\\\",\\\"original_value\\\":\\\"ngõ 200\\\",\\\"confidence\\\":0.98,\\\"start\\\":2,\\\"end\\\":4,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"vĩnh hưng\\\",\\\"original_value\\\":\\\"vĩnh hưng\\\",\\\"confidence\\\":0.86,\\\"start\\\":4,\\\"end\\\":6,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"vĩnh hưng\\\",\\\"original_value\\\":\\\"vĩnh hưng\\\",\\\"confidence\\\":0.86,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"200/2\\\",\\\"original_value\\\":\\\"200/2\\\",\\\"confidence\\\":0.93,\\\"start\\\":0,\\\"end\\\":1,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"Quận hoàng mai\\\",\\\"original_value\\\":\\\"quận hoàng mai\\\",\\\"confidence\\\":0.85,\\\"start\\\":11,\\\"end\\\":14,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"Phường vĩnh hưng\\\",\\\"original_value\\\":\\\"phường vĩnh hưng\\\",\\\"confidence\\\":0.81,\\\"start\\\":7,\\\"end\\\":10,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"\\\",\\\"rest_info\\\":[[\\\",\\\",1.0],[\\\",\\\",6.0],[\\\",\\\",10.0],[\\\",\\\",14.0],[\\\"hà\\\",15.0],[\\\"nội\\\",16.0],[\\\",\\\",17.0],[\\\"việt\\\",18.0],[\\\"nam\\\",19.0]]}\",\"admin_division_2_confidence\":\"0.019354839\",\"admin_division_3_confidence\":\"0.020\",\"describe\":\"\",\"ods_id\":\"836b8_1471835936_565396988\",\"admin_division_4\":\"\",\"completeness_type\":\"3\",\"admin_division_2\":\"Quận Hoàng Mai\",\"admin_division_3\":\"Phường Thanh Trì\",\"raw_address\":\"200/2 Ngõ 200 Vĩnh Hưng\"},\"common_info\":{\"confidence\":15,\"copyright\":true,\"source_name\":\"user\",\"source_version\":\"20240710test\"},\"poi_info\":{\"name_info\":{\"name\":{\"vi\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"vi\":\"200/2, Ngõ 200 Vĩnh Hưng, Phường Vĩnh Hưng, Quận Hoàng Mai, Hà Nội, Việt Nam\"},\"partial_formatted_address\":{\"vi\":\"200/2, Ngõ 200 Vĩnh Hưng\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"neighborhood\"}},\"area_4\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"block\"}},\"area_3\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"lot\"}},\"area_2\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"group\"}}},\"street_info\":{\"street_1\":{\"vi\":{\"street_name\":\"Vĩnh Hưng\",\"lang_code\":\"vi\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"Vĩnh Hưng\"}},\"street_2\":{\"vi\":{\"street_name\":\"\",\"lang_code\":\"vi\",\"street_number\":\"\",\"tag\":\"alley\",\"value\":\"Ngõ 200\"}}},\"building_number\":\"\",\"house_number\":\"200/2\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"200/2 Ngõ 200 Vĩnh Hưng\",\"lang_code\":\"vi\"}]},\"admin_info\":{\"zipcode\":[\"\"],\"admin_division\":{\"region\":\"VN\",\"admin_division_1\":{\"value\":\"Hà Nội\"},\"admin_division_2\":{\"value\":\"Quận Hoàng Mai\"},\"admin_division_3\":{\"value\":\"Phường Vĩnh Hưng\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":18,\"lat\":20.99045737910029,\"lon\":105.8823280222714},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"603ad275-cda3-4ab5-bcea-8f7a53178d16\"],\"health_check\":[],\"ctime\":1720597647063,\"mtime\":1720597647063,\"message_type\":\"new_poi\",\"version\":\"20240710test\"}}";

        PPSchema p1 = GsonUtil.GsonToBean(s,PPSchema.class);
        PPSchema p2 = GsonUtil.GsonToBean(s1,PPSchema.class);
        PPSchema p3 = GsonUtil.GsonToBean(s2,PPSchema.class);
        p1.getExtra_info().put("completeness_type","3");
        p1.getExtra_info().put("admin_division_3_confidence","0.200");
        p1.getCommon_info().setConfidence(20);

        PPSchema[] pps = new PPSchema[3];
        pps[0] = p1;
        pps[1] = p2;
        pps[2] = p3;
        PPSchema max = Arrays.stream(pps).max(AddressComparator).get();
        System.out.println(max.getExtra_info().get("completeness_type"));
        System.out.println(max.getExtra_info().get("admin_division_3_confidence"));
        System.out.println(max.getCommon_info().getConfidence());

    }


    @org.junit.Test
    public void testGsonToPP(){
//        String jsonStr = "{\"pp_id\": \"1663810057_2022-08-055936284\", \"is_deleted\": false, \"place_type\": 0, \"common_info\": {\"confidence\": 65, \"copyright\": true, \"source_name\": \"EX_TO\", \"source_version\": \"2022-08-05\"}, \"poi_info\": {\"name_info\": {\"name\": {\"id\": \"lovely behel gallery\"}}, \"category\": null}, \"address_info\": {\"formatted_address\": {\"id\": \"Lovely Behel Gallery, Jalan Raya Cinunuk, Cimekar, Cileunyi, Kab. Bandung, Jawa Barat 40393, Indonesia\"}, \"partial_formatted_address\": {\"id\": \"Lovely Behel Gallery, Jalan Raya Cinunuk, Cimekar\"}, \"alias_formatted_address\": null, \"raw_address\": null, \"address_component\": {\"area_info\": null, \"street_info\": {\"street_1\": {\"id\": {\"lang_code\": \"id\", \"value\": \"jalan raya cinunuk\", \"street_number\": null, \"tag\": \"jalan\", \"source_version\": \"2022-08-05\", \"confidence\": 65}}}, \"building_number\": null, \"floor_number\": null, \"room_number\": null, \"house_number\": null}}, \"admin_info\": {\"admin_division\": {\"admin_division_1\": {\"value\": \"Jawa Barat\", \"source_version\": \"2022-08-05\", \"confidence\": 65}, \"admin_division_2\": {\"value\": \"Kab. Bandung\", \"source_version\": \"2022-08-05\", \"confidence\": 65}, \"admin_division_3\": {\"value\": \"Cileunyi\", \"source_version\": \"2022-08-05\", \"confidence\": 65}, \"admin_division_4\": {\"value\": \"Cimekar\", \"source_version\": \"2022-08-05\", \"confidence\": 65}, \"admin_division_5\": null, \"admin_division_6\": null, \"admin_division_7\": null, \"admin_division_8\": null}, \"zipcode\": null}, \"location_info\": {\"center\": {\"latitude\": -6.938794136047363, \"longitude\": 107.73819732666016, \"source_version\": \"2022-08-05\", \"confidence\": 65}, \"geometry\": null}}";
//        PPSchema ppSchema = GsonUtil.GsonToBean(jsonStr, PPSchema.class);
//        System.out.println(ppSchema);
        String s = "{\"place_id\": \"0241e570-7f0f-4ecf-bcd4-25aac46a8bb9\", \"street_name\": \"\", \"longitude\": 105.186293, \"latitude\": -5.6376913, \"house_number\": \"\", \"zipcode\": \"35351\", \"admin1\": \"Lampung\", \"admin2\": \"Pesawaran\", \"admin3\": \"Padang Cermin\", \"admin4\": null, \"rw\": null, \"rt\": null, \"block\": null, \"address\": \",,,\", \"place_name\": \"Dela Cell\", \"country\": \"ID\"}";
        ODSHereSchema indexSchema = GsonUtil.GsonToBean(s, ODSHereSchema.class);
        System.out.println(indexSchema);
        System.out.println(indexSchema.getAdmin4());

        System.out.println(GsonUtil.BeanToJson(indexSchema));


    }
    @org.junit.Test
    public void testGson(){
        String s = sha256("Hà Nội_Quận Thanh Xuân_Phường Khương Mai_10 ngõ 218 định công, định công, thanh xuân, hà nội, việt nam");
        System.out.println(s);
        System.out.println(Double.parseDouble("6.390074395391683E-4") < 0.0006);
    }

    @org.junit.Test
    public void TestTimer(){
        Comparator<Integer> c = new Comparator<Integer>() {
            @Override
            public int compare(Integer o1, Integer o2) {
                return Integer.compare(o1,o2);
            }
        };
        Integer[] s = {3,5,7,3,5,3,235,3,5,67};
        System.out.println(Arrays.stream(s).max(c).get());

    }
    @org.junit.jupiter.api.Test
    void testTimeStamp(){
        long l = System.currentTimeMillis();
        System.out.println(l);
    }
    @org.junit.jupiter.api.Test
    void dateToTimeStamp() throws ParseException {
        String time = "2022-11-01 00:00:00";
        Date parse = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(time);
        Long time1 = parse.getTime();
        System.out.println(time + " >> " + time1);
    }

    @org.junit.Test
    public void testEsSchema() throws IOException {
        String[] split = "6VNlme4bQTpkEjyk9_spx_driver".split("_", 2);
        System.out.println(Arrays.asList(split));
        System.out.println(split[1].equals(AccessUtil.SpxDriver));
        System.out.println(split[1]);


        String s = "63VNEwZOrvi5vwA0Lv_spx_driver,9aVNNRBNknS9AnpawV_spx_driver,e3VNKOVpV9tl3l5GWQ_user,6eVN4lrEe9CpG2a5RN_user,d5THNWj6zSwzM3G1g_address_std";
        String[] pp_ids = s.split(",");
        String address_std_pp_id = Arrays.stream(pp_ids).filter(pp_id -> pp_id.split("_", 2)[1].equals(AccessUtil.AddressStd)).findFirst().orElse(null);
        System.out.println(address_std_pp_id.split("_")[0]);
    }

    @org.junit.jupiter.api.Test
    void testNewDynamicConfig(){
        Timer timer = new Timer();
        timer.schedule(new TimerTask() {
            @Override
            public void run() {
                DynamicConfig dynamicConfig = S3Util.getDynamicConfig();
                System.out.println("dynamicConfig.getDatasource() = " + dynamicConfig.getDatasource());
                System.out.println("dynamicConfig.getAddress() = " + dynamicConfig.getAddress());
                System.out.println("dynamicConfig.getLocation() = " + dynamicConfig.getLocation());

            }
        },0,5000);
        while(true){}
    }

    @org.junit.jupiter.api.Test
    void TestLogger(){
        IndexSchema index = new IndexSchema();
        System.out.println(index.getDebug_info());
        index.getDebug_info().setCtime(System.currentTimeMillis());
        System.out.println(index.getDebug_info());
    }

    @org.junit.Test
    public void TestSingleFusion() throws Exception {
        System.out.println("{\"describe\":\"" + "" + "\"}");
    }



    @org.junit.Test
    public void testNer() throws IOException {
        Map<String, String> ner_results = null;

            ner_results = StandardizationAddress.callNer("JAWA BARAT",
                    "KAB. PURWAKARTA",
                    "PURWAKARTA",
                    "Sukamulya 2 Gg. Batu Rt 004 Rw 005 Ciseureuh Purwakarta (Depan sari makeup)");

        System.out.println(ner_results);

        Map<String, String> final_standardization_address = StandardizationAddress.get_standard_address(ner_results);

        System.out.println(GsonUtil.BeanToJson(final_standardization_address));
    }

    @org.junit.Test
    public void testCap() throws IOException {
        String fileName = "src/main/resources/plus_code"; // 文件路径

        List<String> lines = new ArrayList<>();


        try (BufferedReader br = new BufferedReader(new FileReader(fileName))) {
            String line;
            while ((line = br.readLine()) != null) {
                lines.add(line); // 将每行添加到列表中
            }
        } catch (IOException e) {
            e.printStackTrace();
        }

        // 打印列表中的内容
        for (String line : lines) {
            System.out.println(line);
            System.out.println(CommonUtil.removeGPlus(line));
            System.out.println();
        }
    }

    @org.junit.Test
    public void testLambda() throws IOException {
        String s = "{\"pp_id\": \"1663667102_2022-08-05121101837\", \"is_deleted\": false, \"place_type\": 0, \"common_info\": {\"confidence\": 15, \"copyright\": true, \"source_name\": \"IN_US\", \"source_version\": \"2022-08-05\"}, \"poi_info\": {\"name_info\": {\"name\": {\"id\": \"kontrakan bu nani\"}}, \"category\": null}, \"address_info\": {\"formatted_address\": {\"id\": \"Kontrakan Bu Nani, RT.1/RW.8, Kp Babakan Caringin, Ciparay, Kab. Bandung, Jawa Barat 40381, Indonesia\"}, \"partial_formatted_address\": {\"id\": \"Kontrakan Bu Nani, RT.1/RW.8, Kp Babakan Caringin\"}, \"alias_formatted_address\": null, \"raw_address\": [{\"lang_code\": \"id\", \"value\": \"kp babakan caringin rt 01/rw 08 kontrakan bu nani\", \"source_version\": \"2022-08-05\", \"confidence\": 15}], \"address_component\": {\"area_info\": {\"area_1\": {\"id\": {\"lang_code\": \"id\", \"value\": \"8\", \"tag\": \"rw\", \"source_version\": \"2022-08-05\", \"confidence\": 15}}, \"area_2\": {\"id\": {\"lang_code\": \"id\", \"value\": \"1\", \"tag\": \"rt\", \"source_version\": \"2022-08-05\", \"confidence\": 15}}}, \"street_info\": null, \"building_number\": null, \"floor_number\": null, \"room_number\": null, \"house_number\": null}}, \"admin_info\": {\"admin_division\": {\"admin_division_1\": {\"value\": \"Jawa Barat\", \"source_version\": \"2022-08-05\", \"confidence\": 15}, \"admin_division_2\": {\"value\": \"Kab. Bandung\", \"source_version\": \"2022-08-05\", \"confidence\": 15}, \"admin_division_3\": {\"value\": \"Ciparay\", \"source_version\": \"2022-08-05\", \"confidence\": 15}, \"admin_division_4\": null, \"admin_division_5\": {\"value\": \"Kp Babakan Caringin\", \"source_version\": \"2022-08-05\", \"confidence\": 15}, \"admin_division_6\": null, \"admin_division_7\": null, \"admin_division_8\": null}, \"zipcode\": null}, \"location_info\": {\"center\": {\"lat\": -7.030441761016846, \"lon\": 107.71827697753906}, \"geometry\": null}}";
        PPSchema ppSchema = GsonUtil.GsonToBean(s, PPSchema.class);

        ppSchema.getPoi_info().getName_info().getName().clear();
        List<InfoSchema.AddressInfo.Value> alias_formatted_address = new ArrayList<>();
        List<InfoSchema.PoiInfo.NameInfo.Value> alias_name = new ArrayList<>();
        List<InfoSchema.AddressInfo.Value> raw_addresses = new ArrayList<>();
        List<PPSchema> PPs = Arrays.asList(ppSchema);
        PPs.forEach(pp -> {

            Map<String, String> formatted_address = pp.getAddress_info().getFormatted_address();
            formatted_address.forEach((key, value) -> alias_formatted_address.add(new InfoSchema.AddressInfo.Value(value, key)));

            Map<String, String> poiName = pp.getPoi_info().getName_info().getName();
            poiName.forEach((key, value) -> alias_name.add(new InfoSchema.PoiInfo.NameInfo.Value(value, key)));

            raw_addresses.addAll(pp.getAddress_info().getRaw_address());

        });
        System.out.println(alias_formatted_address);
        System.out.println(alias_name);
        System.out.println(raw_addresses);
    }

    @org.junit.Test
    public void testStreamMax() throws Exception {
        List<Integer> integers = Arrays.asList(3, 53, 64, 6, 4, 7, 4, 5);
        System.out.println(integers.stream().max(((o1, o2) -> o1 - o2)).get());
    }
    @org.junit.Test
    public void testRGC() throws Exception {
        RgcUtil.RgcInput rgcInput = new RgcUtil.RgcInput();
        rgcInput.setCountry("ID");
        rgcInput.setLang("ms");
        rgcInput.setDivision_level(4);
        rgcInput.setRequest_type(1);
        rgcInput.setUse_case("FE.BFF.shopee_dl");
        rgcInput.setLon(106.77137908963655);
        rgcInput.setLat(-6.215679155039734);
        RgcUtil.RgcOutPut rgc = RgcUtil.Rgc(rgcInput);
        System.out.println(GsonUtil.BeanToJson(rgcInput));
        System.out.println(rgc);
    }

    @org.junit.Test
    public void testParseNer(){
        System.out.println(removeGPlus("H6H2+VM2, Kec. Kemiling, Kota Bandar Lampung, Lampung, Indonesia"));
    }


    private static void testParseNer(String json_str){
        Map<String, String> ner_map = new HashMap<>();


        Type listType = new TypeToken<List<NerSchema.Entity>>(){}.getType();
        List<NerSchema.Entity> entities = new Gson().fromJson(json_str,listType);


        for (NerSchema.Entity entity : entities) {
            System.out.println(entity.getType() + "\t" + entity.getSource() +"\t" + entity.getTarget_value());
        }
        List<NerSchema.Entity> modelEntities = new ArrayList<>();
        List<NerSchema.Entity> otherEntities = new ArrayList<>();
        entities.forEach(entity -> {
            if (entity.getSource().equals("model"))
                modelEntities.add(entity);
            else
                otherEntities.add(entity);
        });
        otherEntities.addAll(modelEntities);
        entities = otherEntities;
        System.out.println("----------------------------after------------------------");
        for (NerSchema.Entity entity : entities) {
            System.out.println(entity.getType() + "\t" + entity.getSource() +"\t" + entity.getTarget_value());
        }
        System.out.println("----------------------------after------------------------");
        int street_name_count = 1, street_number_count = 1, alley_name_count = 1, alley_number_count = 1,place_name_count = 1;
        String street_name_ori = "", street_number_ori = "", alley_name_ori = "", alley_number_ori =  "";
        for (NerSchema.Entity entity : entities) {
            String type = entity.getType();
            String target_value = entity.getTarget_value();
            String original_value = entity.getOriginal_value();
            if(type.equals("place_name") && ner_map.containsKey(type)){
                ner_map.put(type + "_" + place_name_count + "_other",ner_map.remove(type));
                place_name_count ++;
            } else if ((type.equals("street") || type.equals("alley")) && ner_map.containsKey(type)) {
                ner_map.put(type, ner_map.get(type) + " " + target_value);
            } else if (type.equals("street_name")) {
                street_name_ori = original_value;
                if (ner_map.containsKey(type)){
                    ner_map.put(type + "_" + street_name_count + "_other", ner_map.remove(type));
                    street_name_count++;
                }
                ner_map.put(type, target_value);
            } else if (type.equals("street_number")) {
                street_number_ori = original_value;
                if (ner_map.containsKey(type)){
                    ner_map.put(type + "_" + street_number_count + "_other", ner_map.remove(type));
                    street_number_count++;
                }
                ner_map.put(type,target_value);
            } else if (type.equals("alley_name")) {
                alley_name_ori = original_value;
                if (ner_map.containsKey(type)){
                    ner_map.put(type + "_" + alley_name_count + "_other", ner_map.remove(type));
                    alley_name_count++;
                }
                ner_map.put(type,target_value);
            } else if (type.equals("alley_number")) {
                alley_number_ori = original_value;
                if (ner_map.containsKey(type)){
                    ner_map.put(type + "_" + alley_number_count + "_other", ner_map.remove(type));
                    alley_number_count++;
                }
                ner_map.put(type,target_value);
            } else {
                ner_map.put(type,target_value);
            }
        }
        if (StringUtils.isNotBlank(street_number_ori) && !street_name_ori.equals(street_number_ori)){
            ner_map.put("street_number_" + street_number_count + "_other",ner_map.remove("street_number"));
        }
        if (StringUtils.isNotBlank(alley_number_ori) && !alley_name_ori.equals(alley_number_ori)){
            ner_map.put("alley_number_" + alley_number_count + "_other",ner_map.remove("alley_number"));
        }
        ner_map.forEach((k,v) -> System.out.println("k = " + k + " , v = " +v));
    }

    @org.junit.Test
    public void testFIlter(){
        IndexSchema ppSchema = GsonUtil.GsonToBean("{\"index_id\":\"0eZwApSazWn5zA\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"pp_ids\":\"[6cMXjzsryWZwGz, 585yxzt1LW5Vnz]\",\"completeness_type\":\"0\"},\"common_info\":{\"confidence\":60,\"copyright\":false,\"source_name\":\"google\",\"source_version\":\"20230213-23-11\"},\"poi_info\":{\"name_info\":{\"name\":{\"th\":\"\"},\"alias_name\":[{\"value\":\"\",\"lang_code\":\"th\"}]},\"category\":{}},\"address_info\":{\"formatted_address\":{\"th\":\"1 ทุ่งสง-ห้วยยอด ตำบล ที่วัง อำเภอทุ่งสง จังหวัดนครศรีธรรมราช 80110 ประเทศไทย\"},\"partial_formatted_address\":{\"th\":\"\"},\"alias_formatted_address\":[{\"value\":\"1 ทุ่งสง-ห้วยยอด ตำบล ที่วัง อำเภอทุ่งสง จังหวัดนครศรีธรรมราช 80110 ประเทศไทย\",\"lang_code\":\"th\"}],\"address_component\":{\"area_info\":{\"area_1\":{\"th\":{\"value\":\"\",\"lang_code\":\"th\",\"tag\":\"block\"}}},\"street_info\":{\"street_1\":{\"th\":{\"value\":\"ทุ่งสง-ห้วยยอด\",\"lang_code\":\"th\",\"street_number\":\"\",\"tag\":\"road\"}},\"street_3\":{\"th\":{\"value\":\"\",\"lang_code\":\"th\",\"street_number\":\"\",\"tag\":\"yaek\"}},\"street_2\":{\"th\":{\"value\":\"\",\"lang_code\":\"th\",\"street_number\":\"\",\"tag\":\"soi\"}},\"street_4\":{\"th\":{\"value\":\"\",\"lang_code\":\"th\",\"street_number\":\"\",\"tag\":\"trok\"}}},\"house_number\":\"1\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"1 52 ถนน ทุ่งสง-ห้วยยอด ตำบล ที่วัง อำเภอทุ่งสง นครศรีธรรมราช 80110 ประเทศไทย\",\"lang_code\":\"th\"},{\"value\":\"1 7 ถนน ทุ่งสง-ห้วยยอด ตำบล ที่วัง อำเภอทุ่งสง นครศรีธรรมราช 80110 ประเทศไทย\",\"lang_code\":\"th\"}]},\"admin_info\":{\"zipcode\":[\"80110\"],\"admin_division\":{\"region\":\"TH\",\"admin_division_1\":{\"value\":\"จังหวัดนครศรีธรรมราช\"},\"admin_division_2\":{\"value\":\"อำเภอทุ่งสง\"},\"admin_division_3\":{\"value\":\"ตำบล ที่วัง\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{},\"admin_division_6\":{},\"admin_division_7\":{},\"admin_division_8\":{}}},\"location_info\":{\"center\":{\"confidence\":60,\"lat\":8.0939222,\"lon\":99.66554509999999}},\"debug_info\":{\"trace_id\":[\"632b1b84-6fdf-43eb-9f98-76d847ef8ac5\",\"2051a9a0-e21c-4858-b0d5-a384159c8316\"],\"health_check\":[],\"ctime\":1676302954260,\"mtime\":1676303642256,\"message_type\":[]}}", IndexSchema.class);
        System.out.println(labelCompletenessTypeTH(ppSchema));
    }
    private static String labelCompletenessTypeTH(IndexSchema index){
        final String lang_code = "th";
        String ad3 = index.getAdmin3();
        String ad4 = index.getAdmin4();
        String completeness_type = "0";

        String street_1 = index.getStreetName("street_1",lang_code);
        String street_2 = index.getStreetName("street_2",lang_code);
        String street_3 = index.getStreetName("street_3",lang_code);
        String street_4 = index.getStreetName("street_4",lang_code);
        String poi = index.getPoiName(lang_code);

        String block = index.getArea("area_1",lang_code);

        boolean street_flag = StringUtils.isNotBlank(street_1) || StringUtils.isNotBlank(street_2) || StringUtils.isNotBlank(street_3) ||StringUtils.isNotBlank(street_4);
        String house_num = index.getHouseNumber();

        if (StringUtils.isNotBlank(ad3) ||
                (StringUtils.isNotBlank(ad3) && StringUtils.isNotBlank(ad4)) ||
                street_flag){
            completeness_type = "1";
        }
        if (StringUtils.isNotBlank(poi))
            completeness_type = "2";
        if ((StringUtils.isNotBlank(house_num) && street_flag)
                || (StringUtils.isNotBlank(house_num) && StringUtils.isNotBlank(ad4))
                || (street_flag && StringUtils.isNotBlank(ad4)))
            completeness_type = "3";
        if ((StringUtils.isNotBlank(poi) && StringUtils.isNotBlank(block) && StringUtils.isNotBlank(ad3) && StringUtils.isNotBlank(ad4))
                || (StringUtils.isNotBlank(ad3) && StringUtils.isNotBlank(ad4) && StringUtils.isNotBlank(house_num))
                || (street_flag && StringUtils.isNotBlank(ad3) && StringUtils.isNotBlank(poi)&& StringUtils.isNotBlank(block) )
                || (StringUtils.isNotBlank(house_num) && street_flag && StringUtils.isNotBlank(ad3)))
            completeness_type = "5";

        return completeness_type;

    };
    public static String generateRowkey(String rawID) {
        String md5 = Hashing.md5().hashString(rawID, Charsets.UTF_8).toString().substring(0,5);
        String rowKey = md5 + "_" + rawID;
        return rowKey;
    }
    @org.junit.Test
    public void testODSHBASE(){
        String s1 = "{\"pp_id\": \"\", \"is_deleted\": false, \"place_type\": 0, \"extra_info\": {\"completeness_type\": \"4\", \"ods_id\": \"1bVNV8NQAKHPW889Jm_dm\", \"ner_result_json\": \"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"ok\\\",\\\"host\\\":\\\"address-ner-vn-3914900005-6f7ccb79f4-5kfpk\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"tp. Hồ Chí Minh\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"quận Tân Bình\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"phường 2\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"tản Viên\\\",\\\"original_value\\\":\\\"tản Viên\\\",\\\"confidence\\\":0.86,\\\"start\\\":10,\\\"end\\\":12,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"tản Viên\\\",\\\"original_value\\\":\\\"tản Viên\\\",\\\"confidence\\\":0.86,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"place_name\\\",\\\"target_value\\\":\\\"đại Học Hoa Sen\\\",\\\"original_value\\\":\\\"đại Học Hoa Sen\\\",\\\"confidence\\\":0.86,\\\"start\\\":0,\\\"end\\\":4,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"place_name\\\",\\\"target_value\\\":\\\"cơ Sở Tản Viên\\\",\\\"original_value\\\":\\\"cơ Sở Tản Viên\\\",\\\"confidence\\\":0.86,\\\"start\\\":5,\\\"end\\\":9,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"\\\"}}\"}, \"common_info\": {\"confidence\": 79, \"copyright\": true, \"source_name\": \"data_mining\", \"source_version\": \"20230707-1442\"}, \"poi_info\": {\"name_info\": {\"name\": {\"vi\": \"Đại Học Hoa Sen\"}, \"alias_name\": []}, \"category\": {\"value\": \"\", \"code\": \"\"}}, \"address_info\": {\"formatted_address\": {\"vi\": \"Đại Học Hoa Sen, Tản Viên, Phường 2, Quận Tân Bình, TP. Hồ Chí Minh, Việt Nam\"}, \"partial_formatted_address\": {\"vi\": \"Đại Học Hoa Sen, Tản Viên\"}, \"alias_formatted_address\": [], \"address_component\": {\"area_info\": {\"area_4\": {\"vi\": {\"value\": \"\", \"lang_code\": \"vi\", \"area_number\": \"\", \"tag\": \"block\"}}, \"area_3\": {\"vi\": {\"value\": \"\", \"lang_code\": \"vi\", \"area_number\": \"\", \"tag\": \"lot\"}}, \"area_2\": {\"vi\": {\"value\": \"\", \"lang_code\": \"vi\", \"area_number\": \"\", \"tag\": \"group\"}}, \"area_1\": {\"vi\": {\"value\": \"\", \"lang_code\": \"vi\", \"area_number\": \"\", \"tag\": \"neighborhood\"}}}, \"street_info\": {\"street_1\": {\"vi\": {\"value\": \"Tản Viên\", \"lang_code\": \"vi\", \"street_number\": \"\", \"tag\": \"street\", \"street_name\": \"Tản Viên\"}}, \"street_2\": {\"vi\": {\"value\": \"\", \"lang_code\": \"vi\", \"street_number\": \"\", \"tag\": \"alley\", \"street_name\": \"\"}}}, \"building_number\": \"\", \"house_number\": \"\", \"floor_number\": \"\", \"room_number\": \"\", \"others\": {}}, \"raw_address\": [{\"value\": \"đại học hoa sen, cơ sở tản viên, tản viên, phường 2, tân bình, hồ chí minh 700000\", \"lang_code\": \"vi\"}]}, \"admin_info\": {\"zipcode\": [\"\"], \"admin_division\": {\"region\": \"VN\", \"admin_division_1\": {\"value\": \"TP. Hồ Chí Minh\"}, \"admin_division_2\": {\"value\": \"Quận Tân Bình\"}, \"admin_division_3\": {\"value\": \"Phường 2\"}, \"admin_division_4\": {\"value\": \"\"}, \"admin_division_5\": {\"value\": \"\"}, \"admin_division_6\": {\"value\": \"\"}, \"admin_division_7\": {\"value\": \"\"}, \"admin_division_8\": {\"value\": \"\"}}}, \"location_info\": {\"center\": {\"confidence\": 79, \"lat\": 10.80509090423584, \"lon\": 106.66726684570312}, \"geometry\": \"\"}, \"debug_info\": {\"trace_id\": [\"c3997138-f206-4252-9b9c-24c823e9501d\", \"432bc515-f4bc-4ad7-a83e-8e3fa95eafb2\"], \"health_check\": [], \"ctime\": 1688917208234, \"mtime\": 1709794702338, \"message_type\": \"refresh\", \"version\": \"20230707-1442\"}, \"grass_date\": \"2024-06-05\", \"region\": \"VN\"}";

        String s = "{\"pp_id\": \"\", \"is_deleted\": false, \"place_type\": 0, \"extra_info\": {\"completeness_type\": \"5\", \"ods_id\": \"f9VNzk7JGET0Alwxyx_dm\", \"ner_result_json\": \"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"ok\\\",\\\"host\\\":\\\"address-ner-vn-3914900007-5bf6f4f746-7m48q\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"tp. Hồ Chí Minh\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"quận 4\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"phường 15\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"nguyễn Tất Thành\\\",\\\"original_value\\\":\\\"nguyễn Tất Thành\\\",\\\"confidence\\\":0.86,\\\"start\\\":7,\\\"end\\\":10,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"nguyễn Tất Thành\\\",\\\"original_value\\\":\\\"nguyễn Tất Thành\\\",\\\"confidence\\\":0.86,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"place_name\\\",\\\"target_value\\\":\\\"đại Học Nguyễn Tất Thành\\\",\\\"original_value\\\":\\\"đại Học Nguyễn Tất Thành\\\",\\\"confidence\\\":0.86,\\\"start\\\":0,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"số 300a\\\",\\\"original_value\\\":\\\"300a\\\",\\\"confidence\\\":0.5,\\\"start\\\":6,\\\"end\\\":7,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"\\\"}}\"}, \"common_info\": {\"confidence\": 79, \"copyright\": true, \"source_name\": \"data_mining\", \"source_version\": \"20230707-1442\"}, \"poi_info\": {\"name_info\": {\"name\": {\"vi\": \"Đại Học Nguyễn Tất Thành\"}, \"alias_name\": []}, \"category\": {\"value\": \"\", \"code\": \"\"}}, \"address_info\": {\"formatted_address\": {\"vi\": \"Đại Học Nguyễn Tất Thành, Số 300a, Nguyễn Tất Thành, Phường 15, Quận 4, TP. Hồ Chí Minh, Việt Nam\"}, \"partial_formatted_address\": {\"vi\": \"Đại Học Nguyễn Tất Thành, Số 300a, Nguyễn Tất Thành\"}, \"alias_formatted_address\": [], \"address_component\": {\"area_info\": {\"area_4\": {\"vi\": {\"value\": \"\", \"lang_code\": \"vi\", \"area_number\": \"\", \"tag\": \"block\"}}, \"area_3\": {\"vi\": {\"value\": \"\", \"lang_code\": \"vi\", \"area_number\": \"\", \"tag\": \"lot\"}}, \"area_2\": {\"vi\": {\"value\": \"\", \"lang_code\": \"vi\", \"area_number\": \"\", \"tag\": \"group\"}}, \"area_1\": {\"vi\": {\"value\": \"\", \"lang_code\": \"vi\", \"area_number\": \"\", \"tag\": \"neighborhood\"}}}, \"street_info\": {\"street_1\": {\"vi\": {\"value\": \"Nguyễn Tất Thành\", \"lang_code\": \"vi\", \"street_number\": \"\", \"tag\": \"street\", \"street_name\": \"Nguyễn Tất Thành\"}}, \"street_2\": {\"vi\": {\"value\": \"\", \"lang_code\": \"vi\", \"street_number\": \"\", \"tag\": \"alley\", \"street_name\": \"\"}}}, \"building_number\": \"\", \"house_number\": \"Số 300a\", \"floor_number\": \"\", \"room_number\": \"\", \"others\": {}}, \"raw_address\": [{\"value\": \"đại học nguyễn tất thành, 300a nguyễn tất thành\", \"lang_code\": \"vi\"}]}, \"admin_info\": {\"zipcode\": [\"\"], \"admin_division\": {\"region\": \"VN\", \"admin_division_1\": {\"value\": \"TP. Hồ Chí Minh\"}, \"admin_division_2\": {\"value\": \"Quận 4\"}, \"admin_division_3\": {\"value\": \"Phường 15\"}, \"admin_division_4\": {\"value\": \"\"}, \"admin_division_5\": {\"value\": \"\"}, \"admin_division_6\": {\"value\": \"\"}, \"admin_division_7\": {\"value\": \"\"}, \"admin_division_8\": {\"value\": \"\"}}}, \"location_info\": {\"center\": {\"confidence\": 79, \"lat\": 10.761099815368652, \"lon\": 106.70970153808594}, \"geometry\": \"\"}, \"debug_info\": {\"trace_id\": [\"14689b73-976d-44fb-8cc0-1f9021ccf520\", \"a13a8ce1-163e-488d-a71d-3c95b5737884\"], \"health_check\": [], \"ctime\": 1688744045385, \"mtime\": 1694083951405, \"message_type\": \"refresh\", \"version\": \"20230707-1442\"}, \"grass_date\": \"2024-06-05\", \"region\": \"VN\"}\t";
        PPSchema ppSchema = GsonUtil.GsonToBean(s1, PPSchema.class);
        System.out.println(ppSchema);
    }
    @org.junit.Test
    public void  testchange(){
        ODSPPMappingSchema object1 = new ODSPPMappingSchema("gjq", "18");
        ODSPPMappingSchema object2 = new ODSPPMappingSchema("hahah", "hahadd2333");
        System.out.println(object1.getOdsID());
        System.out.println(object2.getOdsID());;
        changeObject(object1,object2);
        System.out.println(object1.getOdsID());
        System.out.println(object2.getOdsID());;
    }

    public static void changeObject(ODSPPMappingSchema ods1,ODSPPMappingSchema ods2){
        ods1.setOdsID("changed");
        ods2.setOdsID("changed");
    }
    @org.junit.Test
    public void testNER() throws Exception {
        String rawStreet = "a.  g g g g";
        String[]tmps = rawStreet.split("\\s|,|:|-|\\.");
        for (String tmp : tmps) {
            System.out.println(tmp);
        }
        String[] tmpSplit = Arrays.stream(tmps).filter(StringUtils::isNotBlank).toArray(String[]::new);
        System.out.println();
        for (String s : tmpSplit)
            System.out.println(s);
    }

    @org.junit.Test
    public void testHash() throws NoSuchAlgorithmException {
        double sqrt = Math.sqrt(25.0);
        System.out.println(CommonUtil.sha256("mirage condominium, เลขที่ 6/15ซอยสุขุมวิท 27 ถนนสุขุมวิท, แขวงคลองเตยเหนือ, เขตวัฒนา"));
        int sqrt1 = (int) sqrt;

    }
    private static String bytesToHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }
    @org.junit.Test
    public void testODS() throws Exception{
        List<Thread> ts = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            ts.add(new Thread(new Runnable() {
                @Override
                public void run() {
                    Set<String> set = new HashSet<>();
                    for (int i = 0; i < 1000000; i++) {
                        set.add(generateIndexId1());
                    }
                    System.out.println(set.size());
                }
            }));
        }
        for (Thread t : ts) {
            t.start();
        }
        for (Thread t : ts) {
            t.join();
        }

    }
    private static final String[] randomRegion = {"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "a", "b", "c", "d", "e", "f"};
    private static final SecureRandom random = new SecureRandom();

    private static String generateIndexId() {
        Hashids hashids = new Hashids("TH");
        return randomRegion[new Random().nextInt(16)] +
                randomRegion[new Random().nextInt(16)] +
                hashids.encode(new Random().nextInt(100000), System.currentTimeMillis() - 1667232000000L);
    }
    private static String generateIndexId1() {
        Hashids hashids = new Hashids("TH");
        return randomRegion[random.nextInt(16)] +
                randomRegion[random.nextInt(16)] +
                hashids.encode(random.nextInt(50000), System.currentTimeMillis() - 1667232000000L);
    }

    @org.junit.Test
    public void testRGC1() throws IOException {
        String rgcUrl = "https://http-gateway.spex.shopee.sg/sprpc/map.poi.rgcapi.get_division_hierarchy_by_geo";
        MediaType mediaType = MediaType.parse("application/json");
        OkHttpClient client = new OkHttpClient().newBuilder().build();
        RgcUtil.RgcInput rgcInput1 = new RgcUtil.RgcInput(102.3131, 11.970622, "TH", "th",2);
        String body1 = GsonUtil.BeanToJson(rgcInput1);
        RequestBody body = RequestBody.create(mediaType,body1);
        Request request = new Request.Builder()
                .url(rgcUrl)
                .method("POST", body)
                .addHeader("Content-Type", "application/json")
                .addHeader("x-sp-sdu","map.poi.rgcapi.global.live.master.default")
                .addHeader("x-sp-servicekey","af87041dc364dddcbe8597db2e10f62b")
                .addHeader("x-sp-timeout","6000")
                .addHeader("x-sp-processid","process_1")
                .build();
        Response response = client.newCall(request).execute();
        System.out.println(response);

    }

    @org.junit.Test
    public void testParseDouble() throws IOException {
        ESUtil esUtil = new ESUtil(false);
        String s = "{\"index_id\":\"198Z8yzAi93BVDOZ\",\"is_deleted\":true,\"place_type\":0,\"extra_info\":{\"ner_result_json\":\"{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"จังหวักรุงเทพมหานคร\\\",\\\"original_value\\\":\\\"กรุงเทพมหานคร\\\",\\\"confidence\\\":0.75,\\\"start\\\":8,\\\"end\\\":9,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"เขต ดินแดง\\\",\\\"original_value\\\":\\\"เขตดินแดง\\\",\\\"confidence\\\":0.75,\\\"start\\\":7,\\\"end\\\":8,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"zipcode\\\",\\\"target_value\\\":\\\"10400\\\",\\\"original_value\\\":\\\"10400\\\",\\\"confidence\\\":0.75,\\\"start\\\":9,\\\"end\\\":10,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"subdistrict\\\",\\\"target_value\\\":\\\"แขวง ดินแดง\\\",\\\"original_value\\\":\\\"แขวง ดินแดง\\\",\\\"confidence\\\":0.9,\\\"start\\\":5,\\\"end\\\":7,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"alley\\\",\\\"target_value\\\":\\\"ซอย ประชาสงเคราะห์ 45\\\",\\\"original_value\\\":\\\"ซอย ประชาสงเคราะห์ 45\\\",\\\"confidence\\\":0.9,\\\"start\\\":2,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"alley_name\\\",\\\"target_value\\\":\\\"ซอย ประชาสงเคราะห์\\\",\\\"original_value\\\":\\\"ซอย ประชาสงเคราะห์ 45\\\",\\\"confidence\\\":0.9,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"alley_number\\\",\\\"target_value\\\":\\\"45\\\",\\\"original_value\\\":\\\"ซอย ประชาสงเคราะห์ 45\\\",\\\"confidence\\\":0.9,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"place_name\\\",\\\"target_value\\\":\\\"Permsin\\\",\\\"original_value\\\":\\\"Permsin\\\",\\\"confidence\\\":0.9,\\\"start\\\":1,\\\"end\\\":2,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"จังหวัดกรุงเทพมหานคร\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"เลขที่ 262\\\",\\\"original_value\\\":\\\"262\\\",\\\"confidence\\\":0.75,\\\"start\\\":0,\\\"end\\\":1,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"เลขที่ 262 Permsin ซอย ประชาสงเคราะห์ 45 10400 ประเทศไทย\\\"}\",\"pp_ids\":\"79jgWNm0c1NzMknx_google\",\"completeness_type\":\"5\",\"master_pp_id\":\"79jgWNm0c1NzMknx\",\"master_pp_source\":\"google\",\"raw_address\":\"262 Permsin ซอย ประชาสงเคราะห์ 45 แขวง ดินแดง เขตดินแดง กรุงเทพมหานคร 10400 Thailand\"},\"common_info\":{\"confidence\":60,\"copyright\":true,\"source_name\":\"google\",\"source_version\":\"20230409-1050\"},\"poi_info\":{\"name_info\":{\"name\":{\"th\":\"Permsin\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"th\":\"Permsin เลขที่ 262 ซอย ประชาสงเคราะห์ 45 แขวง ดินแดง เขตดินแดง จังหวัดกรุงเทพมหานคร 10400 ประเทศไทย\"},\"partial_formatted_address\":{\"th\":\"Permsin เลขที่ 262 ซอย ประชาสงเคราะห์ 45 แขวง ดินแดง\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"th\":{\"value\":\"\",\"lang_code\":\"th\",\"area_number\":\"\",\"tag\":\"village\"}}},\"street_info\":{\"street_1\":{\"th\":{\"street_name\":\"\",\"lang_code\":\"th\",\"street_number\":\"\",\"tag\":\"road\",\"value\":\"\"}},\"street_3\":{\"th\":{\"street_name\":\"\",\"lang_code\":\"th\",\"street_number\":\"\",\"tag\":\"yaek\",\"value\":\"\"}},\"street_2\":{\"th\":{\"street_name\":\"ซอย ประชาสงเคราะห์\",\"lang_code\":\"th\",\"street_number\":\"45\",\"tag\":\"soi\",\"value\":\"ซอย ประชาสงเคราะห์ 45\"}},\"street_4\":{\"th\":{\"street_name\":\"\",\"lang_code\":\"th\",\"street_number\":\"\",\"tag\":\"trok\",\"value\":\"\"}}},\"building_number\":\"\",\"house_number\":\"เลขที่ 262\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"262 Permsin ซอย ประชาสงเคราะห์ 45 แขวง ดินแดง เขตดินแดง กรุงเทพมหานคร 10400 Thailand\",\"lang_code\":\"th\"}]},\"admin_info\":{\"zipcode\":[\"10400\"],\"admin_division\":{\"region\":\"TH\",\"admin_division_1\":{\"value\":\"จังหวัดกรุงเทพมหานคร\"},\"admin_division_2\":{\"value\":\"เขตดินแดง\"},\"admin_division_3\":{\"value\":\"แขวง ดินแดง\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":60,\"lat\":13.7786116,\"lon\":100.565461},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"69947b12-58b8-4c7d-bfa5-e9a1f4df6678\"],\"health_check\":[],\"ctime\":1681009424068,\"mtime\":1681009424068,\"message_type\":\"\",\"version\":\"\"}}";
        String s1 = "{\"index_id\":\"198Z8yzAi93BVDOZ\",\"is_deleted\":true,\"place_type\":0,\"extra_info\":{\"ner_result_json\":\"{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"จังหวักรุงเทพมหานคร\\\",\\\"original_value\\\":\\\"กรุงเทพมหานคร\\\",\\\"confidence\\\":0.75,\\\"start\\\":8,\\\"end\\\":9,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"เขต ดินแดง\\\",\\\"original_value\\\":\\\"เขตดินแดง\\\",\\\"confidence\\\":0.75,\\\"start\\\":7,\\\"end\\\":8,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"zipcode\\\",\\\"target_value\\\":\\\"10400\\\",\\\"original_value\\\":\\\"10400\\\",\\\"confidence\\\":0.75,\\\"start\\\":9,\\\"end\\\":10,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"subdistrict\\\",\\\"target_value\\\":\\\"แขวง ดินแดง\\\",\\\"original_value\\\":\\\"แขวง ดินแดง\\\",\\\"confidence\\\":0.9,\\\"start\\\":5,\\\"end\\\":7,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"alley\\\",\\\"target_value\\\":\\\"ซอย ประชาสงเคราะห์ 45\\\",\\\"original_value\\\":\\\"ซอย ประชาสงเคราะห์ 45\\\",\\\"confidence\\\":0.9,\\\"start\\\":2,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"alley_name\\\",\\\"target_value\\\":\\\"ซอย ประชาสงเคราะห์\\\",\\\"original_value\\\":\\\"ซอย ประชาสงเคราะห์ 45\\\",\\\"confidence\\\":0.9,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"alley_number\\\",\\\"target_value\\\":\\\"45\\\",\\\"original_value\\\":\\\"ซอย ประชาสงเคราะห์ 45\\\",\\\"confidence\\\":0.9,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"place_name\\\",\\\"target_value\\\":\\\"Permsin\\\",\\\"original_value\\\":\\\"Permsin\\\",\\\"confidence\\\":0.9,\\\"start\\\":1,\\\"end\\\":2,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"จังหวัดกรุงเทพมหานคร\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"เลขที่ 262\\\",\\\"original_value\\\":\\\"262\\\",\\\"confidence\\\":0.75,\\\"start\\\":0,\\\"end\\\":1,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"เลขที่ 262 Permsin ซอย ประชาสงเคราะห์ 45 10400 ประเทศไทย\\\"}\",\"pp_ids\":\"79jgWNm0c1NzMknx_google\",\"completeness_type\":\"5\",\"master_pp_id\":\"79jgWNm0c1NzMknx\",\"master_pp_source\":\"google\",\"raw_address\":\"262 Permsin ซอย ประชาสงเคราะห์ 45 แขวง ดินแดง เขตดินแดง กรุงเทพมหานคร 10400 Thailand\"},\"common_info\":{\"confidence\":60,\"copyright\":true,\"source_name\":\"google\",\"source_version\":\"20230409-1050\"},\"poi_info\":{\"name_info\":{\"name\":{\"th\":\"Permsin\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"th\":\"Permsin เลขที่ 262 ซอย ประชาสงเคราะห์ 45 แขวง ดินแดง เขตดินแดง จังหวัดกรุงเทพมหานคร 10400 ประเทศไทย\"},\"partial_formatted_address\":{\"th\":\"Permsin เลขที่ 262 ซอย ประชาสงเคราะห์ 45 แขวง ดินแดง\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"th\":{\"value\":\"\",\"lang_code\":\"th\",\"area_number\":\"\",\"tag\":\"village\"}}},\"street_info\":{\"street_1\":{\"th\":{\"street_name\":\"\",\"lang_code\":\"th\",\"street_number\":\"\",\"tag\":\"road\",\"value\":\"\"}},\"street_3\":{\"th\":{\"street_name\":\"\",\"lang_code\":\"th\",\"street_number\":\"\",\"tag\":\"yaek\",\"value\":\"\"}},\"street_2\":{\"th\":{\"street_name\":\"ซอย ประชาสงเคราะห์\",\"lang_code\":\"th\",\"street_number\":\"45\",\"tag\":\"soi\",\"value\":\"ซอย ประชาสงเคราะห์ 45\"}},\"street_4\":{\"th\":{\"street_name\":\"\",\"lang_code\":\"th\",\"street_number\":\"\",\"tag\":\"trok\",\"value\":\"\"}}},\"building_number\":\"\",\"house_number\":\"เลขที่ 262\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"262 Permsin ซอย ประชาสงเคราะห์ 45 แขวง ดินแดง เขตดินแดง กรุงเทพมหานคร 10400 Thailand\",\"lang_code\":\"th\"}]},\"admin_info\":{\"zipcode\":[\"10400\"],\"admin_division\":{\"region\":\"TH\",\"admin_division_1\":{\"value\":\"จังหวัดกรุงเทพaaaมหานคร\"},\"admin_division_2\":{\"value\":\"เขตดิ\"},\"admin_division_3\":{\"value\":\"แขวง ดินแดง\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":60,\"lat\":13.7786116,\"lon\":100.565461},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"69947b12-58b8-4c7d-bfa5-e9a1f4df6678\"],\"health_check\":[],\"ctime\":1681009424068,\"mtime\":1681009424068,\"message_type\":\"\",\"version\":\"\"}}";

        IndexSchema delIndex = GsonUtil.GsonToBean(s, IndexSchema.class);
        IndexSchema delIndex1 = GsonUtil.GsonToBean(s1, IndexSchema.class);

        String region = delIndex.getRegion();
        //delIndex.set_deleted(true);
        //esUtil.deleteById("198Z8yzAi93BVDOZ","เขตดินแดง","TH");

    }
    @org.junit.Test
    public void testNerCache(){
        System.out.println(removeGPlus("VWCF+9JP Rujak Petis Bu Kupah, Jl. Pd. Masaran, Sorok, Pakong, Kec. Modung, Kabupaten Bangkalan, Jawa Timur 69166, Indonesia"));
    }

    @org.junit.Test
    public void testConfig(){

        StandardizationConfig stdConfig = StandardizationConfig.getInstance(false);
        GetFlinkKafkaInteractor flinkKafkaInter = new GetFlinkKafkaInteractor(stdConfig);
        FlinkKafkaConsumer<String> stdHighKafka = flinkKafkaInter.getInputHighKafka();
    }

    @org.junit.Test
    public void getNER(){
        //PPHbase.Init(false);
        String raw_addr = "162 đường18 khu b, khan phú an khánh, an , quận 2, hồ chí minh, vietnam";
        String ad1 = "TP. Hồ Chí Minh";
        String ad2 = "Thành Phố Thủ Đức";
        String ad3 = "Phường An Phú";
        String ner_cache_key = ad1 + "_" + ad2 + "_" + ad3 + "_" + raw_addr;



        ner_cache_key = String.format("%02x", Math.abs(ner_cache_key.hashCode()) % 256) + ner_cache_key;
//
//        System.out.println(ner_cache_key);

        System.out.println(CommonUtil.sha256("Sóc Trăng_Thị Xã Ngã Năm_Phường 1_phường 1 ngã năm, sóc trăng, việt nam"));


    }


    @org.junit.Test
    public void testCapital(){
        System.out.println(5+0>5);
    }

    @org.junit.Test
    public void testFMT() throws InterruptedException {
        Set<String> s = new HashSet<>();
        for (int i = 0; i < 30000000; i++) {
            s.add((System.currentTimeMillis() - 1667232000000L) + "");
        }
        System.out.println(s.size());
    }
    @org.junit.Test
    public void TestSetJson(){
        Gson gson = new Gson();
        InputStream is = Thread.currentThread().getContextClassLoader().getResourceAsStream("data_priority.json");

        Map<String,Map<String,Map<String,Integer>>> data_priority = gson.fromJson(new InputStreamReader(is), new TypeToken<Map<String,Map<String,Map<String,Integer>>>>() {
        }.getType());
        Map<String, Integer> address = data_priority.get("ID").get("address");
        Integer data_mining = address.get("data_mining");
        System.out.println(data_mining);
    }

    public PPSchema f1(Map<String,String> address_component){
        PPSchema pp = new PPSchema();
        String lang_code = "id";
        String id_area_1_tag = "rw";
        String id_area_2_tag = "rt";
         String id_area_3_tag = "block";
       String id_street_1_tag = "jalan";
         String id_street_2_tag = "gang";
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.get("poi_name"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(address_component.get("admin_division_4"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.get("admin_division_5"));
        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("jalan_name", ""),
                            lang_code,
                            address_component.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            (address_component.getOrDefault("jalan_name", "") + " " + address_component.getOrDefault("jalan_number", "")).trim()
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("gang_name", ""),
                            lang_code,
                            address_component.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            (address_component.getOrDefault("gang_name", "") + " " + address_component.getOrDefault("gang_number", "")).trim()
                    ));
                }});

        pp.getAddress_info().getAddress_component().setHouse_number(address_component.get("house_number"));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    @org.junit.Test
    public void test(){
        HashMap<String, String> addressComponents = new HashMap<>();
        addressComponents.put("city", "hanoi");
        addressComponents.put("state", "hochiminh");
        addressComponents.put("country", "vietnam");

        // 定义admin_keys和origin_info_keys
        String[] adminKeys = {"city"};
        String[] originInfoKeys = {"state"};

        // 使用Iterator遍历并修改HashMap的值
        for (Map.Entry<String, String> entry : addressComponents.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            String capitalizedValue = value.toUpperCase();
            entry.setValue(capitalizedValue);
        }
        // 打印更新后的HashMap
        System.out.println(addressComponents);
    }
    public Map<String,String> f(String s){
        ODSOldIndexSchema odsOldIndexSchema = GsonUtil.GsonToBean(s, ODSOldIndexSchema.class);
        Map<String,String> result_map = new HashMap<>();
        result_map.put("admin_division_1",odsOldIndexSchema.getAdmin1());
        result_map.put("admin_division_2",odsOldIndexSchema.getAdmin2());
        result_map.put("admin_division_3",odsOldIndexSchema.getAdmin3());
        result_map.put("admin_division_4",odsOldIndexSchema.getAdmin4());
        result_map.put("admin_division_5",odsOldIndexSchema.getAdmin5());

        result_map.put("rt",odsOldIndexSchema.getRt());
        result_map.put("rw",odsOldIndexSchema.getRw());
        result_map.put("block",odsOldIndexSchema.getBlock());

        String jalan_name = odsOldIndexSchema.getJalanValue();
        String jalan_number = odsOldIndexSchema.getJalanNumber();

        String gang_name = odsOldIndexSchema.getGangValue();
        String gang_number = odsOldIndexSchema.getGangNumber();

        result_map.put("poi_name",odsOldIndexSchema.getPoiName());

        result_map.put("house_number",odsOldIndexSchema.getHouseNumber());

        result_map.put("latitude", String.valueOf(odsOldIndexSchema.getLatitude()));
        result_map.put("longitude", String.valueOf(odsOldIndexSchema.getLongitude()));

        result_map.put("zipcode",odsOldIndexSchema.getZipcode());

        if (StringUtils.isNotBlank(jalan_number)){
            String[] ss = jalan_name.split(" ");
            result_map.put("jalan_name",String.join(" ", Arrays.copyOf(ss, ss.length - 2)));
            result_map.put("jalan_number",intToRoman(jalan_number));
        } else{
            result_map.put("jalan_name",jalan_name);
            result_map.put("jalan_number","");
        }
        if (StringUtils.isNotBlank(gang_number)){
            String[] ss = gang_name.split(" ");
            result_map.put("gang_name",String.join(" ", Arrays.copyOf(ss, ss.length - 2)));
            result_map.put("gang_number",intToRoman(gang_number));
        }else {
            result_map.put("gang_name",gang_name);
            result_map.put("gang_number","");
        }
        return  result_map;
    }

    @org.junit.Test
    public void testFilter(){

        String s = "{\"formatted_address\":\"R. do Sape, 349 - Monte Verde, Camanducaia - MG, 37650-000, Brasil\",\"full_raw_address\":\"R. do Sape, 349 - Monte Verde, Camanducaia - MG, 37650-000, Brasil\",\"geometry\":{\"location\":{\"lng\":-46.0300901,\"lat\":-22.8543656},\"viewport\":{\"southwest\":null,\"northeast\":null},\"location_type\":null},\"hash_key\":\"google_dcf8d45fe42f000a3a02a65708a40ecfd0f53e7051f80b6e2bec7e6fe0ff990e\",\"latitude\":-22.8543656,\"longitude\":-46.0300901,\"ori_address_components\":[{\"types\":\"[street_number]\",\"short_name\":\"349\",\"long_name\":\"349\"},{\"types\":\"[route]\",\"short_name\":\"R. do Sape\",\"long_name\":\"Rua do Sape\"},{\"types\":\"[administrative_area_level_4, political]\",\"short_name\":\"Monte Verde\",\"long_name\":\"Monte Verde\"},{\"types\":\"[administrative_area_level_2, political]\",\"short_name\":\"Camanducaia\",\"long_name\":\"Camanducaia\"},{\"types\":\"[administrative_area_level_1, political]\",\"short_name\":\"MG\",\"long_name\":\"Minas Gerais\"},{\"types\":\"[country, political]\",\"short_name\":\"BR\",\"long_name\":\"Brasil\"},{\"types\":\"[postal_code]\",\"short_name\":\"37650-000\",\"long_name\":\"37650-000\"}],\"place_id\":\"EkJSLiBkbyBTYXBlLCAzNDkgLSBNb250ZSBWZXJkZSwgQ2FtYW5kdWNhaWEgLSBNRywgMzc2NTAtMDAwLCBCcmF6aWwiMRIvChQKEgnDhXfRJBDMlBHEWA306wi8NhDdAioUChIJQWu9ziQQzJQRyqx5zFvfRWQ\",\"types\":[\"street_address\"]}";

        ODSGoogleSchema odsGoogleSchema = GsonUtil.GsonToBean(s, ODSGoogleSchema.class);
        System.out.println(odsGoogleSchema);
    }
}
