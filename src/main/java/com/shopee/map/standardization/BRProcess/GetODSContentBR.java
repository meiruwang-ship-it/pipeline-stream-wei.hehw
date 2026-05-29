package com.shopee.map.standardization.BRProcess;

import com.shopee.map.access.ODSContent;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.shopee.map.utils.AccessUtil.*;
import static com.shopee.map.utils.CommonUtil.*;

public class GetODSContentBR extends RichFlatMapFunction<InputMessage, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }
    @Override
    public void close() throws Exception {
        super.close();
    }
    @Override
    public void flatMap(InputMessage inputMessage, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws Exception {
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.version = inputMessage.getDebugInfo().getVersion();
        traceMsg.trace_id = inputMessage.getDebugInfo().getTrace_id();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.ods_id = inputMessage.getOds_id();
        traceMsg.source = inputMessage.getSource();

        String ods_id = inputMessage.getOds_id();
        String ods = "";
        if (Stat.equals(inputMessage.getSource())) {
            ods = inputMessage.getOds_content();
            traceMsg.addEvent("get_ods_from_mq", ods);
        } else {
            ods = PPHbase.getOds(ods_id, inputMessage.getRegion(), traceMsg);
        }

        if (StringUtils.isBlank(ods)) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("NOT FIND ODS");
            traceMsg.addEvent("NOT FIND ODS", ods_id);
            traceMsg.writeEvents();
            return;
        }
        ODSContent odsContent = GsonUtil.GsonToBean(ods, ODSContent.class);
        String originContent = odsContent.getOriginContent();

        String source = inputMessage.getSource();
        Map<String, String> result = new HashMap<>();
        if (Google.equals(source)) {
            result = processGoogle(originContent, traceMsg);
        } else if (User.equals(source)) {
            result = processUser(originContent, traceMsg);
        } else if (SpxDriver.equals(source)) {
            result = processSpxDriver(originContent, traceMsg);
        } else if (GoogleCrawler.equals(source)){
            result = processGoogleCrawler(originContent,traceMsg);
        }  else if(Stat.equals(source)) {
            result = processStat(originContent, traceMsg);
        } else if (ULFillCoordinates.equals(source)) {
            result = processUL(originContent,traceMsg);
        }else if (PoiPlatform.equals(source)) {
            inputMessage.setOds_content(originContent);
            result = processPoiPlatform(originContent, traceMsg);
        } else if (Waze.equals(source)) {
            result = processWaze(originContent, traceMsg);
        }

        // adress std from ivy
        if(Google.equals(source) || GoogleCrawler.equals(source) || User.equals(source) || SpxDriver.equals(source) || Waze.equals(source)) {
            result = addStdAddressMappingTag(result, traceMsg);
        }


        collector.collect(Tuple3.of(inputMessage, result, traceMsg));
    }

    private Map<String, String> processWaze(String originContent, TraceMsg traceMsg) {
        ODSWazeSchema waze_result = GsonUtil.GsonToBean(originContent, ODSWazeSchema.class);
        HashMap<String, String> result_map = new HashMap<String, String>();
        // raw_address由name和address拼接，格式为name,address
        result_map.put("raw_address", waze_result.getName() + "," + waze_result.getAddress());
        result_map.put("latitude", String.valueOf(waze_result.getLat()));
        result_map.put("longitude", String.valueOf(waze_result.getLng()));

        // 原始信息保留
        result_map.put("original_raw_address", waze_result.getAddress());
        result_map.put("original_name", waze_result.getName());
        result_map.put("original_cleanname", waze_result.getCleanname());
        result_map.put("original_latitude", String.valueOf(waze_result.getLat()));
        result_map.put("original_longitude", String.valueOf(waze_result.getLng()));
        traceMsg.addEvent("waze_ods_content",GsonUtil.BeanToJson(result_map));

        return result_map;
    }

    private Map<String, String> processUL(String originContent, TraceMsg traceMsg) {
        PPSchema pp = GsonUtil.GsonToBean(originContent, PPSchema.class);
        HashMap<String, String> result_map = new HashMap<>();
        result_map.put("raw_address", pp.getRawAddress());
        result_map.put("admin_division_1_ods",pp.GetAdmin1());
        result_map.put("admin_division_2_ods", pp.GetAdmin2());
        result_map.put("admin_division_3_ods",pp.GetAdmin3());
        result_map.put("zipcode", pp.getZipcode());
        result_map.put("latitude", String.valueOf(pp.getLat()));
        result_map.put("longitude", String.valueOf(pp.getLng()));

        // 原始信息保留，id-mapping透传
        result_map.put("original_admin_division_1_ods", pp.getAdmin1());
        result_map.put("original_admin_division_2_ods", pp.getAdmin2());
        result_map.put("original_admin_division_3_ods",pp.getAdmin3());
        result_map.put("original_raw_address", pp.getRawAddress());
        traceMsg.addEvent("ul_ods_content",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processSpxDriver(String originContent, TraceMsg traceMsg) {
        ODSSPXSchemaMY spx_result = GsonUtil.GsonToBean(originContent, ODSSPXSchemaMY.class);
        HashMap<String, String> result_map = new HashMap<String, String>();
        result_map.put("admin_division_1_ods", spx_result.getBuyer_address_l1());
        result_map.put("admin_division_2_ods", spx_result.getBuyer_address_l2());
        result_map.put("admin_division_3_ods", spx_result.getBuyer_address_l3());
        result_map.put("zipcode", spx_result.getBuyer_address_zipcode().replace("-",""));
        result_map.put("raw_address", spx_result.getBuyer_address());
        result_map.put("latitude", String.valueOf(spx_result.getLm_driver_pin_lat()));
        result_map.put("longitude", String.valueOf(spx_result.getLm_driver_pin_lng()));

        // 透传原始数据
        result_map.put("original_admin_division_1_ods",spx_result.getBuyer_address_l1());
        result_map.put("original_admin_division_2_ods",spx_result.getBuyer_address_l2());
        result_map.put("original_admin_division_3_ods",spx_result.getBuyer_address_l3());
        result_map.put("original_raw_address",spx_result.getBuyer_address());

        traceMsg.addEvent("spx_ods_content", GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processGoogle(String content_str, TraceMsg traceMsg) {
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(content_str, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFormatted_address()))
            return null;
        HashMap<String, String> result_map = new HashMap<String, String>();
        result_map.put("country", null);
        result_map.put("administrative_area_level_1", null);
        result_map.put("administrative_area_level_2", null);
        result_map.put("administrative_area_level_3", null);
        result_map.put("route", "");
        result_map.put("street_number", "");
        result_map.put("postal_code", "");
        result_map.put("neighborhood","");
        result_map.put("establishment","");
        result_map.put("house_number","");
        result_map.put("place_id", google_result.getPlace_id());
        result_map.put("formatted_address", google_result.getFormatted_address());
        result_map.put("latitude", String.valueOf(google_result.getGeometry().getLocation().getLat()));
        result_map.put("longitude", String.valueOf(google_result.getGeometry().getLocation().getLon()));
        result_map.put("point_of_interest", null);
        result_map.put("location_type", google_result.getGeometry().getLocation_type());
//        google_result.getOri_address_components()
//                .stream()
//                .filter(addressComponent -> addressComponent.getTypes() != null
//                        && addressComponent.getTypes().size() != 0
//                        && result_map.containsKey(addressComponent.getTypes().get(0)))
//                .forEach(addressComponent -> result_map.put(addressComponent.getTypes().get(0), addressComponent.getLong_name()));

        String rawAddress = result_map.remove("formatted_address");
        result_map.put("raw_address", removeGPlus(rawAddress));
        result_map.put("zipcode_parsed",getZipcode4Google(rawAddress));
//        result_map.put("zipcode",result_map.getOrDefault("postal_code","").replace("-",""));
        result_map.put("original_raw_address",rawAddress);
        traceMsg.raw_address = rawAddress;
        traceMsg.addEvent("google_ods_content", GsonUtil.BeanToJson(result_map));

        return result_map;
    }
    public static String getZipcode4Google(String s){
        // 正则表达式：五个数字加一个短横线再加三个数字
        String regex = "\\b\\d{5}-\\d{3}\\b";

        // 编译正则表达式
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(s);

        // 查找第一个匹配项
        if (matcher.find()) {
            return matcher.group().replace("-","");
        } else {
            return "";
        }
    }

    private Map<String, String> processGoogleCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(originContent, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFull_address()))
            return null;
        result_map.put("raw_address",removeGPlus(google_result.getFull_address()));


        // br std address mapping
        // https://confluence.shopee.io/pages/viewpage.action?pageId=2787478969
        // 该部分已经挪到addStdAddressMappingTag 中
        // String raw_address = result_map.get("raw_address");
        // String std_mapping= PPHbase.readFromBRStdAddressMappingTable(raw_address, traceMsg);
        // result_map.put("std_address_mapping_value", std_mapping);
        // if (!StringUtils.isBlank(std_mapping)) {
        //     traceMsg.addEvent("std_address_mapping_found", "raw: " + raw_address + ", value: " + std_mapping);
        //     try {
        //         BrStdAddressMapping brStdAddressMapping = GsonUtil.GsonToBean(std_mapping, BrStdAddressMapping.class);
        //         String mapping_std_address = brStdAddressMapping.partial_fmt;
        //         result_map.put("std_address_mapping_pfmt", mapping_std_address);
        //         traceMsg.addEvent("std_address_mapping_pfmt_exist", mapping_std_address);
        //     }
        //     catch (Exception e) {
        //         traceMsg.addEvent("std_address_mapping_gson_exception", CommonUtil.getStackTrace(e));
        //     }
        // } else {
        //     traceMsg.addEvent("std_address_mapping_not_found", "raw: " + raw_address);
        // }
        // 该部分已经挪到addStdAddressMappingTag 中 done




        result_map.put("latitude",google_result.getLat() + "");
        result_map.put("longitude",google_result.getLon() + "");
        result_map.put("poi_name",google_result.getPoi_name() != null ? google_result.getPoi_name():"");
        result_map.put("category",google_result.getCategories() != null && google_result.getCategories().size() >= 1? google_result.getCategories().get(0):"");

        result_map.put("google_crawler_data","");
        result_map.put("zipcode_parsed",getZipcode4Google(google_result.getFull_address()));

        // 原始信息透传
        result_map.put("original_raw_address",google_result.getFull_address());
        traceMsg.raw_address = google_result.getFull_address();
        return  result_map;
    }

    private Map<String, String> processUser(String content_str, TraceMsg traceMsg) {
        try {
            // user源vn适配
            ODSUserSchemaTH userOds = GsonUtil.GsonToBean(content_str, ODSUserSchemaTH.class);
            traceMsg.addEvent("userOds:", content_str);
            HashMap<String, String> userMap = new HashMap<String, String>();
            userMap.put("id", userOds.getId());
            userMap.put("userid", userOds.getUserid());
            userMap.put("raw_address", userOds.getAddress());
            userMap.put("admin_division_1_ods", userOds.getState());
            userMap.put("admin_division_2_ods", userOds.getCity());
            userMap.put("admin_division_3_ods",userOds.getDistrict());
            userMap.put("zipcode", userOds.getZipcode().replace("-",""));
            userMap.put("latitude", String.valueOf(userOds.getLatitude()));
            userMap.put("longitude", String.valueOf(userOds.getLongitude()));
            traceMsg.raw_address = userOds.getAddress();

            // id-mapping数据透传，后续不改动
            userMap.put("original_admin_division_1_ods",userOds.getState());
            userMap.put("original_admin_division_2_ods",userOds.getCity());
            userMap.put("original_admin_division_3_ods",userOds.getDistrict());
            userMap.put("original_raw_address",userOds.getAddress());

            traceMsg.addEvent("userMap:", String.valueOf(userMap));
            return userMap;
        } catch (Exception e) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("JSON_PARSE_ERROR");
            traceMsg.addEvent("JSON_PARSE_ERROR", "content: " + content_str + ", error: " + e.getMessage());
            traceMsg.writeEvents();
            return null;
        }
    }

    //    处理覆盖度统计的数据
    private Map<String, String> processStat(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSStatSchema odsStatSchema = GsonUtil.GsonToBean(originContent, ODSStatSchema.class);
        result_map.put("latitude", String.valueOf(odsStatSchema.getLat()));
        result_map.put("longitude", String.valueOf(odsStatSchema.getLon()));
        result_map.put("admin_division_1_ods", odsStatSchema.getAdmin_division_1());
        result_map.put("admin_division_2_ods", odsStatSchema.getAdmin_division_2());
        result_map.put("admin_division_3_ods", odsStatSchema.getAdmin_division_3());
        result_map.put("admin_division_4_ods",odsStatSchema.getAdmin_division_4());
        result_map.put("zipcode", odsStatSchema.getZipcode().replace("-",""));
        result_map.put("raw_address", odsStatSchema.getRaw_address());

        result_map.put("original_admin_division_1_ods",result_map.get("admin_division_1_ods"));
        result_map.put("original_admin_division_2_ods",result_map.get("admin_division_2_ods"));
        result_map.put("original_admin_division_3_ods",result_map.get("admin_division_3_ods"));
        result_map.put("original_admin_division_4_ods",result_map.get("admin_division_4_ods"));
        result_map.put("original_raw_address",odsStatSchema.getRaw_address());
        result_map.put("source_id", odsStatSchema.getSource_id());


        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    //    poi platform
    private Map<String, String> processPoiPlatform(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(originContent, ODSPoiPlatformSchema.class);
        if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                || PoiPlatformOperationUndelete.equals(ods.getType())) {
// 对poi的delete、undelete 操作不需要处理地址内容
            return result_map;
        }
        if (ods.getIndex_id().length() > 0) {
            IndexSchema indexSchema = PPHbase.getIndex(ods.getIndex_id(), Region.BR, traceMsg);
            if (indexSchema != null && indexSchema.getZipcode() != null) {
                result_map.put("zipcode", indexSchema.getZipcode().replace("-",""));
            }
        }

        result_map.put("latitude", String.valueOf(ods.getLat()));
        result_map.put("longitude", String.valueOf(ods.getLon()));
        result_map.put("admin_division_1_ods", ods.getAdmin_division_1());
        result_map.put("admin_division_2_ods", ods.getAdmin_division_2());
        result_map.put("admin_division_3_ods", ods.getAdmin_division_3());
        result_map.put("admin_division_4_ods","");
        result_map.put("raw_address", ods.getAddress());

        result_map.put("original_admin_division_1_ods",result_map.get("admin_division_1_ods"));
        result_map.put("original_admin_division_2_ods",result_map.get("admin_division_2_ods"));
        result_map.put("original_admin_division_3_ods",result_map.get("admin_division_3_ods"));
        result_map.put("original_admin_division_4_ods",result_map.get("admin_division_4_ods"));
        result_map.put("original_raw_address",ods.getAddress());
        result_map.put("source_id", ods.getTrace_id());
        result_map.put("task_id", ods.getTask_id());
        result_map.put("use_address_as_fmt", ods.getUse_address_as_fmt());

        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    public static Map<String, String> addStdAddressMappingTag(Map<String, String> result_map, TraceMsg traceMsg) {
        // br std address mapping
        // https://confluence.shopee.io/pages/viewpage.action?pageId=2787478969
        if (result_map == null) {
            traceMsg.addEvent("std_address_mapping_result_map_is_null", "result_map is null");
            return result_map;
        }
        String raw_address = result_map.getOrDefault("raw_address", "").toLowerCase().trim();
        if (StringUtils.isBlank(raw_address)) {
            traceMsg.addEvent("std_address_mapping_raw_address_is_blank", "raw_address: " + raw_address);
            return result_map;
        }
        String std_mapping= PPHbase.readFromBRStdAddressMappingTable(raw_address, traceMsg);
        result_map.put("std_address_mapping_value", std_mapping);
        if (!StringUtils.isBlank(std_mapping)) {
            traceMsg.addEvent("std_address_mapping_found", "raw: " + raw_address + ", value: " + std_mapping);
            try {
                BrStdAddressMapping brStdAddressMapping = GsonUtil.GsonToBean(std_mapping, BrStdAddressMapping.class);
                String mapping_std_address = brStdAddressMapping.partial_fmt;
                result_map.put("std_address_mapping_pfmt", mapping_std_address);
                traceMsg.addEvent("std_address_mapping_pfmt_exist", mapping_std_address);
            }
            catch (Exception e) {
                traceMsg.addEvent("std_address_mapping_gson_exception", CommonUtil.getStackTrace(e));
            }
        } else {
            traceMsg.addEvent("std_address_mapping_not_found", "raw: " + raw_address);
        }
        return result_map;
    }

    public static void main(String[] args) {
        String s = "R. Araras, 1216 - Conchal, SP, 13835-000, Brasil";
        String zipcode = getZipcode4Google(s);
        System.out.println(zipcode);
        String cache_key = CommonUtil.sha256(zipcode).substring(0,5) + "_" + zipcode;
        System.out.println(cache_key);
    }

}
