package com.shopee.map.standardization.SGProcess;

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

import java.text.Normalizer;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.shopee.map.utils.AccessUtil.*;
import static com.shopee.map.utils.CommonUtil.removeGPlus;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2025/4/7 10:13
 */
public class GetODSContentSG<component> extends RichFlatMapFunction<InputMessage, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {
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
        Map<String, String> result = new HashMap<>();

        try {
            ODSContent odsContent = GsonUtil.GsonToBean(ods, ODSContent.class);
            String originContent = odsContent.getOriginContent();
            String source = inputMessage.getSource();
            traceMsg.source = source;
            if (Google.equals(source)) {
                result = processGoogle(originContent, traceMsg);
            } else if (User.equals(source)) {
                result = processUser(originContent, traceMsg);
            }  else if (GoogleCrawler.equals(source)){
                result = processGoogleCrawler(originContent,traceMsg);
            } else if(Stat.equals(source)) {
                result = processStat(originContent, traceMsg);
            } else if (PoiPlatform.equals(source)) {
                inputMessage.setOds_content(originContent);
                result = processPoiPlatform(originContent, traceMsg);
            } else if (GrabCrawler.equals(source)) {
                inputMessage.setOds_content(originContent);
                result = processGrabCrawler(originContent,traceMsg);
            } else if (SGOfficialZipcode.equals(source)) {
                inputMessage.setOds_content(originContent);
                result = processSGOfficialZipcode(originContent,traceMsg);
            }
        } catch (Exception e) {
            traceMsg.addEvent("get_ods_content_exception", CommonUtil.getStackTrace(e));
        }
        collector.collect(Tuple3.of(inputMessage, result, traceMsg));
    }

    private Map<String, String> processGoogleCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(originContent, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFull_address())) {
            traceMsg.addErrorCode("RAW_ADDRESS_IS_NULL");
            traceMsg.addEvent("google_crawler_result", String.valueOf(google_result));
            traceMsg.writeEvents();
            return null;
        }
        result_map.put("raw_address",removeGPlus(google_result.getFull_address()));
        result_map.put("latitude",google_result.getLat() + "");
        result_map.put("longitude",google_result.getLon() + "");
        //haodi验证过poi_name不准，不保留，选ner结果
        //result_map.put("poi_name",google_result.getPoi_name() != null ? google_result.getPoi_name():"");
        //haodi验证过大概有50%的准确度，由于ner没有，暂时先保留
        result_map.put("category",google_result.getCategories() != null && google_result.getCategories().size() >= 1? google_result.getCategories().get(0):"");

        result_map.put("google_crawler_data","");
        result_map.put("original_zipcode",getZipcode4Google(google_result.getFull_address()));

        // 原始信息透传
        result_map.put("original_raw_address",google_result.getFull_address());
        traceMsg.raw_address = google_result.getFull_address();
        traceMsg.addEvent("google_crawler_ods_content", GsonUtil.BeanToJson(result_map));
        return  result_map;
    }

    private Map<String, String> processGoogle(String content_str, TraceMsg traceMsg) {
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(content_str, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFormatted_address())) {
            traceMsg.addErrorCode("RAW_ADDRESS_IS_NULL");
            traceMsg.addEvent("google_result", String.valueOf(google_result));
            traceMsg.writeEvents();
            return null;
        }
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

        String rawAddress = result_map.remove("formatted_address");
        result_map.put("raw_address", removeGPlus(rawAddress));
        //result_map.put("zipcode_parsed",getZipcode4Google(rawAddress));
//        result_map.put("zipcode",result_map.getOrDefault("postal_code","").replace("-",""));

        // 提取country和postal_code的long_name，country用于准入判断是否为sg地址
        google_result.getAddress_components()
                .stream()
                .forEach(addressComponent -> {
                    if (addressComponent.getTypes().contains("country")) {
                        result_map.put("country", addressComponent.getShort_name());
                    } else if (addressComponent.getTypes().contains("postal_code")) {
                        result_map.put("postal_code", addressComponent.getLong_name());
                    }
                });

        result_map.put("original_raw_address",rawAddress);
        traceMsg.raw_address = rawAddress;
        traceMsg.addEvent("google_ods_content", GsonUtil.BeanToJson(result_map));

        return result_map;
    }
    public static String getZipcode4Google(String s){
        // 正则表达式：五个数字加一个短横线再加三个数字
//        String regex = "\\b\\d{5}-\\d{3}\\b";
        String regex = "\\d{6}";

        // 编译正则表达式
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(s);

        // 查找第一个匹配项
        if (matcher.find()) {
            return matcher.group();
        } else {
            return "";
        }
    }

    private Map<String, String> processUser(String content_str, TraceMsg traceMsg) {
        ODSUserSchemaTH userOds = GsonUtil.GsonToBean(content_str, ODSUserSchemaTH.class);
        traceMsg.addEvent("userOds:", content_str);
        HashMap<String, String> userMap = new HashMap<String, String>();
        userMap.put("id", userOds.getId());
        userMap.put("userid", userOds.getUserid());
        userMap.put("raw_address", userOds.getAddress());
        userMap.put("admin_division_1_ods", userOds.getState());
        userMap.put("admin_division_2_ods", userOds.getCity());
        userMap.put("admin_division_3_ods",userOds.getDistrict());
        userMap.put("admin_division_4_ods", userOds.getTown());
        userMap.put("zipcode", userOds.getZipcode());
        userMap.put("latitude", String.valueOf(userOds.getLatitude()));
        userMap.put("longitude", String.valueOf(userOds.getLongitude()));
        traceMsg.raw_address = userOds.getAddress();

        // id-mapping数据透传，后续不改动
        userMap.put("original_admin_division_1_ods",userOds.getState());
        userMap.put("original_admin_division_2_ods",userOds.getCity());
        userMap.put("original_admin_division_3_ods",userOds.getDistrict());
        userMap.put("original_admin_division_4_ods",userOds.getTown());
        userMap.put("original_raw_address",userOds.getAddress());

        traceMsg.addEvent("userMap:", String.valueOf(userMap));
        return userMap;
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
        result_map.put("source_id", odsStatSchema.getId());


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
    private static String removeAccents(String input) {
        if (input == null) return "";

        // Normalize the input to decomposed form (NFD)
        String normalized = Normalizer.normalize(input, Normalizer.Form.NFD);

        // Remove diacritics using a regex
        return normalized.replaceAll("\\p{M}", "");
    }
    private Map<String, String> processGrabCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        GrabCrawlerSchema grab_result = GsonUtil.GsonToBean(originContent, GrabCrawlerSchema.class);
        if (StringUtils.isBlank(grab_result.getAddress()) && StringUtils.isBlank(grab_result.getRaw_address())) {
            traceMsg.addErrorCode("RAW_ADDRESS_IS_NULL");
            traceMsg.addEvent("grab_result", String.valueOf(grab_result));
            traceMsg.writeEvents();
            return null;
        }
        result_map.put("raw_address",grab_result.getPoiID().length() <=16 ? grab_result.getAddress():grab_result.getRaw_address());
        result_map.put("latitude",grab_result.getLatitude() + "");
        result_map.put("longitude",grab_result.getLongitude() + "");
        result_map.put("poi_name",grab_result.getName());
        result_map.put("zipcode",grab_result.getZipcode());
        result_map.put("zipcode_address",getZipcode4Google(grab_result.getAddress()));
        result_map.put("grab_crawler_data","");
        // polygon信息透穿
        result_map.put("polygon", grab_result.getPolygon());
        String address = grab_result.getAddress();
        String name = grab_result.getName();

        if (grab_result.getPoiID().length() <= 16 && !removeAccents(address).replaceAll("[\\s,\\-:]", "").contains(removeAccents(name).replaceAll("[\\s,\\-:]", ""))) {
            result_map.put("need_ner_poi","true");
        }

        // 原始信息透传
        result_map.put("original_raw_address",result_map.get("raw_address"));

        traceMsg.raw_address = grab_result.getRaw_address();
        return  result_map;
    }

    private Map<String, String> processSGOfficialZipcode(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        try {
            
            ODSSGOfficialZipcode sg_official_zipcode = GsonUtil.GsonToBean(originContent, ODSSGOfficialZipcode.class);
            result_map.put("raw_address",sg_official_zipcode.getAddress());
            result_map.put("latitude",sg_official_zipcode.getLatitude() + "");
            result_map.put("longitude",sg_official_zipcode.getLongitude() + "");
            result_map.put("zipcode",sg_official_zipcode.getZipcode());
            result_map.put("street",sg_official_zipcode.getStreet().toLowerCase(Locale.ROOT));
            result_map.put("blk_no",sg_official_zipcode.getBlk_no().toLowerCase(Locale.ROOT));
            result_map.put("building",sg_official_zipcode.getBuilding().toLowerCase(Locale.ROOT));
            result_map.put("release_version",sg_official_zipcode.getRelease_version());
            // 原始信息透传
            result_map.put("original_raw_address",result_map.get("raw_address"));

            if (sg_official_zipcode.is_need_distribute()) {
                result_map.put("is_need_distribute", "true");
            } else {
                result_map.put("is_need_distribute", "false");
            }

            traceMsg.raw_address = result_map.get("raw_address");
        } catch (Exception e) {
            traceMsg.addEvent("get_ods_content_exception", CommonUtil.getStackTrace(e));
        }
        return result_map;
    }

    public static void main(String[] args) {
        String s = "252 N Bridge Rd, B1-K4 Raffles City Shopping Centre, Singapore 179103";
        String z = getZipcode4Google(s);
        System.out.println("zipcode: " + z);
    }
}
