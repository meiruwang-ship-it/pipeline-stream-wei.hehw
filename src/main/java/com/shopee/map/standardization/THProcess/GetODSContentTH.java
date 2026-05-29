package com.shopee.map.standardization.THProcess;

import com.shopee.map.access.Interpolation;
import com.shopee.map.access.ODSContent;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.standardization.RiskStandardization;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import java.util.regex.Pattern;
import java.util.regex.Matcher;

import static com.shopee.map.utils.AccessUtil.*;
import static com.shopee.map.utils.CommonUtil.removeGPlus;

public class GetODSContentTH extends RichFlatMapFunction<InputMessage, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {
    public static final String ad3_with_blank = "ตำบลปอภาร (ปอพาน)";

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
        } else if (Risk.equals(inputMessage.getSource())) {
            ods = inputMessage.getOds_content();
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
        } else if (TomTom.equals(source)) {
            result = processTomtom(originContent, traceMsg);
        } else if (Here.equals(source)) {
            result = processHere(originContent, traceMsg);
        } else if (DataMining.equals(source)) {
            result = processDataMining(originContent, traceMsg);
        } else if (SpxDriver.equals(source)) {
            result = processSpxDriver(originContent, traceMsg);
        } else if (Interpolation.equals(source)){
            result = processInterpolation(originContent,traceMsg);
        } else if (AdminFilled.equals(source)){
            result = processAdminFilled(originContent,traceMsg);
        } else if (GoogleCrawler.equals(source)){
            result = processGoogleCrawler(originContent,traceMsg);
        } else if (Stat.equals(source)) {
            result = processStat(originContent, traceMsg);
        } else if (Risk.equals(source)) {
            result = processRisk(originContent,traceMsg);
        } else if (GrabCrawler.equals(source)){
            result = processGrabCrawler(originContent,traceMsg);
        } else if (Waze.equals(source)) {
            result = processWaze(originContent,traceMsg);
        }
        // TH foody源有两个置信度，从access层开始视为两个源
        else if (FoodyAggregate.equals(source) || FoodyNoAggregate.equals(source) || UserUnsaved.equals(source)) {
            result = processFoody(originContent,traceMsg);
        }else if (PoiPlatform.equals(source)) {
            inputMessage.setOds_content(originContent);
            result = processPoiPlatform(originContent, traceMsg);
        } else if (ParentChild.equals(source)) {
            result = processParentChild(originContent,traceMsg);
        }

        // 与历史逻辑保持一致
        if(!Risk.equals(source) || result != null){
            collector.collect(Tuple3.of(inputMessage, result, traceMsg));
        }

        //google 爬取数据特殊处理
//        if (result.containsKey("google_crawler_data")){
//            Map<String,String> result_copy = new HashMap<>(result);
//            result_copy.remove("google_crawler_data");
//            String poi = result_copy.remove("poi_name");
//            TraceMsg traceMsg_copy = GsonUtil.GsonToBean(GsonUtil.BeanToJson(traceMsg), TraceMsg.class);
//            //另外区分地址出来
//            if (StringUtils.isNotBlank(poi)){
//                InputMessage im_copy = GsonUtil.GsonToBean(GsonUtil.BeanToJson(inputMessage), InputMessage.class);
//                im_copy.setOds_id(im_copy.getOds_id() + "_google_crawler_address_copy");
//                collector.collect(Tuple3.of(im_copy, result_copy, traceMsg_copy));
//            }
//        }

    }

    private Map<String, String> processRisk(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<>();
        ODSRiskSchema odsRiskInfo = GsonUtil.GsonToBean(originContent, ODSRiskSchema.class);
        String input = odsRiskInfo.getReceiver_address();
        String unique_id = odsRiskInfo.getOrder_id();
        Integer status = odsRiskInfo.getStatus();
        Double update_timestamp = odsRiskInfo.getUpdate_timestamp();

        // receiver_address null值兜底,不需要落库
        if (input == null){
            traceMsg.has_error = true;
            traceMsg.addEvent("th risk receiver_address is null","receiver_address:"+input);
            traceMsg.addErrorCode(RiskStandardization.RISKINVALIDADDRESS);
            traceMsg.writeEvents();
            return null;
        }
        String zipcode,ad1,ad2,ad3,address;
        List<String> splitElement = Arrays.stream(input.split(" ")).map(String::trim).collect(Collectors.toList());
        int length = splitElement.size();
        if (length>4 && StringUtils.isNumeric(splitElement.get(length-1))) {
            zipcode = splitElement.get(length - 1);
            ad1 = splitElement.get(length - 2);
            ad2 = splitElement.get(length - 3);


            if (input.contains(ad3_with_blank)
                    && splitElement.get(length - 4).equals("(ปอพาน)")
                    && splitElement.get(length - 5).equals("ตำบลปอภาร")) {
                ad3 = ad3_with_blank;
                address = StringUtils.join(splitElement.subList(0, length - 5), " ");

            } else {
                ad3 = splitElement.get(length - 4);
                address = StringUtils.join(splitElement.subList(0, length - 4), " ");
            }

            result_map.put("admin_division_1_ods", ad1);
            result_map.put("admin_division_2_ods", ad2);
            result_map.put("admin_division_3_ods", ad3);
            result_map.put("zipcode", zipcode);
            result_map.put("raw_address", address);
            result_map.put("receiver_address", input);
            result_map.put("unique_id", unique_id);
            result_map.put("status", String.valueOf(status));

            //保留原始信息，且后续流程不再对此字段变更
            result_map.put("original_admin_division_1_ods", ad1);
            result_map.put("original_admin_division_2_ods", ad2);
            result_map.put("original_admin_division_3_ods", ad3);
            result_map.put("original_raw_address", input);

            traceMsg.addEvent("th getods result_map", result_map.toString());
            return result_map;
        }
        else {
            traceMsg.has_error = true;
            traceMsg.addEvent("th risk element missed or zipcode is not number","receiver_address:"+input+"  receiver_address length:"+length);
            traceMsg.addErrorCode("INVALID ADDRESSS");
            traceMsg.writeEvents();
            return null;
        }


    }

    private Map<String, String> processGoogleCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(originContent, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFull_address())) {
            traceMsg.addErrorCode("FULL_ADDRESS_IS_NULL");
            traceMsg.addEvent("google_result", originContent);
            return null;
        }
        result_map.put("raw_address",removeGPlus(google_result.getFull_address()));
        result_map.put("latitude",google_result.getLat() + "");
        result_map.put("longitude",google_result.getLon() + "");
        result_map.put("poi_name",google_result.getPoi_name());
        result_map.put("google_crawler_data","");
        result_map.put("original_raw_address",google_result.getFull_address());

        traceMsg.raw_address = google_result.getFull_address();
        return  result_map;
    }

    private Map<String, String> processAdminFilled(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        PPSchema pp = GsonUtil.GsonToBean(originContent,PPSchema.class);

        result_map.put("pp_json",originContent);
        result_map.put("raw_address", pp.getRawAddress());
        result_map.put("admin_division_1_ods",pp.GetAdmin1());
        result_map.put("admin_division_2_ods", pp.GetAdmin2());
        result_map.put("admin_division_3_ods",pp.GetAdmin3());
        result_map.put("admin_division_4_ods",pp.GetAdmin4());
        result_map.put("zipcode", pp.getZipcode());
        result_map.put("latitude", String.valueOf(pp.getLat()));
        result_map.put("longitude", String.valueOf(pp.getLng()));
        result_map.put("original_admin_division_1_ods", pp.GetAdmin1());
        result_map.put("original_admin_division_2_ods", pp.GetAdmin2());
        result_map.put("original_admin_division_3_ods", pp.GetAdmin3());
        result_map.put("original_admin_division_4_ods", pp.GetAdmin4());
        result_map.put("original_raw_address",pp.getRawAddress());

        traceMsg.addEvent("admin_ods_content",GsonUtil.BeanToJson(result_map));

        return result_map;
    }

    private Map<String, String> processInterpolation(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        result_map.put("pp_json",originContent);
        return result_map;
    }


    private Map<String, String> processSpxDriver(String originContent, TraceMsg traceMsg) {
        ODSSPXSchema spx_result = GsonUtil.GsonToBean(originContent, ODSSPXSchema.class);
        HashMap<String, String> result_map = new HashMap<String, String>();
        result_map.put("admin_division_1_ods", spx_result.getAdmin_division_1());
        result_map.put("admin_division_2_ods", spx_result.getAdmin_division_2());
        result_map.put("zipcode", spx_result.getZipcode());
        result_map.put("raw_address", spx_result.getAddress());
        result_map.put("latitude", String.valueOf(spx_result.getLatitude()));
        result_map.put("longitude", String.valueOf(spx_result.getLongitude()));

        //保留原始信息，且后续流程不再对此字段变更
        result_map.put("original_admin_division_1_ods", spx_result.getAdmin_division_1());
        result_map.put("original_admin_division_2_ods", spx_result.getAdmin_division_2());
        result_map.put("original_raw_address", spx_result.getAddress());

        traceMsg.addEvent("spx_ods_content", GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processGoogle(String content_str, TraceMsg traceMsg) {
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(content_str, ODSGoogleSchema.class);
        HashMap<String, String> result_map = new HashMap<String, String>();
        if (StringUtils.isBlank(google_result.getFormatted_address()) && StringUtils.isBlank(google_result.getFull_address()))
            return null;
        //说明是爬虫数据源
        if (google_result.getFull_address() != null){
            //todo
            result_map.put("raw_address",google_result.getFull_address());
            result_map.put("lat",google_result.getLat() + "");
            result_map.put("lon",google_result.getLon() + "");
            result_map.put("poi_name",google_result.getPoi_name());
            result_map.put("google_crawler_data","");
            result_map.put("original_raw_address",google_result.getFull_address());
        }
        else{
            result_map.put("country", null);
            result_map.put("administrative_area_level_1", null);
            result_map.put("administrative_area_level_2", null);
            result_map.put("administrative_area_level_3", null);
            result_map.put("administrative_area_level_4", null);
            result_map.put("administrative_area_level_5", null);
            result_map.put("sublocality", null);
            result_map.put("sublocality_level_1", null);
            result_map.put("sublocality_level_2", null);
            result_map.put("route", null);
            result_map.put("street_number", null);
            result_map.put("postal_code", null);
            result_map.put("place_id", google_result.getPlace_id());
            result_map.put("formatted_address", google_result.getFormatted_address());
            result_map.put("latitude", String.valueOf(google_result.getGeometry().getLocation().getLat()));
            result_map.put("longitude", String.valueOf(google_result.getGeometry().getLocation().getLon()));
            result_map.put("point_of_interest", null);
            result_map.put("location_type", google_result.getGeometry().getLocation_type());
            google_result.getAddress_components()
                    .stream()
                    .filter(addressComponent -> addressComponent.getTypes() != null
                            && addressComponent.getTypes().size() != 0
                            && result_map.containsKey(addressComponent.getTypes().get(0)))
                    .forEach(addressComponent -> result_map.put(addressComponent.getTypes().get(0), addressComponent.getLong_name()));

            String rawAddress = result_map.remove("formatted_address");
            result_map.put("original_raw_address",rawAddress);
            result_map.put("raw_address", rawAddress);

        }
        traceMsg.raw_address = result_map.get("raw_address");
        traceMsg.addEvent("google_ods_content", GsonUtil.BeanToJson(result_map));


        return result_map;
    }

    private Map<String, String> processUser(String content_str, TraceMsg traceMsg) {
        ODSUserSchemaTH userOds = GsonUtil.GsonToBean(content_str, ODSUserSchemaTH.class);
        traceMsg.addEvent("userOds:", GsonUtil.BeanToJson(userOds));
        HashMap<String, String> userMap = new HashMap<String, String>();
        userMap.put("id", userOds.getId());
        userMap.put("userid", userOds.getUserid());
        userMap.put("raw_address", userOds.getAddress());
        userMap.put("admin_division_1_ods", userOds.getState());
        userMap.put("admin_division_2_ods", userOds.getCity());
        userMap.put("admin_division_3_ods", userOds.getDistrict());
        userMap.put("district", userOds.getDistrict());
        userMap.put("zipcode", userOds.getZipcode());
        userMap.put("latitude", String.valueOf(userOds.getLatitude()));
        userMap.put("longitude", String.valueOf(userOds.getLongitude()));

        //保留原始信息，且后续流程不再对此字段变更
        userMap.put("original_admin_division_1_ods", userOds.getState());
        userMap.put("original_admin_division_2_ods", userOds.getCity());
        userMap.put("original_admin_division_3_ods", userOds.getDistrict());
        userMap.put("original_raw_address", userOds.getAddress());
        traceMsg.raw_address = userOds.getAddress();

        traceMsg.addEvent("userMap:", String.valueOf(userMap));
        return userMap;
    }

    private Map<String, String> processHere(String content_str, TraceMsg traceMsg) {
        ODSHereSchemaTH here = GsonUtil.GsonToBean(content_str, ODSHereSchemaTH.class);
        HashMap<String, String> result_map = new HashMap<String, String>();
        result_map.put("place_id", here.getPlace_id());
        result_map.put("official_poi_name", here.getOfficial_poi_name());
        result_map.put("geocoded_level_2", here.getGeocoded_level_2());
        result_map.put("geocoded_level_3", here.getGeocoded_level_3());
        result_map.put("geocoded_level_4", here.getGeocoded_level_4());
        result_map.put("geocoded_postal_code", here.getGeocoded_postal_code());
        result_map.put("geocoded_street_name", here.getGeocoded_street_name());
        result_map.put("raw_address", here.getGeocoded_street_name());
        result_map.put("geocoded_street_type", here.getGeocoded_street_type());
        result_map.put("geocoded_street_type_before", String.valueOf(here.isGeocoded_street_type_before()));
        result_map.put("geocoded_street_type_attached", String.valueOf(here.isGeocoded_street_type_attached()));
        result_map.put("geocoded_house_number", here.getGeocoded_house_number());

        result_map.put("geocoded_routing_latitude", String.valueOf(here.getGeocoded_routing_latitude()));
        result_map.put("geocoded_display_latitude", String.valueOf(here.getGeocoded_display_latitude()));
        result_map.put("geocoded_routing_longitude", String.valueOf(here.getGeocoded_routing_longitude()));
        result_map.put("geocoded_display_longitude", String.valueOf(here.getGeocoded_display_longitude()));

        if (here.getGeocoded_display_latitude() != 0.0) {
            result_map.put("latitude", String.valueOf(here.getGeocoded_display_latitude()));
        } else {
            result_map.put("latitude", String.valueOf(here.getGeocoded_routing_latitude()));
        }
        if (here.getGeocoded_display_longitude() != 0.0) {
            result_map.put("longitude", String.valueOf(here.getGeocoded_display_longitude()));
        } else {
            result_map.put("longitude", String.valueOf(here.getGeocoded_routing_longitude()));
        }
        result_map.put("country", here.getCountry());
        result_map.put("ods_id", here.getOds_id());
        result_map.put("version", String.valueOf(here.getVersion()));
        traceMsg.addEvent("here_result", GsonUtil.BeanToJson(result_map));
        if (!StringUtils.isBlank(here.getGeocoded_street_name()))
            result_map.put("raw_address", here.getGeocoded_street_name());
        else
            result_map.put("raw_address", " ");

        result_map.put("original_raw_address",result_map.get("raw_address"));

        return result_map;
    }

    private Map<String, String> processTomtom(String content_str, TraceMsg traceMsg) {
        return null;
    }

    private Map<String, String> processDataMining(String content_str, TraceMsg traceMsg) {
        return null;
    }

    private Map<String, String> processFoody(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSFoodySchemaTH foodyInfo = GsonUtil.GsonToBean(originContent, ODSFoodySchemaTH.class);
        result_map.put("latitude", String.valueOf(foodyInfo.getLat()));
        result_map.put("longitude", String.valueOf(foodyInfo.getLng()));
        result_map.put("admin_division_1_ods", foodyInfo.getAdmin1());
        result_map.put("admin_division_2_ods", foodyInfo.getAdmin2());
        result_map.put("raw_address", foodyInfo.getRaw_address());

        // 算法侧要求保留字段，需放置在extra_info中
        result_map.put("total_size", String.valueOf(foodyInfo.getTotal_size()));
        result_map.put("cluster_ratio", String.valueOf(foodyInfo.getCluster_ratio()));
        result_map.put("id", foodyInfo.getId());

        //保留原始信息，且后续流程不再对此字段变更
        result_map.put("original_admin_division_1_ods", foodyInfo.getAdmin1());
        result_map.put("original_admin_division_2_ods", foodyInfo.getAdmin2());
        result_map.put("original_raw_address", foodyInfo.getRaw_address());

        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;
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
        result_map.put("zipcode",odsStatSchema.getZipcode());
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

    private Map<String, String> processParentChild(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ParentChildSchema parentChildSchema = GsonUtil.GsonToBean(originContent, ParentChildSchema.class);

        result_map.put("poiid",parentChildSchema.getPoiid());
        result_map.put("raw_address",parentChildSchema.getAddress());
        result_map.put("latitude",String.valueOf(parentChildSchema.getLatitude()));
        result_map.put("longitude",String.valueOf(parentChildSchema.getLongitude()));

        // 原始信息透传
        result_map.put("original_raw_address",parentChildSchema.getAddress());
        result_map.put("original_poi_name",parentChildSchema.getName());
        result_map.put("original_cls_id",parentChildSchema.getCls_id());
        result_map.put("original_node_tp",parentChildSchema.getNode_tp());
        result_map.put("original_data_tp",parentChildSchema.getData_tp());
        result_map.put("original_child_name",parentChildSchema.getChild_name());
        result_map.put("original_index_id",parentChildSchema.getIndex_id());
        if (parentChildSchema.is_from_poi_platform()) {
            result_map.put("is_from_poi_platform", "true");
        }


        traceMsg.raw_address = parentChildSchema.getAddress();
        traceMsg.addEvent("parentwithchild_ods_content", GsonUtil.BeanToJson(result_map));
        return result_map;
    }
    private Map<String, String> processGrabCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        GrabCrawlerSchema grab_result = GsonUtil.GsonToBean(originContent, GrabCrawlerSchema.class);
        if (StringUtils.isBlank(grab_result.getAddress()))
            return null;
        result_map.put("raw_address",grab_result.getAddress());
        result_map.put("latitude",grab_result.getLatitude() + "");
        result_map.put("longitude",grab_result.getLongitude() + "");
        result_map.put("poi_name",grab_result.getName());
        result_map.put("zipcode",findLastFiveDigits(grab_result.getAddress()));
        result_map.put("house_number_ods",grab_result.getHouse_number().replace("No.","").trim());
        result_map.put("grab_crawler_data","");
        // polygon信息透穿
        result_map.put("polygon", grab_result.getPolygon());
        String address = grab_result.getAddress();
        String name = grab_result.getName();

        if (!address.replaceAll("[\\s,\\-:]", "").contains(name.replaceAll("[\\s,\\-:]", ""))) {
            result_map.put("need_ner_poi","true");
        }

        // 原始信息透传
        result_map.put("original_raw_address",grab_result.getName() +"_" +grab_result.getAddress());

        traceMsg.raw_address = grab_result.getRaw_address();
        return  result_map;
    }
    private static String findLastFiveDigits(String input) {
        // 创建正则表达式模式
        Pattern pattern = Pattern.compile("\\d{5}");  // 匹配五位数字
        Matcher matcher = pattern.matcher(input);

        String lastMatch = null;  // 用于保存最后匹配的结果
        while (matcher.find()) {
            lastMatch = matcher.group();  // 更新为当前匹配的结果
        }

        return StringUtils.isNotBlank(lastMatch) ? lastMatch:"";  // 返回最后的匹配结果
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

}
