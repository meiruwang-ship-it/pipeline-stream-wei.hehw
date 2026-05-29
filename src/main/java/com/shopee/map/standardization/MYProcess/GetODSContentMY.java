package com.shopee.map.standardization.MYProcess;

import com.shopee.map.access.ODSContent;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.junit.Test;

import java.util.*;

import static com.shopee.map.utils.AccessUtil.*;
import static com.shopee.map.utils.CommonUtil.removeGPlus;

public class GetODSContentMY extends RichFlatMapFunction<InputMessage, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {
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

        traceMsg.addEvent("input_message_obj", GsonUtil.BeanToJson(inputMessage));

        String ods_id = inputMessage.getOds_id();
        String ods = "";
        if (Stat.equals(inputMessage.getSource())) {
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
        } else if (Foody.equals(source)){
            result = processFoody(originContent,traceMsg);
        } else if (AdminFilled.equals(source)) {
            result = processAdminFilled(originContent, traceMsg);
        } else if (FoodyAggregate.equals(source) || FoodyNoAggregate.equals(source)){
            result = processFoodyNew(originContent,traceMsg);
        } else if (Interpolation.equals(source)) {
            result = processInterpolation(originContent,traceMsg);
        } else if (ULFillCoordinates.equals(source)){
            result = processUL(originContent,traceMsg);
        }  else if (GoogleCrawler.equals(source)){
            result = processGoogleCrawler(originContent,traceMsg);
        } else if (Stat.equals(source)) {
            result = processStat(originContent, traceMsg);
        } else if (GrabCrawler.equals(source)){
            result = processGrab(originContent,traceMsg);
        }else if (PoiPlatform.equals(source)) {
            inputMessage.setOds_content(originContent);
            result = processPoiPlatform(originContent, traceMsg);
        } else if (Waze.equals(source)) {
            result = processWaze(originContent, traceMsg);
        } else if (ParentChild.equals(source)) {
            result = processParentChild(originContent,traceMsg);
        }
        if (result == null)
            return;
        collector.collect(Tuple3.of(inputMessage, result, traceMsg));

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

    private Map<String, String> processGrab(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        GrabCrawlerSchema grab_result = GsonUtil.GsonToBean(originContent, GrabCrawlerSchema.class);
        if (StringUtils.isBlank(grab_result.getAddress()))
            return null;
        result_map.put("raw_address",grab_result.getAddress());
        result_map.put("latitude",grab_result.getLatitude() + "");
        result_map.put("longitude",grab_result.getLongitude() + "");
        result_map.put("poi_name",grab_result.getName());
        result_map.put("zipcode",grab_result.getZipcode());
        result_map.put("house_number_ods",grab_result.getHouse_number().trim());
        result_map.put("grab_crawler_data","");
        // polygon信息透穿
        result_map.put("polygon", grab_result.getPolygon());

        String address = grab_result.getAddress();
        String name = grab_result.getName();

        if ( !address.replaceAll("[\\s,\\-:]", "").contains(name.replaceAll("[\\s,\\-:]", ""))) {
            if (grab_result.getType().equals("residential"))
                result_map.put("need_ner_poi","true");
            else
                result_map.put("raw_address",name +", " + address);
        }

        // 原始信息透传
        result_map.put("original_raw_address",grab_result.getName() +"_" +grab_result.getAddress());


        return  result_map;
    }
    private Map<String, String> processWaze(String originContent, TraceMsg traceMsg) {
        ODSWazeSchema waze_result = GsonUtil.GsonToBean(originContent, ODSWazeSchema.class);
        HashMap<String, String> result_map = new HashMap<String, String>();
        // raw_address由name和address拼接，格式为name,address
        result_map.put("raw_address", waze_result.getName() + "," + waze_result.getAddress());
        result_map.put("latitude", String.valueOf(waze_result.getLat()));
        result_map.put("longitude", String.valueOf(waze_result.getLng()));

        // 原始信息保留
        result_map.put("original_raw_address", waze_result.getName() + "," + waze_result.getAddress());
        result_map.put("original_address", waze_result.getAddress());
        result_map.put("original_name", waze_result.getName());
        result_map.put("original_cleanname", waze_result.getCleanname());
        result_map.put("original_latitude", String.valueOf(waze_result.getLat()));
        result_map.put("original_longitude", String.valueOf(waze_result.getLng()));
        traceMsg.addEvent("waze_ods_content",GsonUtil.BeanToJson(result_map));

        return result_map;
    }

    private Map<String, String> processGoogleCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(originContent, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFull_address()))
            return null;
        result_map.put("raw_address",removeGPlus(google_result.getFull_address()));
        result_map.put("latitude",google_result.getLat() + "");
        result_map.put("longitude",google_result.getLon() + "");
        result_map.put("poi_name",google_result.getPoi_name() != null ? google_result.getPoi_name():"");
        result_map.put("category",google_result.getCategories() != null && google_result.getCategories().size() >= 1? google_result.getCategories().get(0):"");
        result_map.put("google_crawler_data","");
        result_map.put("original_raw_address",google_result.getFull_address());

        traceMsg.raw_address = google_result.getFull_address();
        return  result_map;
    }

    private Map<String, String> processUL(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        result_map.put("pp_json",originContent);
        PPSchema pp = GsonUtil.GsonToBean(originContent,PPSchema.class);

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

        traceMsg.addEvent("ul_ods_content",GsonUtil.BeanToJson(result_map));

        return result_map;
    }

    private Map<String, String> processFoody(String originContent, TraceMsg traceMsg) {
       ODSFoodySchemaMY foody_result = GsonUtil.GsonToBean(originContent, ODSFoodySchemaMY.class);
       HashMap<String, String> result_map = new HashMap<>();
       result_map.put("longitude", String.valueOf(foody_result.getComplete_longitude()));
       result_map.put("latitude",String.valueOf(foody_result.getComplete_latitude()));
       result_map.put("raw_address",foody_result.getDelivery_address());
       result_map.put("admin_division_1_ods",foody_result.getDelivery_state());
       result_map.put("admin_division_2_ods",foody_result.getDelivery_city());
       result_map.put("admin_division_3_ods",foody_result.getDelivery_district());


       //保留原始信息，且后续流程不再对此字段变更
       result_map.put("original_admin_division_1_ods", foody_result.getDelivery_state());
       result_map.put("original_admin_division_2_ods", foody_result.getDelivery_city());
       result_map.put("original_admin_division_3_ods", foody_result.getDelivery_district());
       result_map.put("original_raw_address", foody_result.getDelivery_address());


       traceMsg.addEvent("foody_ods_content",GsonUtil.BeanToJson(result_map));
       return result_map;
    }
    private Map<String, String> processSpxDriver(String originContent, TraceMsg traceMsg) {
        ODSSPXSchemaMY spx_result = GsonUtil.GsonToBean(originContent, ODSSPXSchemaMY.class);
        HashMap<String, String> result_map = new HashMap<String, String>();
        String lm_driver_pin_lng = spx_result.getLm_driver_pin_lng();
        String lm_driver_pin_lat = spx_result.getLm_driver_pin_lat();

        traceMsg.has_error = !(Optional.ofNullable(lm_driver_pin_lng).filter(s -> !s.isEmpty()).isPresent()
                && Optional.ofNullable(lm_driver_pin_lat).filter(s -> !s.isEmpty()).isPresent());
        if (traceMsg.has_error) {
            traceMsg.addErrorCode("lng_or_lat_empty");
            traceMsg.addEvent("lm_driver_pin_lng=", lm_driver_pin_lng);
            traceMsg.addEvent("lm_driver_pin_lat=", lm_driver_pin_lat);
        }

        double longitude = Optional.ofNullable(lm_driver_pin_lng)
                .filter(s -> !s.isEmpty())
                .map(Double::parseDouble)
                .orElse(0.0);

        double latitude = Optional.ofNullable(lm_driver_pin_lat)
                .filter(s -> !s.isEmpty())
                .map(Double::parseDouble)
                .orElse(0.0);

        result_map.put("longitude", String.valueOf(longitude));
        result_map.put("latitude", String.valueOf(latitude));
        result_map.put("admin_division_1_ods", spx_result.getBuyer_address_l1());
        result_map.put("admin_division_2_ods", spx_result.getBuyer_address_l2());
        result_map.put("admin_division_3_ods", spx_result.getBuyer_address_l3());
        result_map.put("admin_division_4_ods", spx_result.getBuyer_address_l4());
        result_map.put("zipcode", spx_result.getBuyer_address_zipcode());
        result_map.put("raw_address", spx_result.getBuyer_address());

        //保留原始信息，且后续流程不再对此字段变更
        result_map.put("original_admin_division_1_ods",result_map.getOrDefault("admin_division_1_ods",null));
        result_map.put("original_admin_division_2_ods",result_map.getOrDefault("admin_division_2_ods",null));
        result_map.put("original_admin_division_3_ods",result_map.getOrDefault("admin_division_3_ods",null));
        result_map.put("original_admin_division_4_ods",result_map.getOrDefault("admin_division_4_ods",null));
        result_map.put("original_raw_address",result_map.getOrDefault("raw_address",null));

        traceMsg.addEvent("spx_ods_content", GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processGoogle(String content_str, TraceMsg traceMsg) {
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(content_str, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFormatted_address()) && StringUtils.isBlank(google_result.getFull_address()))
            return null;
        HashMap<String, String> result_map = new HashMap<String, String>();
        if (StringUtils.isNotBlank(google_result.getFull_address())){
            //todo
            result_map.put("raw_address",google_result.getFull_address());
            result_map.put("latitude",google_result.getLatitude() + "");
            result_map.put("longitude",google_result.getLongitude() + "");
            result_map.put("poi_name",google_result.getPoi_name());
            result_map.put("google_crawler_data","");
        } else {
            result_map.put("country", null);
            result_map.put("administrative_area_level_1", null);
            result_map.put("administrative_area_level_2", null);
            result_map.put("administrative_area_level_3", null);
            result_map.put("administrative_area_level_4", null);
            result_map.put("route", "");
            result_map.put("street_number", "");
            result_map.put("postal_code", "");
            result_map.put("neighborhood", "");
            result_map.put("establishment", "");
            result_map.put("house_number", "");
            result_map.put("place_id", google_result.getPlace_id());
            result_map.put("formatted_address", google_result.getFormatted_address());
            result_map.put("latitude", String.valueOf(google_result.getLatitude()));
            result_map.put("longitude", String.valueOf(google_result.getLongitude()));
            result_map.put("point_of_interest", "");
            String rawAddress = result_map.remove("formatted_address");
            result_map.put("raw_address", rawAddress);
            //保留原始信息，且后续流程不再对此字段变更
            result_map.put("original_raw_address", google_result.getFormatted_address());
        }
        traceMsg.raw_address = result_map.get("raw_address");
        traceMsg.addEvent("google_ods_content", GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processUser(String content_str, TraceMsg traceMsg) {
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
        userMap.put("admin_division_4_ods",userOds.getTown());
        userMap.put("zipcode", userOds.getZipcode());
        userMap.put("latitude", String.valueOf(userOds.getLatitude()));
        userMap.put("longitude", String.valueOf(userOds.getLongitude()));

        //保留原始信息，且后续流程不再对此字段变更
        userMap.put("original_admin_division_1_ods", userOds.getState());
        userMap.put("original_admin_division_2_ods", userOds.getCity());
        userMap.put("original_admin_division_3_ods", userOds.getDistrict());
        userMap.put("original_admin_division_4_ods", userOds.getTown());
        userMap.put("original_raw_address", userOds.getAddress());

        traceMsg.raw_address = userOds.getAddress();

        traceMsg.addEvent("userMap:", String.valueOf(userMap));
        return userMap;
    }

    private Map<String, String> processHere(String content_str, TraceMsg traceMsg) {
        ODSHereSchemaTH odsHereInfo = GsonUtil.GsonToBean(content_str, ODSHereSchemaTH.class);
        HashMap<String, String> result_map_vn = new HashMap<String, String>();
        //result_map_vn.put("place_id",odsHereInfo.getPlace_id());
        result_map_vn.put("official_poi_name",odsHereInfo.getOfficial_poi_name());
        result_map_vn.put("admin_division_1_ods",odsHereInfo.getGeocoded_level_2());
        result_map_vn.put("admin_division_2_ods",odsHereInfo.getGeocoded_level_3());
        result_map_vn.put("admin_division_3_ods",odsHereInfo.getGeocoded_level_4());
        result_map_vn.put("geocoded_street_name",odsHereInfo.getGeocoded_street_name());
        //result_map_vn.put("geocoded_street_type",odsHereInfo.getGeocoded_street_type());
        //result_map_vn.put("geocoded_street_type_before", String.valueOf(odsHereInfo.getGeocoded_street_type_before()));
        //result_map_vn.put("geocoded_street_type_attached", String.valueOf(odsHereInfo.getGeocoded_street_type_attached()));
        result_map_vn.put("geocoded_house_number",odsHereInfo.getGeocoded_house_number());
        result_map_vn.put("geocoded_routing_latitude", String.valueOf(odsHereInfo.getGeocoded_routing_latitude()));
        result_map_vn.put("geocoded_display_latitude", String.valueOf(odsHereInfo.getGeocoded_display_latitude()));
        result_map_vn.put("geocoded_routing_longitude", String.valueOf(odsHereInfo.getGeocoded_routing_longitude()));
        result_map_vn.put("geocoded_display_longitude",String.valueOf(odsHereInfo.getGeocoded_display_longitude()));
//        result_map_vn.put("geocoded_match_level",odsHereInfo.getGeocoded_match_level());
//        result_map_vn.put("lcms_category_id",odsHereInfo.getLcms_category_id());
//        result_map_vn.put("lcms_eng_category_name",odsHereInfo.getLcms_eng_category_name());
//        result_map_vn.put("open_24_hours", String.valueOf(odsHereInfo.getOpen_24_hours()));
//        result_map_vn.put("preferred_phone_number",odsHereInfo.getPreferred_phone_number());
//        result_map_vn.put("preferred_phone_type",odsHereInfo.getPreferred_phone_type());
        result_map_vn.put("country",odsHereInfo.getCountry());
        result_map_vn.put("ods_id",odsHereInfo.getOds_id());
        //result_map_vn.put("version", String.valueOf(odsHereInfo.getVersion()));
        if (odsHereInfo.getGeocoded_display_latitude() != 0.0) {
            result_map_vn.put("latitude", String.valueOf(odsHereInfo.getGeocoded_display_latitude()));
        } else {
            result_map_vn.put("latitude", String.valueOf(odsHereInfo.getGeocoded_routing_latitude()));
        }
        if (odsHereInfo.getGeocoded_display_longitude() != 0.0) {
            result_map_vn.put("longitude", String.valueOf(odsHereInfo.getGeocoded_display_longitude()));
        } else {
            result_map_vn.put("longitude", String.valueOf(odsHereInfo.getGeocoded_routing_longitude()));
        }
        result_map_vn.put("raw_address",odsHereInfo.getGeocoded_street_name());
        result_map_vn.put("zipcode",odsHereInfo.getGeocoded_postal_code());

        result_map_vn.put("original_admin_division_1_ods", odsHereInfo.getGeocoded_level_2());
        result_map_vn.put("original_admin_division_2_ods", odsHereInfo.getGeocoded_level_3());
        result_map_vn.put("original_admin_division_3_ods", odsHereInfo.getGeocoded_level_4());
        result_map_vn.put("original_raw_address", odsHereInfo.getGeocoded_street_name());


        traceMsg.addEvent("here_result", GsonUtil.BeanToJson(result_map_vn));
        return result_map_vn;
    }

    private Map<String, String> processTomtom(String content_str, TraceMsg traceMsg) {
        return null;
    }

    private Map<String, String> processDataMining(String content_str, TraceMsg traceMsg) {
        return null;
    }

    private Map<String, String> processAdminFilled(String originContent, TraceMsg traceMsg) {
        ODSAdminFilledMY odsAdminFilledMY = GsonUtil.GsonToBean(originContent, ODSAdminFilledMY.class);
        HashMap<String, String> result_map = new HashMap<>();
        result_map.put("raw_address", odsAdminFilledMY.getAddress());
        result_map.put("admin_division_1_ods",odsAdminFilledMY.getAd1());
        result_map.put("admin_division_2_ods", odsAdminFilledMY.getAd2());
        result_map.put("admin_division_3_ods",odsAdminFilledMY.getAd3());
        result_map.put("admin_division_4_ods",odsAdminFilledMY.getAd4());
        result_map.put("zipcode", odsAdminFilledMY.getZipcode());
        result_map.put("latitude", String.valueOf(odsAdminFilledMY.getLat()));
        result_map.put("longitude", String.valueOf(odsAdminFilledMY.getLon()));

        //保留原始信息，且后续流程不再对此字段变更
        result_map.put("original_admin_division_1_ods", odsAdminFilledMY.getAd1());
        result_map.put("original_admin_division_2_ods", odsAdminFilledMY.getAd2());
        result_map.put("original_admin_division_3_ods", odsAdminFilledMY.getAd3());
        result_map.put("original_admin_division_4_ods", odsAdminFilledMY.getAd4());
        result_map.put("original_raw_address", odsAdminFilledMY.getAddress());

        traceMsg.addEvent("adminFilled_ods_content",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processFoodyNew(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSFoodySchemaTH foodyInfo = GsonUtil.GsonToBean(originContent, ODSFoodySchemaTH.class);
        result_map.put("latitude", String.valueOf(foodyInfo.getLat()));
        result_map.put("longitude", String.valueOf(foodyInfo.getLng()));
        result_map.put("admin_division_1_ods", foodyInfo.getAdmin1());
        result_map.put("admin_division_2_ods", foodyInfo.getAdmin2());
        result_map.put("admin_division_3_ods",foodyInfo.getAdmin3());
        result_map.put("raw_address", foodyInfo.getRaw_address());

        // 算法侧要求保留字段，需放置在extra_info中
        result_map.put("total_size", String.valueOf(foodyInfo.getTotal_size()));
        result_map.put("cluster_ratio", String.valueOf(foodyInfo.getCluster_ratio()));
        result_map.put("id", foodyInfo.getId());

        //保留原始信息，且后续流程不再对此字段变更
        result_map.put("original_admin_division_1_ods", foodyInfo.getAdmin1());
        result_map.put("original_admin_division_2_ods", foodyInfo.getAdmin2());
        result_map.put("original_admin_division_3_ods", foodyInfo.getAdmin3());
        result_map.put("original_raw_address", foodyInfo.getRaw_address());

        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processInterpolation(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        result_map.put("pp_json",originContent);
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
        result_map.put("admin_division_4_ods",ods.getAdmin_division_4());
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

}
