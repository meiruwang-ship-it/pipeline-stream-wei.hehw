package com.shopee.map.standardization.IDProcess;

import com.shopee.map.access.ODSContent;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.standardization.RiskStandardization;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hive.metastore.events.CreateFunctionEvent;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.shopee.map.utils.AccessUtil.*;
import static com.shopee.map.utils.CommonUtil.*;
import static com.shopee.map.schema.Region.*;

public class GetODSContentID extends RichFlatMapFunction<InputMessage, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {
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
        // TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        TraceMsg traceMsg = inputMessage.getTraceMsg();
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.version = inputMessage.getDebugInfo().getVersion();
        traceMsg.trace_id = inputMessage.getDebugInfo().getTrace_id();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.ods_id = inputMessage.getOds_id();
        traceMsg.source = inputMessage.getSource();

        String ods_id = inputMessage.getOds_id();
        String ods = "";
        if (inputMessage.getSource().equals(Stat)) {
            // 分析数据和风控数据直接从inputMessage中获取内容，其他数据从PP库中获取内容
            ods = inputMessage.getOds_content();
        } else if (inputMessage.getSource().equals(Risk)) {
            ods = inputMessage.getOds_content();
        } else if (inputMessage.getSource().equals(Risk_Seller)) {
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
        traceMsg.addEvent("ods_found_from_hbase", ods);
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
        } else if (OldMaterDB.equals(source)){
            result = processOldMasterDB(originContent, traceMsg);
        } else if (Foody.equals(source)){
            result = processFoody(originContent,traceMsg);
        } else if (SpxDriver.equals(source)){
            result = processSPX(originContent,traceMsg);
        } else if (ParentPOI.equals(source)){
            result = processParentPoi(originContent,traceMsg);
        } else if (Interpolation.equals(source)){
            result = processInterpolation(originContent,traceMsg);
        } else if (GoogleCrawler.equals(source)){
            result = processGoogleCrawler(originContent,traceMsg);
        } else if (Stat.equals(source)) {
            result = processStat(originContent, traceMsg);
        } else if (GrabCrawler.equals(source)){
            result = processGrabCrawler(originContent,traceMsg);
        } else if (Risk.equals(source)) {
            result = processRisk(originContent,traceMsg);
        } else if (PoiPlatform.equals(source)) {
            inputMessage.setOds_content(originContent);
            result = processPoiPlatform(originContent, traceMsg);
        } else if (Stvw.equals(source)) {
            inputMessage.setOds_content(originContent);
            result = processStvw(inputMessage, originContent, traceMsg);
        } else if (Risk_Seller.equals(source)) {
            result = processRisk_seller(originContent,traceMsg);
        } else if (ParentChild.equals(source)) {
            result = processParentChild(originContent,traceMsg);
        } else if (Waze.equals(source)) {
            result = processWaze(originContent,traceMsg);
        }
        // 与历史逻辑保持一致
        if((!Risk.equals(source)) || result != null){
            // 非风控数据或处理结果非空（逆否：风控数据且为空）
            // 过滤掉空的风控数据
            if((!Risk_Seller.equals(source)) || result != null){
                // 卖家风控数据同卖家风控数据逻辑保持一致
                // 过滤掉空的风控卖家数据
                collector.collect(Tuple3.of(inputMessage, result, traceMsg));
            }
        }
    }

    private Map<String, String> processRisk_seller(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<>();
        ODSRisk_SellerSchema odsRisk_SellerInfo = GsonUtil.GsonToBean(originContent, ODSRisk_SellerSchema.class);
        String unique_id = odsRisk_SellerInfo.getOrder_id();
        String input = odsRisk_SellerInfo.getSeller_address();
        String ad1 = odsRisk_SellerInfo.getAddress_level1();
        String ad2 = odsRisk_SellerInfo.getAddress_level2();
        String ad3 = odsRisk_SellerInfo.getAddress_level3();
        Integer status = odsRisk_SellerInfo.getStatus();
        Double updata_timestamp = odsRisk_SellerInfo.getUpdate_timestamp();
        if (input == null){
            traceMsg.has_error = true;
            traceMsg.addEvent("id risk receiver_address is null","receiver_address:" + input);
            traceMsg.addErrorCode(RiskStandardization.RISKINVALIDADDRESS);
            traceMsg.writeEvents();
            return null;
        }
        String zipcode = "";
        // 对seller地址做初步处理
        List<String> spiltElement = Arrays.stream(input.split(",")).map(String::trim).collect(Collectors.toList());
        String address = StringUtils.join(spiltElement," ,");
        // 接收一个输入字符串input，以逗号,作为分隔符将其分割成多个子字符串，然后去除每个子字符串的首尾空格，
        // 最后将这些处理后的子字符串收集到一个List<String>类型的列表中。
        // 没有ad123全部置为空
        String seller_address = ad1 + "," + ad3 + "," + ad2 + "," + address;
        result_map.put("admin_division_1_ods", ad1);
        result_map.put("admin_division_2_ods", ad2);
        result_map.put("admin_division_3_ods", ad3);
        result_map.put("zipcode", zipcode);
        result_map.put("unique_id", unique_id);
        result_map.put("raw_address", address);
        result_map.put("seller_address", seller_address);
        result_map.put("status", String.valueOf(status));
        result_map.put("updata_timestamp", String.valueOf(updata_timestamp));
        //保留原始信息，且后续流程不再对此字段变更
        result_map.put("original_admin_division_1_ods", ad1);
        result_map.put("original_admin_division_2_ods", ad2);
        result_map.put("original_admin_division_3_ods", ad3);
        result_map.put("original_raw_address", input);
        traceMsg.addEvent("id_seller_address has got", result_map.toString());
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

    private Map<String, String> processRisk(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<>();
        ODSRiskSchema odsRiskInfo = GsonUtil.GsonToBean(originContent, ODSRiskSchema.class);
        String input = odsRiskInfo.getReceiver_address();
        String unique_id = odsRiskInfo.getOrder_id();
        Integer status = odsRiskInfo.getStatus();
        Double update_timestamp = odsRiskInfo.getUpdate_timestamp();

        if (input == null){
            traceMsg.has_error = true;
            traceMsg.addEvent("id risk receiver_address is null","receiver_address:" + input);
            traceMsg.addErrorCode(RiskStandardization.RISKINVALIDADDRESS);
            traceMsg.writeEvents();
            return null;
        }
        /*
        id 风控数据receiver_address拼接规则：
        最右往左拆，依次为zipcode, 'ID', address level1, address level3, address level2, address 中间是用逗号隔开的
         */
        String zipcode,region,ad1,ad2,ad3,address;
        List<String> spiltElement = Arrays.stream(input.split(",")).map(String::trim).collect(Collectors.toList());
        int length = spiltElement.size();
        if (length>5 && StringUtils.isNumeric(spiltElement.get(length-1))){
            zipcode = spiltElement.get(length-1);
            ad1 = spiltElement.get(length-3);
            ad2 = spiltElement.get(length-5);
            ad3 = spiltElement.get(length - 4);
            address = StringUtils.join(spiltElement.subList(0,length-5)," ,");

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

            traceMsg.addEvent("id getods result_map", result_map.toString());
            return result_map;
        }
        else {
            traceMsg.has_error = true;
            traceMsg.addEvent("id risk element missed or zipcode is not number","receiver_address:"+input+"  receiver_address length:"+length);
            traceMsg.addErrorCode("INVALID ADDRESSS");
            traceMsg.writeEvents();
            return null;
        }
    }

    private Map<String, String> processGoogleCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(originContent, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFull_address()))
            return null;
        result_map.put("raw_address",removeGPlus(google_result.getFull_address()));
        result_map.put("latitude",google_result.getLat() + "");
        result_map.put("longitude",google_result.getLon() + "");
        result_map.put("poi_name",google_result.getPoi_name());
        result_map.put("google_crawler_data","");
        result_map.put("original_raw_address",google_result.getFull_address());

        traceMsg.raw_address = google_result.getFull_address();
        return  result_map;
    }

    private Map<String, String> processInterpolation(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        result_map.put("pp_json",originContent);
        return result_map;
    }

    private Map<String, String> processParentPoi(String originContent, TraceMsg traceMsg) {
        ODSOldIndexSchema odsOldIndexSchema = GsonUtil.GsonToBean(originContent, ODSOldIndexSchema.class);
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
        traceMsg.addEvent("parent_poi_ods_content", GsonUtil.BeanToJson(result_map));
        return  result_map;
    }

    private Map<String, String> processOldMasterDB(String originContent, TraceMsg traceMsg) {
        Map<String,String> result_map  = new HashMap<>();
        result_map.put("old_master_db_json",originContent);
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


    private Map<String, String> processGoogle(String content_str, TraceMsg traceMsg) {
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(content_str, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFormatted_address()))
            // 若为空直接返回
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
        result_map.put("latitude", String.valueOf(google_result.getLatitude()));
        result_map.put("longitude", String.valueOf(google_result.getLongitude()));
        result_map.put("point_of_interest", null);
//        result_map.put("location_type", google_result.getGeometry().getLocation_type());
//        google_result.getAddress_components()
//                .stream()
//                .filter(addressComponent -> addressComponent.getTypes() != null
//                        && addressComponent.getTypes().size() != 0
//                        && result_map.containsKey(addressComponent.getTypes().get(0)))
//                .forEach(addressComponent -> result_map.put(addressComponent.getTypes().get(0), addressComponent.getLong_name()));
        String rawAddress = result_map.get("formatted_address");
        result_map.put("raw_address",CommonUtil.removeGPlus(rawAddress));
        // 主要功能是对输入的地址字符串进行处理。具体操作包括移除地址中特定的文本（如 "Unnamed, Road"、"Unnamed Road" 等不同形式的未命名道路表述），
        // 同时利用正则表达式匹配并移除地址中的 Plus Code（一种谷歌开发的地址编码方式），
        // 最后对处理后的字符串进行首尾空格去除并返回
//        result_map.put("admin_division_1",result_map.get("administrative_area_level_1"));
//        result_map.put("admin_division_2",result_map.get("administrative_area_level_2"));
//        result_map.put("admin_division_3",result_map.get("administrative_area_level_3"));
        result_map.put("admin_division_4_filled",google_result.getAdmin_division_4_filled());
        //       result_map.put("zipcode",result_map.get("postal_code"));
        result_map.put("original_raw_address",rawAddress);
        traceMsg.raw_address = rawAddress;
        traceMsg.addEvent("google_ods_content", GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processUser(String content_str, TraceMsg traceMsg) {
        ODSUserSchemaTH userOds = GsonUtil.GsonToBean(content_str, ODSUserSchemaTH.class);
        traceMsg.addEvent("userOds:", GsonUtil.BeanToJson(userOds));
        HashMap<String, String> userMap = new HashMap<String, String>();
        userMap.put("id", userOds.getId());
        userMap.put("userid", userOds.getUserid());
        String original_raw_address = userOds.getAddress();
        String raw_address = CommonUtil.removePhoneAddress(original_raw_address);
        // 定义了一个静态方法 removePhoneAddress，其主要功能是从输入的 address 字符串中移除可能的电话号码
        // user源raw_address无需进行removeGPlus操作
//         raw_address = CommonUtil.removeGPlus(raw_address);
        // 增加老逻辑处理方法
        // user源有进行原始ad4反填，原始ad4为town，反填ad4字段为admin_division_4_filled,后续会使用到反填后的ad4
        userMap.put("raw_address",raw_address);
        userMap.put("admin_division_1_ods", userOds.getState());
        userMap.put("admin_division_2_ods", userOds.getCity());
        userMap.put("admin_division_3_ods",userOds.getDistrict());
        userMap.put("admin_division_4_filled",userOds.getAdmin_division_4_filled());
        // 此处需命名为admin_division_4_filled（不可以为admin_division_4_ods），原因反填的ad4需要在StandarlizeComponentsID模块进行标准化

        userMap.put("zipcode", userOds.getZipcode());
        userMap.put("latitude", String.valueOf(userOds.getLatitude()));
        userMap.put("longitude", String.valueOf(userOds.getLongitude()));

        // confidence置信度标识
        userMap.put("user_verified",userOds.getUser_verified());
        userMap.put("user_adjusted",userOds.getUser_adjusted());
        userMap.put("geoinfo_confirm",userOds.getGeoinfo_confirm());

        // id-mapping数据透传
        userMap.put("original_admin_division_1_ods",userOds.getState());
        userMap.put("original_admin_division_2_ods",userOds.getCity());
        userMap.put("original_admin_division_3_ods",userOds.getDistrict());
        userMap.put("original_admin_division_4_ods",userOds.getTown());
        userMap.put("original_raw_address",original_raw_address);

        traceMsg.raw_address = raw_address;
        traceMsg.addEvent("userMap:", String.valueOf(userMap));
        return userMap;
    }

    private Map<String, String> processHere(String content_str, TraceMsg traceMsg) {
        traceMsg.addEvent("hereOds",content_str);
//        ODSHereSchemaTH odsHereInfo = GsonUtil.GsonToBean(content_str, ODSHereSchemaTH.class);
        ODSHereSchema odsHereSchema = GsonUtil.GsonToBean(content_str, ODSHereSchema.class);
        HashMap<String, String> result_map = new HashMap<String, String>();

        /*
        * id here有对原始的admin进行离线反填
        * 反填后的admin信息位于admin_division_1/2/3/4_filled
        * 反填前的admin信息位于原始的admin1/admin2/admin3/admin4
        * */

        // 反填的admin信息
        result_map.put("admin_division_1_ods",odsHereSchema.getAdmin_division_1_filled());
        result_map.put("admin_division_2_ods",odsHereSchema.getAdmin_division_2_filled());
        result_map.put("admin_division_3_ods",odsHereSchema.getAdmin_division_3_filled());
        result_map.put("admin_division_4_filled",odsHereSchema.getAdmin_division_4_filled());   // 此处需命名为admin_division_4_filled（不可以为admin_division_4_ods），原因反填的ad4需要在StandarlizeComponentsID模块进行标准化
        result_map.put("raw_address",odsHereSchema.getAddress());
        // 额外信息透传
         //street_name当做jalan处理，且命名必须为jalan_parsed，需要在StandarlizeComponentsID模块进行对应的切词处理
        result_map.put("jalan_parsed",odsHereSchema.getStreet_name());
        result_map.put("house_number_parsed",odsHereSchema.getHouse_number());
        result_map.put("zipcode",odsHereSchema.getZipcode());
         //有NaN值，特殊处理
        result_map.put("rt_parsed",!CommonUtil.isNan(odsHereSchema.getRw())?odsHereSchema.getRw():"");
        result_map.put("rw_parsed",!CommonUtil.isNan(odsHereSchema.getRt())?odsHereSchema.getRt():"");
        result_map.put("block_parsed",!CommonUtil.isNan(odsHereSchema.getBlock())?odsHereSchema.getBlock():"");
        result_map.put("place_name_parsed",odsHereSchema.getPlace_name());

        // 经纬度
        Double lat = odsHereSchema.getLat();
        Double lon = odsHereSchema.getLon();
        result_map.put("latitude", String.valueOf(lat));
        result_map.put("longitude", String.valueOf(lon));

        // 原始信息透传
        result_map.put("original_admin_division_1_ods",odsHereSchema.getAdmin1());
        result_map.put("original_admin_division_2_ods",odsHereSchema.getAdmin2());
        result_map.put("original_admin_division_3_ods", odsHereSchema.getAdmin3());
        result_map.put("original_admin_division_4_ods",odsHereSchema.getAdmin4());
        result_map.put("original_raw_address",odsHereSchema.getAddress());

        traceMsg.addEvent("here_result", GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processTomtom(String content_str, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSTomTomSchema tomtom = GsonUtil.GsonToBean(content_str, ODSTomTomSchema.class);
        result_map.put("latitude", String.valueOf(tomtom.getLatitude()));
        result_map.put("longitude", String.valueOf(tomtom.getLongitude()));
        result_map.put("admin_division_1_ods", StringUtils.isNotBlank(tomtom.getAdmin_division_1())?tomtom.getAdmin_division_1():"");
        result_map.put("admin_division_2_ods", StringUtils.isNotBlank(tomtom.getAdmin_division_2())?tomtom.getAdmin_division_2():"");
        result_map.put("admin_division_3_ods", StringUtils.isNotBlank(tomtom.getAdmin_division_3())?tomtom.getAdmin_division_3():"");
        result_map.put("admin_division_4_ods", StringUtils.isNotBlank(tomtom.getAdmin_division_4())?tomtom.getAdmin_division_4():"");

        result_map.put("rt_parsed",StringUtils.isNotBlank(tomtom.getRt())?tomtom.getRt():"");
        result_map.put("rw_parsed",StringUtils.isNotBlank(tomtom.getRw())?tomtom.getRw():"");
        result_map.put("block_parsed",StringUtils.isNotBlank(tomtom.getBlock())?tomtom.getBlock():"");
        result_map.put("place_name_parsed",StringUtils.isNotBlank(tomtom.getPlace_name()) ? tomtom.getPlace_name() : "");
        result_map.put("jalan_parsed",StringUtils.isNotBlank(tomtom.getStreet_name())? tomtom.getStreet_name():"");
        result_map.put("zipcode",StringUtils.isNotBlank(tomtom.getZipcode())? tomtom.getZipcode():"");
        result_map.put("house_number_parsed",StringUtils.isNotBlank(tomtom.getHouse_number())?tomtom.getHouse_number():"");

        result_map.put("admin_division_4_filled",StringUtils.isNotBlank(tomtom.getAdmin_division_4_filled())?tomtom.getAdmin_division_4_filled():"");

        result_map.put("original_admin_division_1_ods",result_map.get("admin_division_1_ods"));
        result_map.put("original_admin_division_2_ods",result_map.get("admin_division_2_ods"));
        result_map.put("original_admin_division_3_ods",result_map.get("admin_division_3_ods"));
        result_map.put("original_admin_division_4_ods",result_map.get("admin_division_4_ods"));

        result_map.put("original_raw_address",StringUtils.isNotBlank(tomtom.getAddress())?tomtom.getAddress():"");
        traceMsg.addEvent("tomtom ods",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processDataMining(String content_str, TraceMsg traceMsg) {
        return  null;
    }

    private Map<String, String> processFoody(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSFoodySchemaTH foodyInfo = GsonUtil.GsonToBean(originContent, ODSFoodySchemaTH.class);
        result_map.put("latitude", StringUtils.isNotBlank(foodyInfo.getLat())?foodyInfo.getLat():"0.0");
        result_map.put("longitude", StringUtils.isNotBlank(foodyInfo.getLng())?foodyInfo.getLng():"0.0");
        result_map.put("admin_division_1_ods", foodyInfo.getAdmin1());
        result_map.put("admin_division_2_ods", foodyInfo.getAdmin2());
        result_map.put("admin_division_3_ods", foodyInfo.getAdmin3());
        result_map.put("admin_division_4_ods","");
        result_map.put("admin_division_4_filled",StringUtils.isNotBlank(foodyInfo.getAdmin_division_4_filled())?foodyInfo.getAdmin_division_4_filled():"");
        result_map.put("raw_address", foodyInfo.getRaw_address());

        result_map.put("original_admin_division_1_ods",result_map.get("admin_division_1_ods"));
        result_map.put("original_admin_division_2_ods",result_map.get("admin_division_2_ods"));
        result_map.put("original_admin_division_3_ods",result_map.get("admin_division_3_ods"));
        result_map.put("original_admin_division_4_ods",result_map.get("admin_division_4_ods"));
        result_map.put("original_raw_address",foodyInfo.getRaw_address());
        // 算法侧要求保留字段，需放置在extra_info中
        result_map.put("total_size", String.valueOf(foodyInfo.getTotal_size()));
        result_map.put("cluster_ratio", String.valueOf(foodyInfo.getCluster_ratio()));
        result_map.put("id", foodyInfo.getId());


        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;
    }
    private Map<String, String> processSPX(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSFoodySchemaTH foodyInfo = GsonUtil.GsonToBean(originContent, ODSFoodySchemaTH.class);
        result_map.put("latitude", StringUtils.isNotBlank(foodyInfo.getLat())?foodyInfo.getLat():"0.0");
        result_map.put("longitude", StringUtils.isNotBlank(foodyInfo.getLng())?foodyInfo.getLng():"0.0");
        result_map.put("admin_division_1_ods", foodyInfo.getAdmin1());
        result_map.put("admin_division_2_ods", foodyInfo.getAdmin2());
        result_map.put("admin_division_3_ods", foodyInfo.getAdmin3());
        result_map.put("admin_division_4_ods","");
        result_map.put("admin_division_4_filled",StringUtils.isNotBlank(foodyInfo.getAdmin_division_4_filled())?foodyInfo.getAdmin_division_4_filled():"");
        result_map.put("raw_address", foodyInfo.getRaw_address());

        result_map.put("original_admin_division_1_ods",result_map.get("admin_division_1_ods"));
        result_map.put("original_admin_division_2_ods",result_map.get("admin_division_2_ods"));
        result_map.put("original_admin_division_3_ods",result_map.get("admin_division_3_ods"));
        result_map.put("original_admin_division_4_ods",result_map.get("admin_division_4_ods"));
        result_map.put("original_raw_address",foodyInfo.getRaw_address());
        // 算法侧要求保留字段，需放置在extra_info中
        result_map.put("total_size", String.valueOf(foodyInfo.getTotal_size()));
        result_map.put("cluster_ratio", String.valueOf(foodyInfo.getCluster_ratio()));
        result_map.put("id", foodyInfo.getId());


        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

//    覆盖率统计
    private Map<String, String> processStat(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSStatSchema odsStatSchema = GsonUtil.GsonToBean(originContent, ODSStatSchema.class);
        result_map.put("latitude", String.valueOf(odsStatSchema.getLat()));
        result_map.put("longitude", String.valueOf(odsStatSchema.getLon()));
        result_map.put("admin_division_1_ods", odsStatSchema.getAdmin_division_1());
        result_map.put("admin_division_2_ods", odsStatSchema.getAdmin_division_2());
        result_map.put("admin_division_3_ods", odsStatSchema.getAdmin_division_3());
        result_map.put("admin_division_4_ods",odsStatSchema.getAdmin_division_4());
        result_map.put("raw_address", odsStatSchema.getRaw_address());
        result_map.put("zipcode", odsStatSchema.getZipcode());

        result_map.put("original_admin_division_1_ods",result_map.get("admin_division_1_ods"));
        result_map.put("original_admin_division_2_ods",result_map.get("admin_division_2_ods"));
        result_map.put("original_admin_division_3_ods",result_map.get("admin_division_3_ods"));
        result_map.put("original_admin_division_4_ods",result_map.get("admin_division_4_ods"));
        result_map.put("original_raw_address",odsStatSchema.getRaw_address());
        result_map.put("source_id", odsStatSchema.getId());

        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    /** 街景（stvw）：解析算法侧格式（unique_id、index_id、pp_schema），缓存 pp 到 inputMessage 并只产出 index_id，避免 pp 的 JSON 来回转换导致 Extra_Info 非法转义。 */
    private Map<String, String> processStvw(InputMessage inputMessage, String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<>();
        ODSStvwSchema schema = GsonUtil.GsonToBean(originContent, ODSStvwSchema.class);
        if (schema == null || schema.getPp() == null) {
            traceMsg.addEvent("stvw_parse_failed", "pp is null");
            return result_map;
        }
        inputMessage.setStvwCachedPp(schema.getPp());
        result_map.put("index_id", schema.getIndex_id() != null ? schema.getIndex_id() : "");
        traceMsg.addEvent("stvw_ods_content", "index_id=" + result_map.get("index_id"));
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
        result_map.put("polygon", ods.getPolygon());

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

    public static void main(String[] args) {
        System.out.println(findLastFiveDigits("Jalan Palang Merah No.23, Aur, Medan Maimun, Kota Medan, Sumatera Utara, Indonesia, 20151"));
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

}
