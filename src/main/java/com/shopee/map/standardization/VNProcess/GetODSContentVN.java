package com.shopee.map.standardization.VNProcess;

import com.shopee.map.access.ODSContent;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.standardization.RiskStandardization;
import com.shopee.map.standardization.BRProcess.FillPPSchemaBR;
import com.shopee.map.standardization.BRProcess.GetODSContentBR;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import com.shopee.map.filter.filterUtils;

import java.text.Normalizer;
import java.util.*;
import java.util.stream.Collectors;

import static com.shopee.map.utils.AccessUtil.*;
import static com.shopee.map.utils.CommonUtil.removeGPlus;

public class GetODSContentVN extends RichFlatMapFunction<InputMessage, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {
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
        // 输入——InputMessage,输出——三元组:<InputMessage,Map<String,String>,TraceMsg>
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
            // 统计数据ods从InputMessage字段中找
            ods = inputMessage.getOds_content();
            traceMsg.addEvent("get_ods_from_mq", ods);
        } else if (Risk.equals(inputMessage.getSource())) {
            // 风险数据ods从InputMessage字段中找
            ods = inputMessage.getOds_content();
            traceMsg.addEvent("get_ods_from_mq",ods);
        } else {
            // 其他数据从PPHbase库中获得
            ods = PPHbase.getOds(ods_id, inputMessage.getRegion(), traceMsg);
        }

        if (StringUtils.isBlank(ods)) {
            // 检查变量ods是否为空或空白。如果 ods 为空或空白，对traceMsg标记存在错误，添加错误码和事件信息，将事件信息写入，然后直接返回，终止当前方法的执行
            traceMsg.has_error = true;
            traceMsg.addErrorCode("NOT FIND ODS");
            traceMsg.addEvent("NOT FIND ODS", ods_id);
            traceMsg.writeEvents();
            return;
        }
        ODSContent odsContent = GsonUtil.GsonToBean(ods, ODSContent.class);
        String originContent = odsContent.getOriginContent();
        // 得到ods中的原始数据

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
        } else if (FoodyAggregate.equals(source) || FoodyNoAggregate.equals(source)) {
            result = processFoodyNew(originContent,traceMsg);
        } else if (ULFillCoordinates.equals(source)){
            result = processUL(originContent,traceMsg);
        } else if (NoPointInterpolation.equals(source)){
            result = processInterpolation(originContent,traceMsg);
        } else if (PointInterpolation.equals(source)) {
            result = processInterpolation2(originContent, traceMsg);
        } else if (GoogleCrawler.equals(source)){
            result = processGoogleCrawler(originContent,traceMsg);
        } else if (GrabCrawler.equals(source)){
            result = processGrabCrawler(originContent,traceMsg);
        } else if (ParentChild.equals(source)) {
            result = processParentChild(originContent,traceMsg);
        } else if(Stat.equals(source)) {
            result = processStat(originContent, traceMsg);
        } else if (Risk.equals(source)) {
            // 针对不同来源的数据进行不同的process操作
            result = processRisk(originContent,traceMsg);
        }else if (PoiPlatform.equals(source)) {
            inputMessage.setOds_content(originContent);
            result = processPoiPlatform(originContent, traceMsg);
        }else if (Waze.equals(source)) {
            result = processWaze(originContent, traceMsg);
        } else if (FoodNow.equals(source)) {
            result = processFoodNow(originContent, traceMsg);
        }


        // // 区分admin 新老数据并标记, vn admin 2级数据标记为新数据，3级数据标记为老数据
        markDataAsNewOrOld(source, result, traceMsg);

         // adress std from ivy
        if(Google.equals(source) || GoogleCrawler.equals(source) || User.equals(source) || SpxDriver.equals(source)) {
            traceMsg.addEvent("add_std_address_mapping_tag", "vn region, use br std address mapping hive table, source: " + source);
            result = GetODSContentBR.addStdAddressMappingTag(result, traceMsg);
        }

        if (result == null) {
            traceMsg.addEvent("get_ods_content_vn_result_map_is_null", "result_map is null");
            traceMsg.writeEvents();
        }
        

        // 与历史逻辑保持一致
        if(!Risk.equals(source) || result != null){
            // 排除掉source为风险数据且process后result为null的数据
            collector.collect(Tuple3.of(inputMessage, result, traceMsg));
            // result_map.put("admin_division_1_ods", ad1);
            // result_map.put("admin_division_2_ods", ad2);
            // result_map.put("admin_division_3_ods", ad3);
            // result_map.put("raw_address", address);
            // result_map.put("receiver_address", input);
            // result_map.put("unique_id", unique_id);
            // result_map.put("status", String.valueOf(status));
            // 保留原始信息，且后续流程不再对此字段变更
            // result_map.put("original_admin_division_1_ods", ad1);
            // result_map.put("original_admin_division_2_ods", ad2);
            // result_map.put("original_admin_division_3_ods", ad3);
            // result_map.put("original_raw_address", input);
        }

    }

    private Map<String, String> processFoodNow(String originContent, TraceMsg traceMsg) {
        ODSFoodNowSchema food_result = GsonUtil.GsonToBean(originContent, ODSFoodNowSchema.class);
        HashMap<String, String> result_map = new HashMap<>();
        result_map.put("latitude", String.valueOf(food_result.getLatitude()));
        result_map.put("longitude",String.valueOf(food_result.getLongitude()));
        // raw_address由name和address拼接，格式为name,address
        result_map.put("raw_address", food_result.getName() + "," + food_result.getAddress());

        // 原始信息保留
        result_map.put("original_raw_address", food_result.getName() + "," + food_result.getAddress());
        result_map.put("original_address", food_result.getAddress());
        result_map.put("original_name", food_result.getName());
        result_map.put("original_latitude", String.valueOf(food_result.getLatitude()));
        result_map.put("original_longitude", String.valueOf(food_result.getLongitude()));
        result_map.put("ods_id",food_result.getHash_key());
        traceMsg.addEvent("foody_ods_content",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processRisk(String originContent, TraceMsg traceMsg) {
        // 针对风险数据的process过程
        HashMap<String, String> result_map = new HashMap<>();
        ODSRiskSchema odsRiskInfo = GsonUtil.GsonToBean(originContent, ODSRiskSchema.class);
        String input = odsRiskInfo.getReceiver_address();
        String unique_id = odsRiskInfo.getOrder_id();
        Integer status = odsRiskInfo.getStatus();
        Double update_timestamp = odsRiskInfo.getUpdate_timestamp();
        // private String order_id;// 订单编号
        // private String receiver_address;// 收货地址
        // private int status; //TH 反作弊：1 对应（代表新增或修改），0对应（代表删除）
        // private double update_timestamp;// 更新时间戳
        // private String grass_date;

        if (input == null){
            // 如果为空记入traceMsg
            traceMsg.has_error = true;
            traceMsg.addEvent("vn risk receiver_address is null","receiver_address:" + input);
            traceMsg.addErrorCode(RiskStandardization.RISKINVALIDADDRESS);
            traceMsg.writeEvents();
            return null;
        }
        /*
        vn 风控数据receiver_address拼接规则：
        最右往左拆，依次为address, ad3, ad2, ad1 中间是用逗号隔开的
         */
        String zipcode,region,ad1,ad2,ad3,address;
        List<String> spiltElement = Arrays.stream(input.split(",")).map(String::trim).collect(Collectors.toList());
        // 拆地址过程
        // input.split(",")：将输入的地址字符串 input 按逗号分隔成字符串数组。
        // Arrays.stream(...)：将字符串数组转换为流。
        // map(String::trim)：对每个字符串元素去除前后空格。
        // collect(Collectors.toList())：将处理后的元素收集到一个 List 中。

        int length = spiltElement.size();
        if (length>3){
            ad1 = spiltElement.get(length-1);
            // ad1(省级？)
            ad2 = spiltElement.get(length-2);
            // ad2(市级？)
            ad3 = spiltElement.get(length-3);
            // ad3(区级?)
            address = StringUtils.join(spiltElement.subList(0,length-3)," ,");
            // address(具体地址门牌号？)
            result_map.put("admin_division_1_ods", ad1);
            result_map.put("admin_division_2_ods", ad2);
            result_map.put("admin_division_3_ods", ad3);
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
            traceMsg.addEvent("vn risk element missed","receiver_address:"+input+"  receiver_address length:"+length);
            traceMsg.addErrorCode("INVALID ADDRESSS");
            traceMsg.writeEvents();
            return null;
        }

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
        return result_map;


    }

    private Map<String, String> processGrabCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        GrabCrawlerSchema grab_result = GsonUtil.GsonToBean(originContent, GrabCrawlerSchema.class);
        if (StringUtils.isBlank(grab_result.getAddress()) && StringUtils.isBlank(grab_result.getRaw_address()))
            return null;
        result_map.put("raw_address",grab_result.getPoiID().length() <=16 ? grab_result.getAddress():grab_result.getRaw_address());
        result_map.put("latitude",grab_result.getLatitude() + "");
        result_map.put("longitude",grab_result.getLongitude() + "");
        result_map.put("poi_name",grab_result.getName());
        result_map.put("zipcode",grab_result.getZipcode());
        result_map.put("grab_crawler_data","");
        // polygon信息透穿
        result_map.put("polygon", grab_result.getPolygon());
        String address = grab_result.getAddress();
        String name = grab_result.getName();

        if (grab_result.getPoiID().length() <= 16 && !removeAccents(address).replaceAll("[\\s,\\-:]", "").contains(removeAccents(name).replaceAll("[\\s,\\-:]", ""))) {
            result_map.put("need_ner_poi","true");
        }

        // 原始信息透传
        result_map.put("original_raw_address",grab_result.getRaw_address());


        traceMsg.raw_address = grab_result.getRaw_address();
        return  result_map;
    }

    private Map<String, String> processInterpolation(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        result_map.put("pp_json",originContent);


        return result_map;
    }

    private Map<String, String> processInterpolation2(String content_str, TraceMsg traceMsg) {
        ODSPointinterpolationSchema ods = GsonUtil.GsonToBean(content_str, ODSPointinterpolationSchema.class);
        traceMsg.addEvent("interpolation_ods:", content_str);
        HashMap<String, String> userMap = new HashMap<String, String>();
        userMap.put("raw_address", ods.getAddress());
        userMap.put("admin_division_1_ods", ods.getAdmin_division_1());
        userMap.put("admin_division_2_ods", ods.getAdmin_division_2());
        userMap.put("admin_division_3_ods",ods.getAdmin_division_3());
        userMap.put("zipcode", ods.getZipcode());
        userMap.put("latitude", String.valueOf(ods.getLatitude()));
        userMap.put("longitude", String.valueOf(ods.getLongitude()));
        traceMsg.raw_address = ods.getAddress();

        // id-mapping数据透传，后续不改动
        userMap.put("original_admin_division_1_ods",ods.getAdmin_division_1());
        userMap.put("original_admin_division_2_ods",ods.getAdmin_division_2());
        userMap.put("original_admin_division_3_ods",ods.getAdmin_division_3());
        userMap.put("original_raw_address",ods.getAddress());

        traceMsg.addEvent("userMap:", String.valueOf(userMap));
        return userMap;
    }


    // hongyi foody挖掘数据，schema与old foody数据不一致，access区分为foody_aggregate和foody_no_aggregate，standard将foody_no_aggregate转换为foody进行兜底；
    private Map<String, String> processFoodyNew(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSFoodySchemaTH foodyInfo = GsonUtil.GsonToBean(originContent, ODSFoodySchemaTH.class);
        result_map.put("latitude", String.valueOf(foodyInfo.getLat()));
        result_map.put("longitude", String.valueOf(foodyInfo.getLng()));
        // vn需要ad1-ad3
        result_map.put("admin_division_1_ods", foodyInfo.getAdmin1());
        result_map.put("admin_division_2_ods", foodyInfo.getAdmin2());
        result_map.put("admin_division_3_ods",foodyInfo.getAdmin3());

        String rawAddress = foodyInfo.getRaw_address();
        rawAddress = this.deleteRawAddressBrackets(rawAddress, result_map, traceMsg);
        result_map.put("raw_address", rawAddress);


        // 原始信息保留，id-mapping透传
        result_map.put("original_admin_division_1_ods", foodyInfo.getAdmin1());
        result_map.put("original_admin_division_2_ods", foodyInfo.getAdmin2());
        result_map.put("original_admin_division_3_ods",foodyInfo.getAdmin3());
        result_map.put("original_raw_address", foodyInfo.getRaw_address());

        // 算法侧要求保留字段，需放置在extra_info中
        result_map.put("total_size", String.valueOf(foodyInfo.getTotal_size()));
        result_map.put("cluster_ratio", String.valueOf(foodyInfo.getCluster_ratio()));
        result_map.put("id", foodyInfo.getId());

        // pipeline 3.0-VN内部源增量数据修改坐标 https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
        // 添加修改信息
        result_map.put("loc_confidence", String.valueOf(foodyInfo.getAlgo_xy_loc_confidence()));
        result_map.put("is_deleted", String.valueOf(foodyInfo.getAlgo_xy_is_deleted()));
        result_map.put("deleted_reason", foodyInfo.getAlgo_xy_delete_reason());
        result_map.put("method", foodyInfo.getAlgo_xy_method());
        result_map.put("ext", foodyInfo.getAlgo_xy_ext());
        // 如若is_deleted为-1，则不进行坐标覆盖，反之进行坐标覆盖
        if (foodyInfo.getAlgo_xy_is_deleted() != -1) {
            result_map.put("latitude", String.valueOf(foodyInfo.getAlgo_xy_modified_lat()));
            result_map.put("longitude", String.valueOf(foodyInfo.getAlgo_xy_modified_lon()));
            result_map.put("raw_latitude", String.valueOf(foodyInfo.getLat()));
            result_map.put("raw_longitude", String.valueOf(foodyInfo.getLng()));
        }

        traceMsg.addEvent("foody_ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;
    }


    private Map<String, String> processUL(String originContent, TraceMsg traceMsg) {
        PPSchema pp = GsonUtil.GsonToBean(originContent, PPSchema.class);
        HashMap<String, String> result_map = new HashMap<>();

        String rawAddress = pp.getRawAddress();
        rawAddress = this.deleteRawAddressBrackets(rawAddress, result_map, traceMsg);
        result_map.put("raw_address",rawAddress);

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

    private Map<String, String> processFoody(String originContent, TraceMsg traceMsg) {
        ODSFoodySchemaVN foody_result = GsonUtil.GsonToBean(originContent, ODSFoodySchemaVN.class);
        HashMap<String, String> result_map = new HashMap<>();
        result_map.put("latitude", String.valueOf(foody_result.getLatitude()));
        result_map.put("longitude",String.valueOf(foody_result.getLongitude()));

        String rawAddress = foody_result.getAddress();
        rawAddress = this.deleteRawAddressBrackets(rawAddress, result_map, traceMsg);
        result_map.put("raw_address",rawAddress);


        result_map.put("ods_id",foody_result.getOds_id());
        result_map.put("original_raw_address",foody_result.getAddress());

        traceMsg.addEvent("foody_ods_content",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processSpxDriver(String originContent, TraceMsg traceMsg) {
        ODSSPXSchema spx_result = GsonUtil.GsonToBean(originContent, ODSSPXSchema.class);
        HashMap<String, String> result_map = new HashMap<String, String>();
        result_map.put("admin_division_1_ods", spx_result.getAdmin_division_1());
        result_map.put("admin_division_2_ods", spx_result.getAdmin_division_2());
        result_map.put("admin_division_3_ods", spx_result.getAdmin_division_3());
        result_map.put("zipcode", spx_result.getZipcode());

        String rawAddress = spx_result.getAddress();
        rawAddress = this.deleteRawAddressBrackets(rawAddress, result_map, traceMsg);
        result_map.put("raw_address",rawAddress);

        result_map.put("latitude", String.valueOf(spx_result.getLatitude()));
        result_map.put("longitude", String.valueOf(spx_result.getLongitude()));

        // 透传原始数据
        result_map.put("original_admin_division_1_ods",spx_result.getAdmin_division_1());
        result_map.put("original_admin_division_2_ods",spx_result.getAdmin_division_2());
        result_map.put("original_admin_division_3_ods",spx_result.getAdmin_division_3());
        result_map.put("original_raw_address",spx_result.getAddress());

        // pipeline 3.0-VN内部源增量数据修改坐标 https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
        // 添加修改信息
        result_map.put("loc_confidence", String.valueOf(spx_result.getAlgo_xy_loc_confidence()));
        result_map.put("is_deleted", String.valueOf(spx_result.getAlgo_xy_is_deleted()));
        result_map.put("deleted_reason", spx_result.getAlgo_xy_delete_reason());
        result_map.put("method", spx_result.getAlgo_xy_method());
        result_map.put("ext", spx_result.getAlgo_xy_ext());
        // 如若is_deleted为-1，则不进行坐标覆盖，反之进行坐标覆盖
        if (spx_result.getAlgo_xy_is_deleted() != -1) {
            result_map.put("latitude", String.valueOf(spx_result.getAlgo_xy_modified_lat()));
            result_map.put("longitude", String.valueOf(spx_result.getAlgo_xy_modified_lon()));
            result_map.put("raw_latitude", String.valueOf(spx_result.getLatitude()));
            result_map.put("raw_longitude", String.valueOf(spx_result.getLongitude()));
        }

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


        google_result.getAddress_components()
                .stream()
                .filter(addressComponent -> addressComponent.getTypes() != null
                        && addressComponent.getTypes().size() != 0
                        && result_map.containsKey(addressComponent.getTypes().get(0)))
                .forEach(addressComponent -> result_map.put(addressComponent.getTypes().get(0), addressComponent.getLong_name()));

        String rawAddress = result_map.remove("formatted_address");
        result_map.put("raw_address", removeGPlus(rawAddress));

        result_map.put("original_raw_address",rawAddress);
        traceMsg.raw_address = rawAddress;
        traceMsg.addEvent("google_ods_content", GsonUtil.BeanToJson(result_map));

        return result_map;
    }

    private Map<String, String> processGoogleCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(originContent, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFull_address()))
            return null;
        result_map.put("raw_address",removeGPlus(google_result.getFull_address()));
        result_map.put("address",removeGPlus(google_result.getAddress()));
        result_map.put("latitude",google_result.getLat() + "");
        result_map.put("longitude",google_result.getLon() + "");
        result_map.put("poi_name",google_result.getPoi_name());
        result_map.put("google_crawler_data","");
        result_map.put("category",google_result.getCategories() != null && google_result.getCategories().size() >= 1? google_result.getCategories().get(0):"");

        // 原始信息透传
        result_map.put("original_raw_address",google_result.getFull_address());


        traceMsg.raw_address = google_result.getFull_address();
        return  result_map;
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
        userMap.put("zipcode", userOds.getZipcode());
        userMap.put("latitude", String.valueOf(userOds.getLatitude()));
        userMap.put("longitude", String.valueOf(userOds.getLongitude()));
        traceMsg.raw_address = userOds.getAddress();

        // id-mapping数据透传，后续不改动
        userMap.put("original_admin_division_1_ods",userOds.getState());
        userMap.put("original_admin_division_2_ods",userOds.getCity());
        userMap.put("original_admin_division_3_ods",userOds.getDistrict());
        userMap.put("original_raw_address",userOds.getAddress());

        // pipeline 3.0-VN内部源增量数据修改坐标 https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
        // 添加修改信息
        userMap.put("loc_confidence", String.valueOf(userOds.getAlgo_xy_loc_confidence()));
        userMap.put("is_deleted", String.valueOf(userOds.getAlgo_xy_is_deleted()));
        userMap.put("deleted_reason", userOds.getAlgo_xy_delete_reason());
        userMap.put("method", userOds.getAlgo_xy_method());
        userMap.put("ext", userOds.getAlgo_xy_ext());
        // 如若is_deleted为-1，则不进行坐标覆盖，反之进行坐标覆盖
        if (userOds.getAlgo_xy_is_deleted() != -1) {
            userMap.put("latitude", String.valueOf(userOds.getAlgo_xy_modified_lat()));
            userMap.put("longitude", String.valueOf(userOds.getAlgo_xy_modified_lon()));
            userMap.put("raw_latitude", String.valueOf(userOds.getLatitude()));
            userMap.put("raw_longitude", String.valueOf(userOds.getLongitude()));
        }

        traceMsg.addEvent("userMap:", String.valueOf(userMap));
        return userMap;
    }

    private Map<String, String> processHere(String content_str, TraceMsg traceMsg) {
        ODSHereSchemaVN odsHereInfo = GsonUtil.GsonToBean(content_str, ODSHereSchemaVN.class);
        String oriSource = odsHereInfo.getOri_source();
        HashMap<String, String> result_map_vn = new HashMap<String, String>();
        //result_map_vn.put("place_id",odsHereInfo.getPlace_id());
        result_map_vn.put("heresource",oriSource);
        result_map_vn.put("official_poi_name",odsHereInfo.getOfficial_poi_name());
        result_map_vn.put("geocoded_level_2",odsHereInfo.getGeocoded_level_2());
        result_map_vn.put("geocoded_level_3",odsHereInfo.getGeocoded_level_3());
        result_map_vn.put("geocoded_level_4",odsHereInfo.getGeocoded_level_4());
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

        if (odsHereInfo.getGeocoded_display_latitude() != null && odsHereInfo.getGeocoded_display_latitude() != 0.0) {
            result_map_vn.put("latitude", String.valueOf(odsHereInfo.getGeocoded_display_latitude()));
        } else {
            result_map_vn.put("latitude", String.valueOf(odsHereInfo.getGeocoded_routing_latitude()));
        }
        if (odsHereInfo.getGeocoded_display_longitude() !=null && odsHereInfo.getGeocoded_display_longitude() != 0.0) {
            result_map_vn.put("longitude", String.valueOf(odsHereInfo.getGeocoded_display_longitude()));
        } else {
            result_map_vn.put("longitude", String.valueOf(odsHereInfo.getGeocoded_routing_longitude()));
        }
        if (Objects.equals(oriSource, "ORI")){
            if (!StringUtils.isBlank(odsHereInfo.getGeocoded_street_name())){
                result_map_vn.put("raw_address", odsHereInfo.getGeocoded_street_name());
                result_map_vn.put("original_raw_address",odsHereInfo.getGeocoded_street_name());
            }
            else {
                result_map_vn.put("raw_address", "");
                result_map_vn.put("original_raw_address","");
            }
        }
        else {
            if (!StringUtils.isBlank(odsHereInfo.getAddress())){
                result_map_vn.put("raw_address", odsHereInfo.getAddress());
                result_map_vn.put("original_raw_address", odsHereInfo.getAddress());
            }
            else{
                result_map_vn.put("raw_address", "");
                result_map_vn.put("original_raw_address", "");
            }
            if (odsHereInfo.getPostalCode() != null){
                result_map_vn.put("zipcode",odsHereInfo.getPostalCode());
            }
        }
        traceMsg.addEvent("here_result", GsonUtil.BeanToJson(result_map_vn));
        return result_map_vn;
    }

    private Map<String, String> processTomtom(String content_str, TraceMsg traceMsg) {
        return null;
    }

    private Map<String, String> processDataMining(String content_str, TraceMsg traceMsg) {
        return null;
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

    private static String removeAccents(String input) {
        if (input == null) return "";

        // Normalize the input to decomposed form (NFD)
        String normalized = Normalizer.normalize(input, Normalizer.Form.NFD);

        // Remove diacritics using a regex
        return normalized.replaceAll("\\p{M}", "");
    }

    private String deleteRawAddressBrackets(String rawAddress, HashMap<String, String> result_map, TraceMsg traceMsg) {
        String newRawAddress = rawAddress;
        if (rawAddress.contains("[") || rawAddress.contains("]")) {
            traceMsg.addEvent("vn_raw_address_contain_bracket", rawAddress);
            newRawAddress = CommonUtil.DeleteBracketInVnFoodyRawAddress(rawAddress, traceMsg);
            if (newRawAddress != null && !"".equals(newRawAddress)) {
                if (!newRawAddress.equals(rawAddress)) {
                    traceMsg.addEvent("vn_delete_bracket_changed", "old: " + rawAddress + ", new: " + newRawAddress);
                    result_map.put("raw_address_after_delete_bracket", newRawAddress);
//                    traceMsg.index_id = rawAddress; // just for debug in test env
                }else {
                    traceMsg.addEvent("vn_delete_bracket_not_changed", "old: " + rawAddress);
                }
            } else {
                traceMsg.addEvent("vn_delete_bracket_failed", rawAddress + ", " + newRawAddress);
            }

        } else {
            traceMsg.addEvent("vn_raw_address_not_contain_bracket", rawAddress);
            result_map.put("raw_address_after_delete_bracket", "");
        }
        return newRawAddress;
    }

    /**
     * 区分新老数据并标记在userMap中
     * @param source 数据源
     * @param userMap 用户数据Map
     * @param traceMsg 追踪消息对象
     */
    private void markDataAsNewOrOld(String source, Map<String, String> userMap, TraceMsg traceMsg) {
        try {
            List<String> externalSources = new ArrayList<>();
            externalSources.add(Google);
            externalSources.add(GoogleCrawler);
            externalSources.add(TomTom);
            externalSources.add(Here);
            externalSources.add(GrabCrawler);
            if (externalSources.contains(source)) {
                // 当前rgc 服务未更新为官方2级，外部源数据使用rgc反填的3级admin，标记为老数据， rgc 服务后续会更新为官方2级，外部源数据需要标记为新数据
                userMap.put("data_type", "old");
                traceMsg.addEvent("data_type_marking_old", "external source: " + source + ", data_type: old");
                return;
            }
            
        
            // 记录日志到traceMsg用于调试
            String admin1 = userMap.getOrDefault("admin_division_1_ods", "");
            String admin2 = userMap.getOrDefault("admin_division_2_ods", "");
            String admin3 = userMap.getOrDefault("admin_division_3_ods", "");
            traceMsg.addEvent("data_type_marking", String.format("Source: %s, Admin1: %s, Admin2: %s, Admin3: %s",
                    source, admin1, admin2, admin3));
            if(!admin3.equals("")) {
                userMap.put("data_type", "old");
                traceMsg.addEvent("data_type_marking_old", "admin3 is not empty, mark data_type: old");
                return;
            } else {
                // 如果ad3为空，则认为是新数据
                userMap.put("data_type", "new");
                traceMsg.addEvent("data_type_marking_new", "admin3 is empty, mark data_type: new");
                return;
            }

            // if (filterUtils.isVNNewAd1AndAd2(admin1, admin2)) {
            //     userMap.put("data_type", "new");
            //     traceMsg.addEvent("data_type_marking_new", "data_type: new");
            //     return;
            // } else {
            //     userMap.put("data_type", "old");
            //     traceMsg.addEvent("data_type_marking_old", "data_type: old");
            //     return;
            // }
            
        } catch (Exception e) {
            // 如果出现异常，默认为老数据
            if (userMap != null) {
                userMap.put("data_type", "old");
            }
            
            traceMsg.addEvent("data_type_marking_error", "Error marking data type for source " + source + ": " + CommonUtil.getStackTrace(e));
        }
    }

}
