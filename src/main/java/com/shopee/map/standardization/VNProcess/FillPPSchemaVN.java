package com.shopee.map.standardization.VNProcess;

import com.shopee.map.filter.filterUtils;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.standardization.IDProcess.FillPPSchemaID;
import com.shopee.map.standardization.UnivasalOperator.GenerateFmt;
import com.shopee.map.utils.*;
import com.shopee.map.standardization.InputMessage;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;
import static com.shopee.map.utils.CommonUtil.removeVietnameseDiacritics;

import java.security.SecureRandom;
import java.io.InputStream;
import java.util.*;

import static com.shopee.map.utils.AccessUtil.*;

public class FillPPSchemaVN extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, PPSchema, TraceMsg>> {

    private static final String lang_code = "vi";
    private static final String country = Region.VN;

    private static final String vn_area_1_tag = "neighborhood";
    private static final String vn_area_2_tag = "group";
    private static final String vn_area_3_tag = "lot";
    private static final String vn_area_4_tag = "block";
    private static final String vn_street_1_tag = "street";
    private static final String vn_street_2_tag = "alley";


    private boolean use_parsing_tool = false;
    public static final Map<String, Integer> vn_confidence = new HashMap<String, Integer>() {{
        // 不同来源数据的置信度设定（由算法部门提供）
        put(PoiPlatform,99);
        put(ULFillCoordinates,66);
        put(Google, 60);
        put(GoogleCrawler,60);
        put(Here, 20);
        put(User, 18);
        put(SpxDriver,15);
        put(Foody,61);
        put(FoodyAggregate,62);
        put(NoPointInterpolation,11);
        put(PointInterpolation,12);
        put(GrabCrawler,60);
        put(ParentChild,78);  // 与jianpeng对齐，父子数据置信度置为78
        put(Stat,0);
        put(Risk,0);
        put(Waze,60);
        put(FoodNow,61);
    }};
    public FillPPSchemaVN(boolean use_parsing_tool){
        // 根据传入参数设置是否使用parsing_tool
        this.use_parsing_tool = use_parsing_tool;
    }
    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, PPSchema, TraceMsg>> collector) throws Exception {
        String source = input.f0.getSource();
        Map<String, String> address_components = input.f1;
        TraceMsg traceMsg = input.f2;
        PPSchema result = null;
        if (Google.equals(source)) {
            result = processGoogle(address_components, traceMsg);
        } else if (GoogleCrawler.equals(source)){
            result = processGoogleCrawler(address_components, traceMsg);
        } else if (User.equals(source)) {
            result = processUser(address_components, traceMsg);
        } else if (Here.equals(source)) {
            result = processHere(address_components, traceMsg);
        } else if (SpxDriver.equals(source)) {
            result = processSPX(address_components, traceMsg);
        } else if (Foody.equals(source)) {
            result = processFoody(address_components, traceMsg);
        } else if (FoodyAggregate.equals(source) || FoodyNoAggregate.equals(source)) {
            result = processFoodyNew(address_components, traceMsg);
        } else if (ULFillCoordinates.equals(source)) {
            result = processUL(address_components, traceMsg);
        } else if (NoPointInterpolation.equals(source)) {
            result = processInterpolation(address_components,traceMsg);
        } else if (PointInterpolation.equals(source)) {
            result = processInterpolation2(address_components,traceMsg);
        } else if (GrabCrawler.equals(source)){
            result = processGrabCrawler(address_components,traceMsg);
        } else if (ParentChild.equals(source)){
            result = processParentChild(address_components,traceMsg);
        } else if (Stat.equals(source)) {
            result = processStat(address_components, traceMsg);
        } else if (PoiPlatform.equals(source)) {
            result = processPoiPlatform(input.f0, input.f1,input.f2);
        } else if (Waze.equals(source)) {
            result = processWaze(address_components, traceMsg);
        }
        else if (Risk.equals(source)){
            result = processRisk(address_components,traceMsg);
            // 传入InputMessage初步转换成PPSchema
        } else if (FoodNow.equals(source)){
            result = processFoodNow(address_components,traceMsg);
            // 传入InputMessage初步转换成PPSchema
        }

        // 更新admin_hierarchy（新老数据映射）
        updateAdminHierarchy(result,address_components, traceMsg);

        setCommonInfo(result, input.f0, traceMsg, address_components);

        // Risk标签直接返回
        updatePoi(result,traceMsg);
        // 进一步处理InputMessage数据，标准化poi字段，取出并填充Formatted_address和Partial_formatted_address字段
        updateNer(result,traceMsg);


        

        // adress std from ivy
        if(Google.equals(source) || GoogleCrawler.equals(source) || User.equals(source) || SpxDriver.equals(source)) {
            result = processStdAddressMapping(result, address_components, traceMsg);
        }


        // 若是切词产生的信息包含在行政区内，则将其对应字段置为空，之后重新生成格式化数据和半格式化数据放入对应字段。
      
        if (result.getPartialFormattedAddress(lang_code).contains(")") || result.getPartialFormattedAddress(lang_code).contains("(")) {
            traceMsg.addEvent("pfmt_has_parentheses", result.getPartialFormattedAddress(lang_code));
        }

        // !!!!!!!!!
        //这一定要放在最好一个步骤，在其后面添加更新fmt的步骤会导致运营平台的强制fmt功能失效
        if (PoiPlatform.equals(source)){
            if (address_components.getOrDefault("use_address_as_fmt", "no").toLowerCase(Locale.ROOT).equals("yes")) {
                GenerateFmt.updatePpAddress(result, address_components, lang_code, traceMsg);
            }
        }

        String message_content = GsonUtil.BeanToJson(result);
        String message_type = "final_pp_data";
        traceMsg.addEvent(message_type, message_content);
        traceMsg.formatted_address = result.getFormattedAddress(lang_code);
        traceMsg.raw_address = result.getRawAddress();

        collector.collect(Tuple3.of(input.f0, result, traceMsg));
    }

    private PPSchema processFoodNow(Map<String, String> address_components, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsed_field = getParsedField(address_components);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_components.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_components.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_components.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_components.get("admin_division_2_rgc"));
        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));

        setAddressInfo(pp,address_components,parsed_field);
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }

    private void updateNer(PPSchema result, TraceMsg traceMsg) {
        String neighbourhood = result.getArea("area_1",lang_code);
        String street = result.getStreetValue("street_1",lang_code);
        String street_2 = result.getStreetValue("street_2",lang_code);
        String admin2 = result.GetAdmin2();
        if (StringUtils.isNotBlank(neighbourhood) && neighbourhood.equals(admin2)){
            traceMsg.addEvent("update_ner_area_1", "update area_1: " + neighbourhood + " -> ");
            result.getAddress_info().getAddress_component().getArea_info().put("area_1",
                    new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                        put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                                "",
                                lang_code,
                                "",
                                vn_area_1_tag
                        ));
                    }}
            );
        }
        if (StringUtils.isNotBlank(street) && street.equals(admin2)){
            traceMsg.addEvent("update_ner_street_1", "update street_1: " + street + " -> ");
            result.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                    new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                        put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                                "",lang_code,"",vn_street_1_tag,""
                        ));
                    }});
        }
        if (StringUtils.isNotBlank(street_2) && street_2.equals(admin2)){
            traceMsg.addEvent("update_ner_street_2", "update street_2: " + street_2 + " -> ");
            result.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                    new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                        put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                                "",lang_code,"",vn_street_2_tag,""
                        ));
                    }});
        }
        // 社区信息更新：当 neighbourhood 不为空，并且 admin2 或 admin3 中包含 neighbourhood（忽略大小写、空格和变音符号）时，
        // 会更新 result 对象中地址信息里的社区信息（area_info），将 "area_1" 对应的语言代码和相关区域值信息进行更新，置为空？
        // 其他类似
        // 总之，若是以上信息包含在行政区内，则将其对应字段置为空
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(result);
        result.getAddress_info().getFormatted_address().put(lang_code,addresses.f0);
        result.getAddress_info().getPartial_formatted_address().put(lang_code,addresses.f1);
        // 之后重新生成格式化数据和半格式化数据放入对应字段。
    }

    private void updatePoi(PPSchema result, TraceMsg traceMsg) {
        if (result.getPlace_type() == 1)
            // Place_type = 1说明不是poi，直接返回
            return;
        String poi = result.getPoiName(lang_code);
//        if (StringUtils.isNotBlank(poi) && poi.trim().contains(",") && !poi.trim().startsWith(",") && !poi.trim().endsWith(",")){
//            String part_1 = poi.split(",",2)[0].trim();
//            String part_2 = poi.split(",",2)[1].trim();
//            if (part_1.contains(part_2)){
//                traceMsg.addErrorCode("VN CHANGE POI");
//                traceMsg.addEvent("VN CHANGE POI","old poi : " + poi + " new poi " + part_1);
//                poi = part_1;
//            }else if (part_2.contains(part_1)){
//                traceMsg.addErrorCode("VN  CHANGE POI");
//                traceMsg.addEvent("VN  CHANGE POI","old poi : " + poi + " new poi " + part_2);
//                poi = part_2;
//            }
//        }

        poi = ProcessPoi.processPoi(poi);
        // 将poi处理成标准格式
        result.getPoi_info().getName_info().getName().put(lang_code, poi);
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(result);
        // 生成Formatted_address和Partial_formatted_address
        result.getAddress_info().getFormatted_address().put(lang_code,addresses.f0);
        result.getAddress_info().getPartial_formatted_address().put(lang_code,addresses.f1);
    }

    private PPSchema processWaze(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsed_field = getParsedField(address_component);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));

        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));

        setAddressInfo(pp,address_component,parsed_field);



        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }

    private PPSchema processRisk(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsed_field = getParsedField(address_component);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.getOrDefault("latitude","0.0")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.getOrDefault("longitude","0.0")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));

        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));

        setAddressInfo(pp,address_component,parsed_field);

        pp.getExtra_info().put("raw_address",address_component.getOrDefault("original_raw_address",""));

        // 原始状态信息透传
        pp.getExtra_info().put("status",address_component.get("status"));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);


        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;


    }

    private PPSchema processGoogleCrawler(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsed_field = getParsedField(address_component);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("postal_code", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));

        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));

        setAddressInfo(pp,address_component,parsed_field);



        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
//        if ("".equals(pp.getPoiName(lang_code))  // poi 切不出
//                && StringUtils.isNotBlank(address_component.get("category")) //品类不为空
//                && !address_component.get("category").equals("Công trình xây dựng")// 品类词不为 Edifício
//                && !address_component.get("category").equals("CEP")// 品类词不为CEP
//                && !address_component.get("category").equals("Nhà hàng")//公交车站
//                && !address_component.get("category").equals("Chung cư") //社区中心
//                && !address_component.get("category").equals("Nút giao") //路口
//                && StringUtils.isNotBlank(address_component.get("poi_name")) //原始数据包含poi
//        ){
//            String ori_poi = address_component.get("poi_name").toLowerCase().replaceAll("[\\s\\-.,()&:]", "");
//            String fmt = pp.getFormattedAddress(lang_code).toLowerCase().replaceAll("[\\s\\-.,()&:]", "");
//            if (StringUtils.isNotBlank(fmt) && fmt.contains(ori_poi)){
//                traceMsg.addErrorCode("VN FMT CONTAINS POI");
//                traceMsg.addEvent("msg","fmt = " + pp.getFormattedAddress(lang_code) + " poi = " + address_component.get("poi_name"));
//            }else{
//                pp.getPoi_info().getName_info().getName().put(lang_code, CommonUtil.capitalizeVietnamese(address_component.get("poi_name")));
//                addresses = GenerateFmt.generateFmt(pp);
//                pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
//                pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
//                traceMsg.addErrorCode("ADD ORI POI");
//                traceMsg.addEvent("msg","fmt = " + pp.getFormattedAddress(lang_code) + " poi = " + address_component.get("poi_name"));
//            }
//        }
        return pp;
    }

    private PPSchema processParentChild(Map<String, String> address_component, TraceMsg traceMsg) {
        String is_from_poi_platform = address_component.getOrDefault("is_from_poi_platform", "");
        if (is_from_poi_platform.equalsIgnoreCase("true")) {
            traceMsg.addEvent("parentwithchild_from_poi_platform", "true");
            PPSchema pp = FillPPSchemaID.processParentChildForPoiPlatform2(country, address_component, traceMsg);
//            traceMsg.addEvent("pp_from_poi_platform_pc", GsonUtil.BeanToJson(pp));
            return pp;
        }
        
        PPSchema pp = new PPSchema();

        Map<String, String> parsed_field = getParsedField(address_component);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));

        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.get("original_poi_name"));

        setAddressInfo(pp,address_component,parsed_field);

        pp.getExtra_info().put("raw_address",address_component.getOrDefault("original_raw_address",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        // 父子关系保留使用
        pp.getExtra_info().put("poiid",address_component.get("poiid"));
        pp.getExtra_info().put("cls_id", address_component.get("original_cls_id"));
        pp.getExtra_info().put("node_tp", address_component.get("original_node_tp"));
        pp.getExtra_info().put("data_tp", address_component.get("original_data_tp"));
        // 仅子节点带有child_name
        if (address_component.get("original_node_tp").equals("child")){
            pp.getExtra_info().put("child_name",address_component.get("original_child_name"));
        }

        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;
    }

    private PPSchema processGrabCrawler(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsed_field = getParsedField(address_component);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getExtra_info().put("polygon", address_component.getOrDefault("polygon", ""));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));

        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));

        setAddressInfo(pp,address_component,parsed_field);

        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
        return pp;
    }

    private PPSchema processInterpolation(Map<String, String> address_component, TraceMsg traceMsg) {
        String pp_json = address_component.get("pp_json");
        PPSchema pp = GsonUtil.GsonToBean(pp_json, PPSchema.class);
        pp.getDebug_info().getTrace_id().clear();
        pp.getExtra_info().put("interpolation_id",pp.getPp_id());

        // 原始信息透传
        address_component.put("original_admin_division_1_ods",pp.getAdmin1());
        address_component.put("original_admin_division_2_ods",pp.getAdmin2());
        address_component.put("original_admin_division_3_ods",pp.getAdmin3());
        address_component.put("original_raw_address",pp.getRawAddress());

        return pp;
    }

    private PPSchema processInterpolation2(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));


        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        setAddressInfo(pp,address_component,parsedField);

        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }

    private PPSchema processUL(Map<String, String> address_components, TraceMsg traceMsg) {
        return processSPX(address_components,traceMsg);
    }
    private Map<String,String> getParsedField(Map<String, String> address_component){

        Map<String,String> result = new HashMap<>();
        result.put("poi_name",address_component.getOrDefault("place_name_parsed",""));

        result.put("street",address_component.getOrDefault("street_parsed",""));
        result.put("street_name",address_component.getOrDefault("street_name_parsed",""));
        result.put("street_number",address_component.getOrDefault("street_number_parsed",""));
        result.put("alley",address_component.getOrDefault("alley_parsed",""));

        result.put("neighborhood",address_component.getOrDefault("neighborhood_parsed",""));
        result.put("group",address_component.getOrDefault("group_parsed",""));
        result.put("lot",address_component.getOrDefault("lot_parsed",""));
        result.put("block",address_component.getOrDefault("block_parsed",""));

        result.put("building_number",address_component.getOrDefault("building_number_parsed",""));
        result.put("house_number",address_component.getOrDefault("house_number_parsed",""));
        result.put("room_number",address_component.getOrDefault("room_no_parsed",""));
        result.put("floor_number",address_component.getOrDefault("floor_parsed",""));

        return result;
    }

    private void setCommonInfo(PPSchema pp, InputMessage inputMessage,TraceMsg traceMsg,Map<String, String> address_component) {
        if (inputMessage.getSource().equals(ParentChild)){
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry(),inputMessage.getSource()));
        } else if (inputMessage.getSource().equals(Risk)){
            pp.getAdmin_info().getAdmin_division().setRegion(Region.VN_RISK);
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry(),address_component.get("unique_id")));
        } else if (PoiPlatform.equals(inputMessage.getSource())){
            pp.getExtra_info().put("poi_platform_trace_id",traceMsg.trace_id);
            pp.getExtra_info().put("poi_platform_task_id",address_component.getOrDefault("task_id",""));
            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (!"".equals(ods.getPp_id())) {
                // 有ods_id，直接赋值给Pp_id
                pp.setPp_id(ods.getPp_id());
            } else {
                pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry()));
                // 无ods_id，使用生成器生成一个Pp_id
            }
            if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                    || PoiPlatformOperationUndelete.equals(ods.getType())) {
                // 对poi的delete、undelete, set source , 直接退出
                pp.getCommon_info().setSource_name(inputMessage.getSource());
                return;
            }
        }
        else pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry()));
        traceMsg.pp_id = pp.getPp_id();
        pp.set_deleted(false);
        pp.setPlace_type(StringUtils.isNotBlank(pp.getPoiName(lang_code))? 0 : 1);
        // VN将foody_no_aggregate与foody兜底对齐
        String source;
        if (inputMessage.getSource().equals(FoodyNoAggregate)){
            source = Foody;
        }
        else source = inputMessage.getSource();
        pp.getLocation_info().getCenter().setConfidence(vn_confidence.get(source));
        // pipeline 3.0-VN内部源增量数据修改坐标 https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
        // 判断是否为需要特殊处理的数据
        if (SpxDriver.equals(source) || User.equals(source) || FoodyAggregate.equals(source) || FoodyNoAggregate.equals(source)){
            // 判断是否为需要更换置信度的数据
            if (!address_component.getOrDefault("is_deleted", "-1").equals("-1")){
                try {
                    pp.getLocation_info().getCenter().setConfidence(Integer.valueOf(address_component.getOrDefault("loc_confidence", "-1")));
                } catch (NumberFormatException e) {
                    // 更换为默认值
                    pp.getLocation_info().getCenter().setConfidence(vn_confidence.get(source));
                    traceMsg.addEvent("loc_confidence modify error", address_component.getOrDefault("loc_confidence", "-1"));
                }
                traceMsg.addEvent("loc_confidence modify success", address_component.getOrDefault("loc_confidence", "-1"));
            }
        }
        pp.getCommon_info().setSource_name(source);
        pp.getCommon_info().setConfidence(pp.getLocation_info().getCenter().getConfidence());
        pp.getCommon_info().setSource_version(inputMessage.getDebugInfo().getVersion());
        pp.getCommon_info().setCopyright(true);
        pp.getExtra_info().put("ods_id", inputMessage.getOds_id());
        pp.getExtra_info().put("ner_result_json",address_component.getOrDefault("ner_result_json",""));
        address_component.entrySet().stream()
                .filter( e -> e.getKey().endsWith("_other"))
                .forEach( e -> pp.getAddress_info().getAddress_component().getOthers().put(e.getKey(),e.getValue()));
        pp.getDebug_info().setVersion(inputMessage.getDebugInfo().getVersion());
        pp.getDebug_info().setCtime(System.currentTimeMillis());
        pp.getDebug_info().setMtime(System.currentTimeMillis());
        pp.getDebug_info().getTrace_id().add(inputMessage.getDebugInfo().getTrace_id());
        pp.getDebug_info().setMessage_type(inputMessage.getMessageType());
        // 增加原始数据信息-无值的透传空字符串
        pp.getExtra_info().put("admin_division_1",address_component.getOrDefault("original_admin_division_1_ods",""));
        pp.getExtra_info().put("admin_division_2",address_component.getOrDefault("original_admin_division_2_ods",""));
        pp.getExtra_info().put("admin_division_3",address_component.getOrDefault("original_admin_division_3_ods",""));
        pp.getExtra_info().put("admin_division_4",address_component.getOrDefault("original_admin_division_4_ods",""));
        pp.getExtra_info().put("raw_address",address_component.getOrDefault("original_raw_address",""));
        
        // 从address_component读取data_type并放到extra_info中
        String dataType = address_component.getOrDefault("data_type", "");
        pp.getExtra_info().put("data_type", dataType);
    }

    private void setAddressInfo(PPSchema pp,Map<String,String> address_component,Map<String,String> parsed_field){
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsed_field.get("neighborhood"),
                            lang_code,
                            "",
                            "neighborhood"
                    ));
                }}
        );

        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsed_field.get("group"),
                            lang_code,
                            "",
                            "group"
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsed_field.get("lot"),
                            lang_code,
                            "",
                            "lot"
                    ));
                }}
        );

        pp.getAddress_info().getAddress_component().getArea_info().put("area_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsed_field.get("block"),
                            lang_code,
                            "",
                            "block"
                    ));
                }}
        );

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsed_field.get("street_name"),
                            lang_code,
                            parsed_field.get("street_number"),
                            "street",
                            parsed_field.get("street")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsed_field.get("alley"),
                            lang_code,
                            "",
                            "alley",
                            parsed_field.get("alley")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(parsed_field.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsed_field.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsed_field.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsed_field.get("building_number"));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));
    }
    private PPSchema processGoogle(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsed_field = getParsedField(address_component);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("postal_code", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));

        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));

        setAddressInfo(pp,address_component,parsed_field);

        String route = address_component.get("route");

        String area_1 = pp.getArea("area_1", lang_code);
        String area_2 = pp.getArea("area_2", lang_code);
        String street_2 = pp.getStreetValue("street_2",lang_code);
        String area_4 = pp.getArea("area_4",lang_code);
        String poi = pp.getPoiName(lang_code);
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
        String partialFormattedAddress = pp.getPartialFormattedAddress(lang_code);
        if(StringUtils.isNotBlank(address_component.get("route")) &&
                !CommonUtil.containsIgnoreCaseAndWhitespaceAndDiacritics(route,area_1) &&
                !CommonUtil.containsIgnoreCaseAndWhitespaceAndDiacritics(route,area_2) &&
                !CommonUtil.containsIgnoreCaseAndWhitespaceAndDiacritics(partialFormattedAddress,route)
        ){
            if(CommonUtil.containsIgnoreCaseAndWhitespaceAndDiacritics(route,area_4)){
                pp.getAddress_info().getAddress_component().getArea_info().put("area_4",
                        new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                            put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                                    "",
                                    lang_code,
                                    "",
                                    "block"
                            ));
                        }}
                );
                traceMsg.addErrorCode("VN Google route equal");
                traceMsg.addEvent("VN Google route equal","remove area_4");
            }

            if (CommonUtil.containsIgnoreCaseAndWhitespaceAndDiacritics(route,street_2)){
                pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                        new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                            put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                                    "",
                                    lang_code,
                                    "",
                                    "alley",
                                    ""
                            ));
                        }}
                );
                traceMsg.addErrorCode("VN Google route equal");
                traceMsg.addEvent("VN Google route equal","remove street_2");
            }

            if(CommonUtil.containsIgnoreCaseAndWhitespaceAndDiacritics(route,poi)){
                pp.getPoi_info().getName_info().getName().put(lang_code,"");
                traceMsg.addErrorCode("VN Google route equal");
                traceMsg.addEvent("VN Google route equal","remove poi");
            }

            pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                    new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                        put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                                address_component.get("route"),
                                lang_code,
                                "",
                                "street",
                                address_component.get("route")
                        ));
                    }}
            );
        }
        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);


        return pp;
    }
    private PPSchema processSPX(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode").equals("666666")? "": address_component.get("zipcode"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));


        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        setAddressInfo(pp,address_component,parsedField);

        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        // pipeline 3.0-VN内部源增量数据修改坐标 https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
        // 判断是否为需要特殊处理的数据
        if (! address_component.getOrDefault("is_deleted", "-1").equals("-1")){
            // 如果需要修改坐标，则在extra_info中添加raw_latitude和raw_longitude
            pp.getExtra_info().put("raw_latitude", address_component.getOrDefault("raw_latitude", "0.0"));
            pp.getExtra_info().put("raw_longitude", address_component.getOrDefault("raw_longitude", "0.0"));
            // 如果是需要过滤的数据, 则在extra_info中添加deleted_reason
            if (address_component.getOrDefault("is_deleted", "-1").equals("1")){
                pp.getExtra_info().put("deleted_reason", address_component.getOrDefault("deleted_reason", ""));
            }
        }
        
        return pp;
    }
    private PPSchema processUser(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        // place_type
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("block"),lang_code,vn_area_4_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("lot"),lang_code,vn_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("alley"),lang_code,"",vn_street_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("street_name"),lang_code,parsedField.get("street_number"),vn_street_1_tag,parsedField.get("street")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("group"),lang_code,vn_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("neighborhood"),
                            lang_code,
                            vn_area_1_tag
                    ));
                }}
        );

        pp.getAdmin_info().getAdmin_division().setRegion(Region.VN);
        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode").equals("666666")? "" : address_component.get("zipcode"));

        if (address_component.containsKey("latitude")) {
            pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        } else {
            traceMsg.addEvent("LATITUDE IS NULL", GsonUtil.BeanToJson(address_component));
        }
        if (address_component.containsKey("longitude")) {
            pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        } else {
            traceMsg.addEvent("LONGITUDE IS NULL", GsonUtil.BeanToJson(address_component));
        }

        // generateFmt可以复用
        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        // pipeline 3.0-VN内部源增量数据修改坐标 https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
        // 判断是否为需要特殊处理的数据
        if (! address_component.getOrDefault("is_deleted", "-1").equals("-1")){
            // 如果需要修改坐标，则在extra_info中添加raw_latitude和raw_longitude
            pp.getExtra_info().put("raw_latitude", address_component.getOrDefault("raw_latitude", "0.0"));
            pp.getExtra_info().put("raw_longitude", address_component.getOrDefault("raw_longitude", "0.0"));
            // 如果是需要过滤的数据, 则在extra_info中添加deleted_reason
            if (address_component.getOrDefault("is_deleted", "-1").equals("1")){
                pp.getExtra_info().put("deleted_reason", address_component.getOrDefault("deleted_reason", ""));
            }
        }
        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "after processUser";
        traceMsg.addEvent(message_type, message_content);
        return pp;
    }
    private PPSchema processHere(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        pp.getCommon_info().setSource_name(Here);

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        // ad1/2/3 rgc反填
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.VN);
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("official_poi_name", ""));
        pp.setPlace_type(filterUtils.isNotNull(address_component.get("official_poi_name")) ? 0 : 1);

        // zipcode映射：vn here源不填充zipcode
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode",""));

        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setHouse_number(
                StringUtils.isBlank(address_component.get("geocoded_house_number"))
                        ?parsedField.get("house_number")
                        :address_component.get("geocoded_house_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_4",new HashMap<String,InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
            put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(parsedField.get("block"),lang_code,vn_area_4_tag));
        }});

        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",new HashMap<String,InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
            put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(parsedField.get("lot"),lang_code,vn_area_3_tag));
        }});


        // VN here 数据发现存在house_number与street_number重复的case，经pm调研实际为house_number，ner成分切错,对一致case 剔除street_number
        if (!pp.getHouseNumber().equals("") && pp.getHouseNumber().equals(parsedField.get("street_number"))){
            pp.getExtra_info().put("is_here_streetnumber_repeat","true");
            traceMsg.addEvent("house_number and street_number repeat","");
            pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",new HashMap<String,InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(parsedField.get("street_name"),lang_code,"",vn_street_1_tag,parsedField.get("street")));
            }});
        }
        else {
            pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",new HashMap<String,InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(parsedField.get("street_name"),lang_code,parsedField.get("street_number"),vn_street_1_tag,parsedField.get("street")));
            }});

        }

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",new HashMap<String,InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
            put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(parsedField.get("alley"),lang_code,"",vn_street_2_tag));
        }});

        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",new HashMap<String,InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
            put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(parsedField.get("group"),lang_code,vn_area_2_tag));
        }});

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",new HashMap<String,InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
            put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(parsedField.get("neighborhood"),lang_code,vn_area_1_tag));
        }});

        // here源中仅将orisource为API的raw_address进行填充
        if (Objects.equals(address_component.getOrDefault("heresource", ""), "API")){
            pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));
        }



        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        traceMsg.addEvent("before gen fmt/pfmt",GsonUtil.BeanToJson(pp));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);



        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;
    }
    private PPSchema processFoody(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        // ad1/2/3 rgc反填
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.VN);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);

        // area_info
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("neighborhood"),
                            lang_code,
                            vn_area_1_tag
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("group"),
                            lang_code,
                            vn_area_2_tag
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("lot"),
                            lang_code,
                            vn_area_3_tag
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getArea_info().put("area_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("block"),
                            lang_code,
                            vn_area_4_tag
                    ));
                }}
        );
        // street_info
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("street_name"),
                            lang_code,
                            parsedField.get("street_number"),
                            vn_street_1_tag,
                            parsedField.get("street")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String,InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("alley"),
                            lang_code,
                            "",
                            vn_street_2_tag
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));
        // zipcode映射：vn foody源不填充zipcode
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode",""));

        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        pp.getExtra_info().put("raw_address_after_delete_bracket",address_component.getOrDefault("raw_address_after_delete_bracket",""));

        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;
    }

    private PPSchema processFoodyNew(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("foody parseField info",GsonUtil.BeanToJson(parsedField));

        // ad1/2/3 rgc反填
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.VN);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);

        // area_info
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("neighborhood"),
                            lang_code,
                            vn_area_1_tag
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("group"),
                            lang_code,
                            vn_area_2_tag
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("lot"),
                            lang_code,
                            vn_area_3_tag
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getArea_info().put("area_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("block"),
                            lang_code,
                            vn_area_4_tag
                    ));
                }}
        );
        // street_info
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("street_name"),
                            lang_code,
                            parsedField.get("street_number"),
                            vn_street_1_tag,
                            parsedField.get("street")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String,InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("alley"),
                            lang_code,
                            "",
                            vn_street_2_tag
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));
        // zipcode映射：vn foody源不填充zipcode
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode",""));

        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        // 算法保留字段填充
        pp.getExtra_info().put("total_size", address_component.get("total_size"));
        pp.getExtra_info().put("cluster_ratio", address_component.get("cluster_ratio"));
        pp.getExtra_info().put("id", address_component.get("id"));
        pp.getExtra_info().put("raw_address_after_delete_bracket",address_component.getOrDefault("raw_address_after_delete_bracket",""));

        // pipeline 3.0-VN内部源增量数据修改坐标 https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
        // 判断是否为需要特殊处理的数据
        if (! address_component.getOrDefault("is_deleted", "-1").equals("-1")){
            // 如果需要修改坐标，则在extra_info中添加raw_latitude和raw_longitude
            pp.getExtra_info().put("raw_latitude", address_component.getOrDefault("raw_latitude", "0.0"));
            pp.getExtra_info().put("raw_longitude", address_component.getOrDefault("raw_longitude", "0.0"));
            // 如果是需要过滤的数据, 则在extra_info中添加deleted_reason
            if (address_component.getOrDefault("is_deleted", "-1").equals("1")){
                pp.getExtra_info().put("deleted_reason", address_component.getOrDefault("deleted_reason", ""));
            }
        }
        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;
    }

    private PPSchema processStat(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode", "").equals("666666")? "": address_component.getOrDefault("zipcode", ""));

        String ad1 = "", ad2 = "", ad3 = "";
        String ad1Tmp = address_component.getOrDefault("admin_division_1_ods", "");
        if (ad1Tmp.length() > 0) {
            ad1 = address_component.get("admin_division_1_ods");
            ad2 = address_component.get("admin_division_2_ods");
            ad3 = address_component.get("admin_division_3_ods");
        } else {
            ad1 = address_component.get("admin_division_1_rgc");
            ad2 = address_component.get("admin_division_2_rgc");
            ad3 = address_component.get("admin_division_3_rgc");
        }


        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(ad1);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(ad2);


        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        setAddressInfo(pp,address_component,parsedField);

        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        pp.getExtra_info().put("admin_division_1_rgc",address_component.getOrDefault("admin_division_1_rgc",""));
        pp.getExtra_info().put("admin_division_2_rgc",address_component.getOrDefault("admin_division_2_rgc",""));
        pp.getExtra_info().put("admin_division_3_rgc",address_component.getOrDefault("admin_division_3_rgc",""));
        pp.getExtra_info().put("admin_division_4_rgc",address_component.getOrDefault("admin_division_4_rgc",""));

        return pp;
    }

    public class FmtAdmingMapping {
        public String admin_division_1 = "";
        public String admin_division_2 = "";
        public String admin_division_3 = "";
        public float admin_division_3_confidence = -1f;
        public float admin_division_1_confidence = -1f;
        public float admin_division_2_confidence = -1f;
    }

    //    doc: https://confluence.shopee.io/pages/viewpage.action?pageId=2362623604 for vn
    // vn 已切换到2级官方admin，废弃该处理过程
    public static void updateAdmin(PPSchema pp, TraceMsg traceMsg) {
        // vn 风控数据无需映射
        String source = pp.getCommon_info().getSource_name();
        if (source.equals(Risk)) {
            traceMsg.addEvent("vn risk don't updateAdmin","");
            return;
        }

        pp.getExtra_info().put("admin_division_1_confidence", "" + -1.f);
        pp.getExtra_info().put("admin_division_2_confidence", "" + -1.f);
        pp.getExtra_info().put("admin_division_3_confidence", "" + -1.f);

        boolean adminUpdated = false;
        try {
            String mapping = PPHbase.readFromVNFmtAdminMappingTable(pp.getFormattedAddress(lang_code), traceMsg);
            if (mapping == null) {
                traceMsg.addEvent("fmt_admin_mapping_is_null", pp.getFormattedAddress(lang_code));
                return;
            }

            traceMsg.addEvent("fmt_admin_mapping_found", mapping);
            FmtAdmingMapping fmtAdmingMapping = GsonUtil.GsonToBean(mapping, FmtAdmingMapping.class);

            pp.getExtra_info().put("admin_division_1_confidence", "" + fmtAdmingMapping.admin_division_1_confidence);
            pp.getExtra_info().put("admin_division_2_confidence", "" + fmtAdmingMapping.admin_division_2_confidence);
            pp.getExtra_info().put("admin_division_3_confidence", "" + fmtAdmingMapping.admin_division_3_confidence);

            if (!"".equals(fmtAdmingMapping.admin_division_1)) {
                String oldValue = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
                String newValue = fmtAdmingMapping.admin_division_1;
                if (!oldValue.equals(newValue)) {
                    adminUpdated = true;
                    pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(newValue);
                    traceMsg.addEvent("fmt_admin_mapping_update_ad1", "old: " + oldValue + ", new: " + newValue);
                    pp.getExtra_info().put("fmt_admin_mapping_update_ad1", "old: " + oldValue + ", new: " + newValue);
                } else {
                    traceMsg.addEvent("fmt_admin_mapping_ad1_same", "old: " + oldValue + ", new: " + newValue);
                }
            }

            if (!"".equals(fmtAdmingMapping.admin_division_2)) {
                String oldValue = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
                String newValue = fmtAdmingMapping.admin_division_2;
                if (!oldValue.equals(newValue)) {
                    adminUpdated = true;
                    pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(newValue);
                    traceMsg.addEvent("fmt_admin_mapping_update_ad2", "old: " + oldValue + ", new: " + newValue);
                    pp.getExtra_info().put("fmt_admin_mapping_update_ad2", "old: " + oldValue + ", new: " + newValue);
                } else  {
                    traceMsg.addEvent("fmt_admin_mapping_ad2_same", "old: " + oldValue + ", new: " + newValue);
                }
            }

            if (!"".equals(fmtAdmingMapping.admin_division_3)) {
                String oldValue = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
                String newValue = fmtAdmingMapping.admin_division_3;
                if (!oldValue.equals(newValue)) {
                    adminUpdated = true;
                    pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(newValue);
                    traceMsg.addEvent("fmt_admin_mapping_update_ad3", "old: " + oldValue + ", new: " + newValue);
                    pp.getExtra_info().put("fmt_admin_mapping_update_ad3", "old: " + oldValue + ", new: " + newValue);
                } else {
                    traceMsg.addEvent("fmt_admin_mapping_ad3_same", "old: " + oldValue + ", new: " + newValue);
                }
            }
            if (adminUpdated) {
            traceMsg.addEvent("fmt_admin_mapping_happened", "");
            String oldPfmt = pp.getPartialFormattedAddress(lang_code);
            String oldFmt = pp.getFormattedAddress(lang_code);
            Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
            pp.getAddress_info().getFormatted_address().put(lang_code,addresses.f0);
            pp.getAddress_info().getPartial_formatted_address().put(lang_code,addresses.f1);
            traceMsg.addEvent("fmt_admin_mapping_update_pfmt", "old: " + oldPfmt + ", new: " + pp.getPartialFormattedAddress(lang_code));
            traceMsg.addEvent("fmt_admin_mapping_update_fmt", "old: " + oldFmt + ", new: " + pp.getFormattedAddress(lang_code));
            } else {
                traceMsg.addEvent("fmt_admin_mapping_not_happened", "");
            }
        }
        catch (Exception e) {
            traceMsg.addEvent("update_admin_exception", CommonUtil.getStackTrace(e));
        }
    }

    /**
     * 更新行政区划层级，用于新老admin映射
     * @param pp PPSchema对象
     * @param traceMsg 追踪消息对象
     */
    private void updateAdminHierarchy(PPSchema pp, Map<String, String> address_components, TraceMsg traceMsg) {
        try {
            
            // 使用现有的VNAdminHierarchyUtil.isNewData()函数判断是否为新数据
            boolean isNewData;
            String dataType = address_components.getOrDefault("data_type", "").toLowerCase(Locale.ROOT);
            isNewData = "new".equals(dataType);
            traceMsg.addEvent("data_type_from_pp_extra_info", "data_type: " + dataType);
            if (isNewData) {
                // 是新数据，标记为新数据
                pp.getExtra_info().put("admin_hierarchy_no_need_updated", "only 2 level admin, no need to update");
                traceMsg.addEvent("admin_hierarchy_no_need_updated", "only 2 level admin, no need to update");
                return;
            }
            traceMsg.addEvent("admin_hierarchy_need_update", "");

            String admin1 = pp.getAdmin1();
            String admin2 = pp.getAdmin2();
            String admin3 = pp.getAdmin3();

            // 是老数据,使用RGC获取admin信息
            
            traceMsg.addEvent("rgc_has_been_updated", "服务侧RGC已更新为新的二级polygon");
            String rgcAdmin1 = address_components.getOrDefault("admin_division_1_rgc", "");
            String rgcAdmin2 = address_components.getOrDefault("admin_division_2_rgc", "");

            if (StringUtils.isBlank(rgcAdmin1) || StringUtils.isBlank(rgcAdmin2)) {
                traceMsg.addEvent("rgc_admin_info_is_blank", "RGC获取的admin信息为空: " + rgcAdmin1 + "," + rgcAdmin2);
                return;
            }

            
            pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(rgcAdmin1);
            pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(rgcAdmin2);
            pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue("");


            pp.getExtra_info().put("admin_hierarchy_updated_by_rgc", "使用RGC更新admin: " + admin1 + ", " + admin2 + ", " + admin3 + " -> " + rgcAdmin1 + ", " + rgcAdmin2 + "(三级映射成二级)");
            traceMsg.addEvent("admin_hierarchy_update_by_rgc", "使用RGC更新admin: " + admin1 + "," + admin2 + "," + admin3 + " -> " + rgcAdmin1 + "," + rgcAdmin2 + "(三级映射成二级)");

            String oldPfmt = pp.getPartialFormattedAddress(lang_code);
            String oldFmt = pp.getFormattedAddress(lang_code);
            Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
            pp.getAddress_info().getFormatted_address().put(lang_code,addresses.f0);
            pp.getAddress_info().getPartial_formatted_address().put(lang_code,addresses.f1);
            traceMsg.addEvent("admin_3_to_2_update_pfmt", "old: " + oldPfmt + ", new: " + pp.getPartialFormattedAddress(lang_code));
            traceMsg.addEvent("admin_3_to_2_update_fmt", "old: " + oldFmt + ", new: " + pp.getFormattedAddress(lang_code));
            pp.getExtra_info().put("admin_3_to_2_update_pfmt", "old: " + oldPfmt + ", new: " + pp.getPartialFormattedAddress(lang_code));
            pp.getExtra_info().put("admin_3_to_2_update_fmt", "old: " + oldFmt + ", new: " + pp.getFormattedAddress(lang_code));
            pp.getExtra_info().put("admin_3_to_2_updated", "true");
            return;
            
        } catch (Exception e) {
            traceMsg.addEvent("admin_hierarchy_update_exception", CommonUtil.getStackTrace(e));
        }
        return;
    }

    private PPSchema processPoiPlatform(InputMessage inputMessage, Map<String, String> address_component, TraceMsg traceMsg) {
        ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
        if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                || PoiPlatformOperationUndelete.equals(ods.getType())) {
// 对poi的delete、undelete, 直接复制index的关键信息到pp
            traceMsg.addEvent("fill_pp_from_index", "for poi delete/undelete");
            String index_id = ods.getIndex_id();
            IndexSchema index = PPHbase.getIndex(index_id, inputMessage.getRegion(), traceMsg);
            String indexJson = GsonUtil.BeanToJson(index);
            PPSchema pp = GsonUtil.GsonToBean(indexJson, PPSchema.class);
            switch (ods.getType()) {
                case PoiPlatformOperationDelete:
                    if (pp.is_deleted()) {
                        traceMsg.addEvent("index_is_deleted_already", "no need to delete");
                    }
                    pp.set_deleted(true);
                    break;
                case PoiPlatformOperationUndelete:
                    if (!pp.is_deleted()) {
                        traceMsg.addEvent("index_is_not_deleted_already", "no need to undelete");
                    }
                    pp.set_deleted(false);
                    break;
            }
            return pp;
        }
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode", "").equals("666666")? "": address_component.getOrDefault("zipcode", ""));

        String ad1 = "", ad2 = "";
        ad1 = address_component.get("admin_division_1_ods");
        ad2 = address_component.get("admin_division_2_ods");

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(ad1);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(ad2);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        setAddressInfo(pp,address_component,parsedField);

        pp.getExtra_info().put("describe",address_component.getOrDefault("describe_parsed",""));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
        if (address_component.getOrDefault("use_address_as_fmt", "no").toLowerCase(Locale.ROOT).equals("yes")) {
            GenerateFmt.updatePpAddress(pp, address_component, lang_code, traceMsg);
        }
        String polygon = ods.getPolygon();
        if (!polygon.equals("")) {
            pp.getExtra_info().put("polygon", polygon);
        }
        return pp;
    }

    // 处理address std from ivy, 复用br的数据结构
    private PPSchema processStdAddressMapping(PPSchema pp, Map<String, String> address_component, TraceMsg traceMsg) {
        BrStdAddressMapping brStdAddressMapping = null;
        String std_mapping = address_component.get("std_address_mapping_value");
        if (!StringUtils.isBlank(std_mapping)) {
            try {
                brStdAddressMapping = GsonUtil.GsonToBean(std_mapping, BrStdAddressMapping.class);
            }
            catch (Exception e) {
                traceMsg.addEvent("gson_exception_std_address_mapping", CommonUtil.getStackTrace(e));
                return pp;
            }
        }
        if (brStdAddressMapping == null){
            traceMsg.addEvent("std_address_mapping_obj_null", "std_mapping: " + std_mapping);
            return pp;
        }

        String mapping_std_address = brStdAddressMapping.partial_fmt;
        if (StringUtils.isBlank(mapping_std_address)){
            traceMsg.addEvent("std_address_mapping_pfmt_is_empty", "std_mapping: " + std_mapping);
            return pp;
        }

        String old_partial_formatted_address = pp.getAddress_info().getPartial_formatted_address().get(lang_code);
        if (StringUtils.isBlank(old_partial_formatted_address)){
            traceMsg.addEvent("pp_pfmt_is_blank", "pp_pfmt: " + old_partial_formatted_address);
            return pp;
        }
        String old_formatted_address = pp.getAddress_info().getFormatted_address().get(lang_code);
        String new_formatted_address = old_formatted_address.replace(old_partial_formatted_address, mapping_std_address);

        pp.getAddress_info().getFormatted_address().put(lang_code, new_formatted_address);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, mapping_std_address);
        traceMsg.addEvent("std_address_mapping_update_fmt", "old: " + old_formatted_address + ", new: " + new_formatted_address);
        traceMsg.addEvent("std_address_mapping_update_pfmt", "old: " + old_partial_formatted_address + ", new: " + mapping_std_address);
        pp.getExtra_info().put("std_address_mapping_update_pfmt", "old: " + old_partial_formatted_address + ", new: " + mapping_std_address);
        pp.getExtra_info().put("std_address_mapping_update_fmt", "old: " + old_formatted_address + ", new: " + new_formatted_address);

        return pp;
    }

}
