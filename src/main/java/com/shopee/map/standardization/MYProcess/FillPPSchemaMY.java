package com.shopee.map.standardization.MYProcess;

import com.shopee.map.filter.filterUtils;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.standardization.IDProcess.FillPPSchemaID;
import com.shopee.map.standardization.UnivasalOperator.GenerateFmt;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;

import java.security.SecureRandom;
import java.util.*;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import static com.shopee.map.utils.AccessUtil.*;

public class FillPPSchemaMY extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, PPSchema, TraceMsg>> {

    private static final String lang_code = "ms";
    private static final String country = Region.MY;

    private static final String my_area_1_tag = "block";
    private static final String my_street_1_tag = "jalan";
    private static final String my_street_2_tag = "lorong";


    private boolean use_parsing_tool = false;
    public static final Map<String, Integer> my_confidence = new HashMap<String, Integer>() {{
        put(PoiPlatform, 99);
        put(Google, 60);
        put(Here, 20);
        put(User, 18);
        put(SpxDriver,15);
        put(Foody,61);
        put(AdminFilled,18);
        put(FoodyAggregate, 62);
        put(FoodyNoAggregate, 61);
        put(ULFillCoordinates,66);
        put(Interpolation,12);
        put(GoogleCrawler,60);
        put(Stat,0);
        put(GrabCrawler,65);
        put(ParentChild,78);
        put(Waze,60);
    }};
    public FillPPSchemaMY(boolean use_parsing_tool){
        this.use_parsing_tool = use_parsing_tool;
    }
    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, PPSchema, TraceMsg>> collector) throws Exception {
        String source = input.f0.getSource();
        Map<String, String> address_components = input.f1;
        TraceMsg traceMsg = input.f2;
        PPSchema result = null;
        if (Google.equals(source) ) {
            result = processGoogle(address_components, traceMsg);
        }else if (GoogleCrawler.equals(source)){
            result = processGoogleCrawler(address_components, traceMsg);
        }
        else if (User.equals(source)) {
            result = processUser(address_components, traceMsg);
        }else if (Here.equals(source)) {
            result = processHere(address_components, traceMsg);
        }else if (SpxDriver.equals(source)){
            result = processSPX(address_components, traceMsg);
        } else if (Foody.equals(source)) {
            result = processFoody(address_components,traceMsg);
        } else if (AdminFilled.equals(source)) {
            result = processAdminFilled(address_components,traceMsg);
        } else if (FoodyAggregate.equals(source) || FoodyNoAggregate.equals(source)) {
            result = processFoodyNew(address_components,traceMsg);
        } else if (Interpolation.equals(source)) {
            result = processInterpolation(address_components,traceMsg);
        } else if (ULFillCoordinates.equals(source)){
            result = processUlFillCoordinates(address_components,traceMsg);
        } else if (Stat.equals(source)) {
            result = processStat(address_components, traceMsg);
        } else if (GrabCrawler.equals(source)){
            result = processGrabCrawler(address_components,traceMsg);
        } else if (Waze.equals(source)) {
            result = processWaze(address_components, traceMsg);
        }
        else if (PoiPlatform.equals(source)) {
            result = processPoiPlatform(input.f0, input.f1,input.f2);
        }else if(ParentChild.equals(source)){
            result = processParentChild(input.f1,input.f2);
        }

        try {
            traceMsg.raw_address = result.getRawAddress();
            //        ad4 mapping here from vincent from json file
            String pp_ad1 = result.GetAdmin1();
            String pp_ad2 = result.GetAdmin2();
            String pp_ad3 = result.GetAdmin3();
            String pp_ad4 = result.GetAdmin4();
            String pp_ad5 = result.GetAdmin5();
            String msg = "pp_ad1: " + pp_ad1 + ", pp_ad2: " + pp_ad2 + ", pp_ad3: " + pp_ad3;
            msg = msg + ", pp_ad4: " + pp_ad4 + ", pp_ad5: " + pp_ad5;

            // 修改pp的某个字段的时候，需要考虑是否影响到了fmt等组合成分
            if (filterUtils.isNotNull(pp_ad5)) {
                // pp ad5 has value
                if (!filterUtils.my_official_ad4.containsKey(pp_ad5.toLowerCase(Locale.ROOT))) {
                    // ad5 not in official, so 不再放入ad4
                    traceMsg.addEvent("ad5_from_pp_not_official", "ad5 value: " + pp_ad5);
                    String k = (pp_ad1 + "_" + pp_ad2 + "_" + pp_ad3 + "_" + pp_ad5).toLowerCase(Locale.ROOT);
                    msg = msg + ", generate_key: " + k;
                    if (filterUtils.my_admin4_mapping.containsKey(k)) {
                        // found ad5 mapping
                        String mapped_ad5 = filterUtils.my_admin4_mapping.get(k);
                        msg = msg + ", mapped_ad5 found: " + mapped_ad5;
                        traceMsg.addEvent("my_ad5_mapped_found", msg);
                        String mapped_ad5_new = CommonUtil.capitalizeVietnamese(mapped_ad5);
                        result.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(mapped_ad5_new);
                        traceMsg.addEvent("update_pp_ad5", "old ad5: " + pp_ad5 + ", new ad5: " + result.GetAdmin5());
                    }else {
                        // not found ad5 mapping, delete ad5
                        msg = msg + ", mapped_ad5 not found";
                        traceMsg.addEvent("my_ad5_mapped_not_found", msg);
                        result.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue("");
                    }
                } else {
                    // pp ad5 is official ad4，清空ad5。 如果ad4 为空，赋给ad4
                    traceMsg.addEvent("ad5_from_pp_is_official_lowercase", pp_ad5);
                    result.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue("");
                    if (filterUtils.isNull(pp_ad4)) {
                        traceMsg.addEvent("ad4_from_pp_is_null", "set ad4 from ad5: " + pp_ad5);
                        result.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(pp_ad5);
                    } else {
                        traceMsg.addEvent("ad4_from_pp_is_not_null", "not set ad4 from ad5: " + pp_ad5);
                    }

                }
            } else {
                traceMsg.addEvent("pp_ad5_is_nul", "value:  " + pp_ad5);
            }
        } catch (Exception e) {
            traceMsg.addEvent("ad4_mapping_exception", CommonUtil.getStackTrace(e));
        }
        setCommonInfo(result, input.f0, traceMsg, address_components);

        // !!!!!!!!!
        //这一定要放在最好一个步骤，在其后面添加更新fmt的步骤会导致运营平台的强制fmt功能失效
        if (PoiPlatform.equals(source)){
            if (address_components.getOrDefault("use_address_as_fmt", "no").toLowerCase(Locale.ROOT).equals("yes")) {
                GenerateFmt.updatePpAddress(result, address_components, lang_code, traceMsg);
            }
        }

        collector.collect(Tuple3.of(input.f0, result, traceMsg));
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
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue("");
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.get("original_poi_name"));  // poi_name使用原始自带数据

        setAddressInfo(pp,address_component,parsed_field);
        pp.getAdmin_info().getZipcode().add(parsed_field.get("zipcode"));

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

        return pp;

    }


    private PPSchema processUlFillCoordinates(Map<String, String> address_components, TraceMsg traceMsg) {
        return processUser(address_components,traceMsg);
    }


    private Map<String,String> getParsedField(Map<String, String> address_component){

        Map<String,String> result = new HashMap<>();
        result.put("poi_name",address_component.getOrDefault("place_name_parsed",""));

        result.put("street_1",address_component.getOrDefault("jalan_parsed",""));
        result.put("street_1_name",address_component.getOrDefault("jalan_name_parsed",""));
        result.put("street_1_number",address_component.getOrDefault("jalan_number_parsed",""));

        result.put("street_2",address_component.getOrDefault("lorong_parsed",""));
        result.put("street_2_name",address_component.getOrDefault("lorong_name_parsed",""));
        result.put("street_2_number",address_component.getOrDefault("lorong_number_parsed",""));

        result.put("area_1",address_component.getOrDefault("block_parsed",""));

        result.put("zipcode",address_component.getOrDefault("zipcode_parsed",""));

        result.put("building_number",address_component.getOrDefault("building_number_parsed",""));
        result.put("house_number",address_component.getOrDefault("house_number_parsed",""));
        result.put("room_number",address_component.getOrDefault("room_no_parsed",""));
        result.put("floor_number",address_component.getOrDefault("floor_parsed",""));

        return result;
    }

    private void setCommonInfo(PPSchema pp, InputMessage inputMessage,TraceMsg traceMsg,Map<String, String> address_component) {
        if (PoiPlatform.equals(inputMessage.getSource())){
            pp.getExtra_info().put("poi_platform_trace_id",traceMsg.trace_id);
            pp.getExtra_info().put("poi_platform_task_id",address_component.getOrDefault("task_id",""));

            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (!"".equals(ods.getPp_id())) {
                pp.setPp_id(ods.getPp_id());
            } else {
                pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry()));
            }
            if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                    || PoiPlatformOperationUndelete.equals(ods.getType())) {
// 对poi的delete、undelete, set source , 直接退出
                pp.getCommon_info().setSource_name(inputMessage.getSource());
                return;
            }

        } else if (inputMessage.getSource().equals(ParentChild)){
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry(),inputMessage.getSource()));}
        else {
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry()));
        }
        traceMsg.pp_id = pp.getPp_id();
        pp.set_deleted(false);
        pp.setPlace_type(StringUtils.isNotBlank(pp.getPoiName(lang_code))? 0 : 1);

        pp.getAdmin_info().getAdmin_division().setRegion(Region.MY);
        pp.getCommon_info().setSource_name(inputMessage.getSource());
        pp.getCommon_info().setSource_version(inputMessage.getDebugInfo().getVersion());
        pp.getCommon_info().setCopyright(true);
        pp.getExtra_info().put("ods_id", inputMessage.getOds_id());


        if(!inputMessage.getSource().equals(Generate)){
            pp.getExtra_info().put("ner_result_json",address_component.getOrDefault("ner_result_json",""));
            pp.getLocation_info().getCenter().setConfidence(my_confidence.get(inputMessage.getSource()));
            pp.getCommon_info().setConfidence(pp.getLocation_info().getCenter().getConfidence());
        }

        address_component.entrySet().stream()
                .filter( e -> e.getKey().endsWith("_other"))
                .forEach( e -> pp.getAddress_info().getAddress_component().getOthers().put(e.getKey(),e.getValue()));

        pp.getDebug_info().setVersion(inputMessage.getDebugInfo().getVersion());
        pp.getDebug_info().setCtime(System.currentTimeMillis());
        pp.getDebug_info().setMtime(System.currentTimeMillis());
        pp.getDebug_info().getTrace_id().add(inputMessage.getDebugInfo().getTrace_id());
        pp.getDebug_info().setMessage_type(inputMessage.getMessageType());

        // 增加原始数据信息
        pp.getExtra_info().put("admin_division_1",address_component.getOrDefault("original_admin_division_1_ods",""));
        pp.getExtra_info().put("admin_division_2",address_component.getOrDefault("original_admin_division_2_ods",""));
        pp.getExtra_info().put("admin_division_3",address_component.getOrDefault("original_admin_division_3_ods",""));
        pp.getExtra_info().put("admin_division_4",address_component.getOrDefault("original_admin_division_4_ods",""));
        pp.getExtra_info().put("raw_address",address_component.getOrDefault("original_raw_address",""));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "final_pp_data";
        traceMsg.addEvent(message_type, message_content);
        traceMsg.formatted_address = pp.getFormattedAddress(lang_code);
        traceMsg.raw_address = pp.getRawAddress();
    }

    private void setAddressInfo(PPSchema pp,Map<String,String> address_component,Map<String,String> parsed_field){
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsed_field.get("area_1"),
                            lang_code,
                            "",
                            my_area_1_tag
                    ));
                }}
        );


        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(parsed_field.get("street_1_name"),
                            lang_code,
                            parsed_field.get("street_1_number"),
                            my_street_1_tag,
                            parsed_field.get("street_1")));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsed_field.get("street_2_name"),
                            lang_code,
                            parsed_field.get("street_2_number"),
                            my_street_2_tag,
                            parsed_field.get("street_2")
                    ));
                }}
        );

        pp.getAddress_info().getAddress_component().setHouse_number(parsed_field.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsed_field.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsed_field.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsed_field.get("building_number"));

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));
    }


    private PPSchema processGrabCrawler(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsed_field = getParsedField(address_component);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));

        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));


        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getExtra_info().put("polygon", address_component.getOrDefault("polygon", ""));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(StringUtils.isNotBlank(address_component.get("zipcode"))?address_component.get("zipcode"):parsed_field.get("zipcode"));

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue("");
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsed_field.get("area_1"),
                            lang_code,
                            "",
                            my_area_1_tag
                    ));
                }}
        );


        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(parsed_field.get("street_1_name"),
                            lang_code,
                            parsed_field.get("street_1_number"),
                            my_street_1_tag,
                            parsed_field.get("street_1")));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsed_field.get("street_2_name"),
                            lang_code,
                            parsed_field.get("street_2_number"),
                            my_street_2_tag,
                            parsed_field.get("street_2")
                    ));
                }}
        );

        pp.getAddress_info().getAddress_component().setRoom_number(parsed_field.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsed_field.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsed_field.get("building_number"));
        pp.getAddress_info().getAddress_component().setHouse_number("");
        if(StringUtils.isNotBlank(parsed_field.getOrDefault("house_number","")))
            pp.getAddress_info().getAddress_component().setHouse_number(parsed_field.getOrDefault("house_number", ""));
        else {
            String ods_house_number = address_component.getOrDefault("house_number_ods","");
            String ods_house_number_lower = ods_house_number.toLowerCase();
            if (StringUtils.isNotBlank(ods_house_number_lower) && !StringUtils.isAlpha(ods_house_number_lower) && !CommonUtil.isPunctuationOnly(ods_house_number_lower) &&  ods_house_number_lower.length() <=5)
                pp.getAddress_info().getAddress_component().setHouse_number(ods_house_number);
        }

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.getOrDefault("original_raw_address",""),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processWaze(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsed_field = getParsedField(address_component);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));

        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));


        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(StringUtils.isNotBlank(address_component.get("zipcode"))?address_component.get("zipcode"):parsed_field.get("zipcode"));

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue("");
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsed_field.get("area_1"),
                            lang_code,
                            "",
                            my_area_1_tag
                    ));
                }}
        );


        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(parsed_field.get("street_1_name"),
                            lang_code,
                            parsed_field.get("street_1_number"),
                            my_street_1_tag,
                            parsed_field.get("street_1")));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsed_field.get("street_2_name"),
                            lang_code,
                            parsed_field.get("street_2_number"),
                            my_street_2_tag,
                            parsed_field.get("street_2")
                    ));
                }}
        );

        pp.getAddress_info().getAddress_component().setRoom_number(parsed_field.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsed_field.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsed_field.get("building_number"));
        pp.getAddress_info().getAddress_component().setHouse_number("");
        if(StringUtils.isNotBlank(parsed_field.getOrDefault("house_number","")))
            pp.getAddress_info().getAddress_component().setHouse_number(parsed_field.getOrDefault("house_number", ""));
        else {
            String ods_house_number = address_component.getOrDefault("house_number_ods","");
            String ods_house_number_lower = ods_house_number.toLowerCase();
            if (StringUtils.isNotBlank(ods_house_number_lower) && !StringUtils.isAlpha(ods_house_number_lower) && !CommonUtil.isPunctuationOnly(ods_house_number_lower) &&  ods_house_number_lower.length() <=5)
                pp.getAddress_info().getAddress_component().setHouse_number(ods_house_number);
        }

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.getOrDefault("original_raw_address",""),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }

    private PPSchema processGoogleCrawler(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsed_field = getParsedField(address_component);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));

        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));


        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue("");
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));

        setAddressInfo(pp,address_component,parsed_field);
        pp.getAdmin_info().getZipcode().add(StringUtils.isNotBlank(address_component.get("postal_code"))?address_component.get("postal_code"):parsed_field.get("zipcode"));
        //抓取源poi name 丢失 特殊处理
        if ("".equals(pp.getPoiName(lang_code))  // poi 切不出
                && StringUtils.isNotBlank(address_component.get("category")) //品类不为空
                && !address_component.get("category").equals("Bangunan") // 品类词不为 Bangunan
                && !"".equals(address_component.get("poi_name")) //原始数据包含poi
        ){
            String ori_poi = address_component.get("poi_name").toLowerCase();
            String block = pp.getArea("area_1",lang_code).toLowerCase();
            String house_number = pp.getHouseNumber().toLowerCase();
            String floor_number = pp.getFloorNumber().toLowerCase();
            String room_number = pp.getRoomNumber().toLowerCase();

            if ((StringUtils.isNotBlank(block) && ori_poi.contains(block))
                    || (StringUtils.isNotBlank(house_number) && ori_poi.contains(house_number))
                || (StringUtils.isNotBlank(floor_number) && ori_poi.contains(floor_number))
                || (StringUtils.isNotBlank(room_number) && ori_poi.contains(room_number))
            ){
                traceMsg.addErrorCode("ORI POI NOT SUITABLE");
                traceMsg.addEvent("msg","category = " + address_component.get("category") + " poi = " + address_component.get("poi_name"));
            }else{
                pp.getPoi_info().getName_info().getName().put(lang_code,CommonUtil.capitalizeVietnamese(address_component.get("poi_name")));
                traceMsg.addErrorCode("ADD ORI POI");
                traceMsg.addEvent("msg","category = " + address_component.get("category") + " poi = " + address_component.get("poi_name"));
            }
        }


        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processGoogle(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsed_field = getParsedField(address_component);

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsed_field));


//        if (address_component.containsKey("google_crawler_data"))
//            pp.getPoi_info().getName_info().getName().put(lang_code, address_component.get("poi_name"));
//        else
        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));


        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue("");
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        pp.getPoi_info().getName_info().getName().put(lang_code, parsed_field.get("poi_name"));

        setAddressInfo(pp,address_component,parsed_field);
        pp.getAdmin_info().getZipcode().add(StringUtils.isNotBlank(address_component.get("postal_code"))?address_component.get("postal_code"):parsed_field.get("zipcode"));



        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processSPX(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        // 直接填充
        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(StringUtils.isNotBlank(address_component.get("zipcode"))?address_component.get("zipcode"):parsedField.get("zipcode"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(address_component.get("admin_division_4_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));

        // ner填充
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        // place_type
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);
        setAddressInfo(pp,address_component,parsedField);

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processUser(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        // place_type
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);
        // poi_info
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(address_component.get("admin_division_4_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        setAddressInfo(pp,address_component,parsedField);

        pp.getAdmin_info().getZipcode().add(StringUtils.isNotBlank(address_component.get("zipcode"))?address_component.get("zipcode"):parsedField.get("zipcode"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));


        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "after processUser";
        traceMsg.addEvent(message_type, message_content);
        return pp;
    }
    private PPSchema processHere(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        // ad1/2/3 rgc反填
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(address_component.get("admin_division_4_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));

        pp.getAdmin_info().getAdmin_division().setRegion(Region.MY);
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("official_poi_name", ""));
        pp.setPlace_type(filterUtils.isNotNull(address_component.get("official_poi_name")) ? 0 : 1);

        // zipcode映射：vn here源不填充zipcode
        pp.getAdmin_info().getZipcode().add(StringUtils.isNotBlank(address_component.get("zipcode"))?address_component.get("zipcode"):parsedField.get("zipcode"));

        //优先使用geocoded_house_number的值，没有使用ner后的值


        setAddressInfo(pp,address_component,parsedField);
       // here源中仅将orisource为API的raw_address进行填充
        if(StringUtils.isNotBlank(address_component.get("geocoded_house_number")))
            pp.getAddress_info().getAddress_component().setHouse_number(address_component.get("geocoded_house_number"));


        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);



        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;
    }
    private PPSchema processFoody(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        //直接填充
        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));
        //todo: admin4 TBC待补
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(address_component.getOrDefault("admin_division_4_ods", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        pp.getAdmin_info().getAdmin_division().setRegion(country);

        //ner填充
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        setAddressInfo(pp,address_component,parsedField);

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);


        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;

    }

    private PPSchema processAdminFilled(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        //直接填充
        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.getOrDefault("admin_division_3_ods", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(address_component.getOrDefault("admin_division_4_ods", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        pp.getAdmin_info().getAdmin_division().setRegion(country);

        //ner填充
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        setAddressInfo(pp,address_component,parsedField);

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);


        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;

    }

    private PPSchema processFoodyNew(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));
        // place_type
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);
        // poi_info
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));
        // 待明确ad4回去方式  ad4置空  with jianpeng
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(address_component.getOrDefault("admin_division_4_ods", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        setAddressInfo(pp,address_component,parsedField);

        pp.getAdmin_info().getZipcode().add(StringUtils.isNotBlank(address_component.get("zipcode"))?address_component.get("zipcode"):parsedField.get("zipcode"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));


        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        // 算法保留字段填充
        pp.getExtra_info().put("total_size", address_component.get("total_size"));
        pp.getExtra_info().put("cluster_ratio", address_component.get("cluster_ratio"));
        pp.getExtra_info().put("id", address_component.get("id"));

        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "after processFoodyAggregate/FoodyNoAggregate";
        traceMsg.addEvent(message_type, message_content);
        return pp;
    }


    private PPSchema processInterpolation(Map<String, String> address_component, TraceMsg traceMsg) {
        String pp_json = address_component.get("pp_json");
        PPSchema pp = GsonUtil.GsonToBean(pp_json, PPSchema.class);
        pp.getDebug_info().getTrace_id().clear();
        pp.getExtra_info().put("interpolation_id",pp.getPp_id());
        // 原始id-mapping信息透传,离线已经做过处理，直接拿原始做过处理的ad1-ad4做映射
        String ad1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String ad2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String ad3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String ad4 = pp.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        String raw_address = "";
        if (pp.getAddress_info().getRaw_address().size()>0){
            raw_address = new ArrayList<>(pp.getAddress_info().getRaw_address()).get(0).getValue();
        }
        address_component.put("original_admin_division_1_ods", ad1);
        address_component.put("original_admin_division_2_ods", ad2);
        address_component.put("original_admin_division_3_ods", ad3);
        address_component.put("original_admin_division_4_ods", ad4);
        address_component.put("original_raw_address",raw_address);
        return pp;
    }

//    处理计算覆盖率的数据
    private PPSchema processStat(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(parsedField));

        // place_type
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);
        // poi_info
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getAdmin_info().getAdmin_division().setRegion(country);

        String ad1, ad2, ad3, ad4 = "";

        String ad1Tmp = address_component.getOrDefault("admin_division_1_ods", "");
        if (ad1Tmp.length() > 0) {
            ad1 = address_component.get("admin_division_1_ods");
            ad2 = address_component.get("admin_division_2_ods");
            ad3 = address_component.get("admin_division_3_ods");
            ad4 = address_component.get("admin_division_4_ods");
        } else {
            ad1 = address_component.get("admin_division_1_rgc");
            ad2 = address_component.get("admin_division_2_rgc");
            ad3 = address_component.get("admin_division_3_rgc");
            ad4 = address_component.get("admin_division_4_rgc");
        }

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(ad1);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(ad2);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(ad3);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(ad4);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        setAddressInfo(pp,address_component,parsedField);

        pp.getAdmin_info().getZipcode().add(StringUtils.isNotBlank(address_component.get("zipcode"))?address_component.get("zipcode"):parsedField.get("zipcode"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));


        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "after processUser";
        traceMsg.addEvent(message_type, message_content);
        return pp;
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

        // place_type
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);
        // poi_info
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getAdmin_info().getAdmin_division().setRegion(country);

        String ad1, ad2, ad3, ad4 = "";

        ad1 = address_component.get("admin_division_1_ods");
        ad2 = address_component.get("admin_division_2_ods");
        ad3 = address_component.get("admin_division_3_ods");
        ad4 = address_component.get("admin_division_4_ods");

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(ad1);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(ad2);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(ad3);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(ad4);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.getOrDefault("admin_division_4_parsed", ""));


        setAddressInfo(pp,address_component,parsedField);

        pp.getAdmin_info().getZipcode().add(StringUtils.isNotBlank(address_component.get("zipcode"))?address_component.get("zipcode"):parsedField.get("zipcode"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));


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

        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "after processUser";
        traceMsg.addEvent(message_type, message_content);
        return pp;
    }


}
