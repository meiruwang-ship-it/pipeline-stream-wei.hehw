package com.shopee.map.standardization.TWProcess;

import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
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

import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

import static com.shopee.map.utils.AccessUtil.*;

public class FillPPSchemaTW extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, PPSchema, TraceMsg>> {

    private static final String lang_code = "tw";
    private static final String country = Region.TW;
    private static final String tw_street_1_tag = "street";
    private static final String tw_street_2_tag = "lane";
    private static final String tw_street_3_tag = "alley";
    private static final String tw_street_4_tag = "sub_alley";
    private static final String tw_area_1_tag = "village";
    private static final String tw_area_2_tag = "neighborhood";
    private static final String tw_area_3_tag = "area";
    private boolean use_parsing_tool = false;
    public static final Map<String, Integer> tw_confidence = new HashMap<String, Integer>() {{
        put(PoiPlatform, 99);
        put(Google, 60);
        put(User, 18);
        put(SpxDriver,15);
        put(Stat,0);
    }};

////    public static final Map<String, FillPPSchemaBR.ZipcodeToLatlng> zipcode_latlng_mapping = new HashMap<>();
//    @AllArgsConstructor
//    @Getter
//    @ToString
//    static
//    class ZipcodeToLatlng{
//        String zipcode;
//        double longitude;
//        double latitude;
//        String admin1;
//        String admin2;
//    }
//    static {
//        InputStream inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("br_zipcode_lat_lng_new_20240818");
//        Scanner scanner = new Scanner(inputStream);
//        Gson gson = new Gson();
//        while (scanner.hasNextLine()) {
//            String s = scanner.nextLine();
//            ZipcodeToLatlng zipcodeToLatlng = gson.fromJson(s,ZipcodeToLatlng.class);
//            zipcode_latlng_mapping.put(zipcodeToLatlng.zipcode, zipcodeToLatlng);
//        }
//    }

    public FillPPSchemaTW(boolean use_parsing_tool){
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
        } else if (User.equals(source)) {
            result = processSPX(address_components, traceMsg);
        } else if (SpxDriver.equals(source)) {
            result = processSPX(address_components, traceMsg);
        } else if (Stat.equals(source)) {
            result = processStat(address_components,traceMsg);
        }else if (PoiPlatform.equals(source)) {
            result = processPoiPlatform(input.f0, input.f1,input.f2);
        }
        if (CommonUtil.isChineseNumeric(result.getRoomNumber())) {
            traceMsg.addEvent("tw_pp_has_chinese_room_number", result.getRoomNumber());
        } else {
            traceMsg.addEvent("tw_pp_not_has_chinese_room_number", result.getRoomNumber());
        }

        setCommonInfo(result, input.f0, traceMsg, address_components);

        // !!!!!!!!!
        //这一定要放在最好一个步骤，在其后面添加更新fmt的步骤会导致运营平台的强制fmt功能失效
        if (PoiPlatform.equals(source)){
            if (address_components.getOrDefault("use_address_as_fmt", "no").toLowerCase(Locale.ROOT).equals("yes")) {
                GenerateFmt.updatePpAddress(result, address_components, lang_code, traceMsg);
            }
        }

//        traceMsg.addEvent("final_pp_data_before_save", GsonUtil.BeanToJson(result));
        collector.collect(Tuple3.of(input.f0, result, traceMsg));
    }

    private void setCommonInfo(PPSchema pp, InputMessage inputMessage,TraceMsg traceMsg,Map<String, String> address_component) {
        if (inputMessage.getSource().equals(ParentChild)){
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry(),inputMessage.getSource()));
        }else if (PoiPlatform.equals(inputMessage.getSource())){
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

        } else pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry()));
        traceMsg.pp_id = pp.getPp_id();
        pp.set_deleted(false);
        pp.setPlace_type(StringUtils.isNotBlank(pp.getPoiName(lang_code))? 0 : 1);
        // VN将foody_no_aggregate与foody兜底对齐
        String source;
        if (inputMessage.getSource().equals(FoodyNoAggregate)){
            source = Foody;
        }
        else source = inputMessage.getSource();
        pp.getLocation_info().getCenter().setConfidence(tw_confidence.get(source));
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

        traceMsg.formatted_address = pp.getFormattedAddress(lang_code);
        traceMsg.raw_address = pp.getRawAddress();
    }

    private PPSchema processGoogle(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();


        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getZipcode().add( address_component.getOrDefault("zipcode_parsed",""));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("road_name_parsed", ""),
                            lang_code,
                            address_component.getOrDefault("road_number_parsed", ""),
                            tw_street_1_tag,
                            address_component.getOrDefault("road_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_2_tag,
                            address_component.getOrDefault("lane_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_3_tag,
                            address_component.getOrDefault("alley_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_4_tag,
                            address_component.getOrDefault("sub_alley_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("village_parsed",""),
                            lang_code,
                            tw_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("neighborhood_parsed",""),
                            lang_code,
                            tw_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("area_parsed",""),
                            lang_code,
                            tw_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().setRoom_number(address_component.getOrDefault("room_parsed",""));
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("floor_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("building_parsed",""));
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("house_number_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
        return pp;
    }
    private PPSchema processSPX(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));
        pp.getAdmin_info().getZipcode().add( address_component.getOrDefault("zipcode",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("road_name_parsed", ""),
                            lang_code,
                            address_component.getOrDefault("road_number_parsed", ""),
                            tw_street_1_tag,
                            address_component.getOrDefault("road_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_2_tag,
                            address_component.getOrDefault("lane_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_3_tag,
                            address_component.getOrDefault("alley_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_4_tag,
                            address_component.getOrDefault("sub_alley_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("village_parsed",""),
                            lang_code,
                            tw_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("neighborhood_parsed",""),
                            lang_code,
                            tw_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("area_parsed",""),
                            lang_code,
                            tw_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().setRoom_number(address_component.getOrDefault("room_parsed",""));
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("floor_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("building_parsed",""));
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("house_number_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }

    private PPSchema processStat(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));
        pp.getAdmin_info().getZipcode().add( address_component.getOrDefault("zipcode",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("road_name_parsed", ""),
                            lang_code,
                            address_component.getOrDefault("road_number_parsed", ""),
                            tw_street_1_tag,
                            address_component.getOrDefault("road_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_2_tag,
                            address_component.getOrDefault("lane_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_3_tag,
                            address_component.getOrDefault("alley_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_4_tag,
                            address_component.getOrDefault("sub_alley_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("village_parsed",""),
                            lang_code,
                            tw_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("neighborhood_parsed",""),
                            lang_code,
                            tw_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("area_parsed",""),
                            lang_code,
                            tw_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().setRoom_number(address_component.getOrDefault("room_parsed",""));
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("floor_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("building_parsed",""));
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("house_number_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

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
        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));
        pp.getAdmin_info().getZipcode().add( address_component.getOrDefault("zipcode",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("road_name_parsed", ""),
                            lang_code,
                            address_component.getOrDefault("road_number_parsed", ""),
                            tw_street_1_tag,
                            address_component.getOrDefault("road_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_2_tag,
                            address_component.getOrDefault("lane_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_3_tag,
                            address_component.getOrDefault("alley_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            tw_street_4_tag,
                            address_component.getOrDefault("sub_alley_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("village_parsed",""),
                            lang_code,
                            tw_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("neighborhood_parsed",""),
                            lang_code,
                            tw_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("area_parsed",""),
                            lang_code,
                            tw_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().setRoom_number(address_component.getOrDefault("room_parsed",""));
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("floor_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("building_parsed",""));
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("house_number_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));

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

}
