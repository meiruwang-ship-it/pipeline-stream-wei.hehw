package com.shopee.map.standardization.THProcess;

import com.shopee.map.filter.filterUtils;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.standardization.IDProcess.FillPPSchemaID;
import com.shopee.map.standardization.RgcUtil;
import com.shopee.map.standardization.UnivasalOperator.GenerateFmt;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;

import java.io.Serializable;
import java.util.*;

import static com.shopee.map.utils.AccessUtil.*;

public class FillPPSchemaTH extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, PPSchema, TraceMsg>> {

    /** 挖掘侧 admin3 映射表（HBase KV 等），返回 null 表示不能映射。当前为占位，始终返回 null。 */
    private ThAdmin3MappingService admin3MappingService = new ThAdmin3MappingService.NoOp();

    /** 挖掘侧 admin3 映射：给定 (ad1, ad2, 原始 ad3) 查是否映射到官方 ad3，null 表示不能映射。 */
    public interface ThAdmin3MappingService {
        String mapToOfficialAdmin3(String ad1, String ad2, String rawAd3,TraceMsg traceMsg);

        final class NoOp implements ThAdmin3MappingService, Serializable {
            private static final long serialVersionUID = 1L;
            @Override
            public String mapToOfficialAdmin3(String ad1, String ad2, String rawAd3,TraceMsg traceMsg) {
                String key = CommonUtil.sha256(ad1 + ad2 + rawAd3);
                String mappingad3 = PPHbase.readFromTHStdAddressMappingTable(key, traceMsg);
                return mappingad3;
            }
        }
    }

    private static final String lang_code = "th";
    private static final String country = "TH";
    private boolean use_parsing_tool = true;
    private final String th_area_1_tag = "village";
    private final String th_street_1_tag = "road";
    private final String th_street_2_tag = "soi";
    private final String th_street_3_tag = "yaek";
    private final String th_street_4_tag = "trok";

    public static final Map<String, Integer> th_confidence = new HashMap<String, Integer>() {{
        put(PoiPlatform, 99);
        put(Google, 60);
        put(Here, 20);
        put(User, 18);
        put(SpxDriver,15);
        put(FoodyAggregate, 62);
        put(FoodyNoAggregate, 61);
        put(Interpolation,12);
        put(UserUnsaved,10);
        put(AdminFilled,18);
        put(GoogleCrawler,60);
        put(Stat,0);
        put(Risk,0);
        put(ParentChild,78);
        put(GrabCrawler,60);
        put(Waze,60);
    }};


    public FillPPSchemaTH(boolean use_parsing_tool){
        this.use_parsing_tool = use_parsing_tool;
    }
    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, PPSchema, TraceMsg>> collector) throws Exception {

        String source = input.f0.getSource();
        PPSchema result = null;
        if (Google.equals(source)) {
            result = processGoogle(input.f1, input.f2);
        } else if (GoogleCrawler.equals(source)) {
            result = processGoogleCrawler(input.f1, input.f2);
        } else if (User.equals(source)) {
            result = processUser(input.f1, input.f2);
        } else if (TomTom.equals(source)) {
            result = processTomtom(input.f1, input.f2);
        } else if (Here.equals(source)) {
            result = processHere(input.f1, input.f2);
        } else if (DataMining.equals(source)) {
            result = processDataMining(input.f1, input.f2);
        } else if (SpxDriver.equals(source)) {
            result = processSPX(input.f1, input.f2);
        } else if (Interpolation.equals(source)){
            result = processInterpolation(input.f1,input.f2);
        } else if (FoodyAggregate.equals(source) || FoodyNoAggregate.equals(source) || UserUnsaved.equals(source)){
            result = processFoody(input.f1,input.f2);
        } else if (AdminFilled.equals(source)){
            result = processAdminFilled(input.f1,input.f2);
        } else if (Stat.equals(source)) {
            result = processStat(input.f1, input.f2);
        } else if (Risk.equals(source)) {
            result = processRisk(input.f1,input.f2);
        }else if (PoiPlatform.equals(source)) {
            result = processPoiPlatform(input.f0, input.f1,input.f2);
        } else if (ParentChild.equals(source)) {
            result = processParentChild(input.f1,input.f2);
        } else if (GrabCrawler.equals(source)) {
            result = processGrabCrawler(input.f1,input.f2);
        } else if (Waze.equals(source)) {
            result = processWaze(input.f1,input.f2);
        }
        setCommonInfo(result, input.f0,input.f2,input.f1);

        // zipcode 标准化 https://confluence.shopee.io/pages/viewpage.action?pageId=2829612857
        // 从hbase读取数据
        FillPPSchemaID.updateZipcode(result, input.f0, input.f1, input.f2, lang_code);

        // ad3 校验与补齐：https://confluence.shopee.io/pages/viewpage.action?pageId=3082604167
        updateAdmin3(result,input.f0,input.f1,input.f2);

        // !!!!!!!!!
        //这一定要放在最好一个步骤，在其后面添加更新fmt的步骤会导致运营平台的强制fmt功能失效
        Map<String, String> address_components = input.f1;
        TraceMsg traceMsg = input.f2;
        if (PoiPlatform.equals(source)){
            if (address_components.getOrDefault("use_address_as_fmt", "no").toLowerCase(Locale.ROOT).equals("yes")) {
                GenerateFmt.updatePpAddress(result, address_components, lang_code, traceMsg);
            }
        }

        input.f2.formatted_address = result.getAddress_info().getFormatted_address().get(lang_code);


        collector.collect(Tuple3.of(input.f0, result, input.f2));
    }

    private void updateAdmin3(PPSchema pp, InputMessage inputMessage, Map<String, String> addressComponents, TraceMsg traceMsg) {
        String ad1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String ad2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String ad3 = StringUtils.trimToEmpty(pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue());

        if (ad1 == null) ad1 = "";
        if (ad2 == null) ad2 = "";

        if (filterUtils.isThAdmin3Standard(ad1, ad2, ad3)) {
            traceMsg.addEvent("updateAdmin3_standard", "ad3 already standard, no modification");
            return;
        }

        if (StringUtils.isNotBlank(ad3)) {
            String mapped = admin3MappingService.mapToOfficialAdmin3(ad1, ad2, ad3,traceMsg);
            if (StringUtils.isNotBlank(mapped)) {
                pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(mapped);
                Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
                pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
                pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
                traceMsg.addEvent("updateAdmin3_corrected_by_mapping", "ad3 corrected to: " + mapped);
                return;
            }
        }

        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue("");

        double lat = pp.getLocation_info() != null && pp.getLocation_info().getCenter() != null
                ? pp.getLocation_info().getCenter().getLat() : 0.0;
        double lon = pp.getLocation_info() != null && pp.getLocation_info().getCenter() != null
                ? pp.getLocation_info().getCenter().getLon() : 0.0;
        if (lat == 0.0 && lon == 0.0) {
            traceMsg.addEvent("updateAdmin3_skip_rgc", "lat/lon invalid or zero, no RGC call");
            return;
        }

        RgcUtil.RgcOutPut rgcOutPut;
        try {
            RgcUtil.RgcInput rgcInput = new RgcUtil.RgcInput(lon, lat, Region.TH, lang_code, 4);
            rgcOutPut = RgcUtil.Rgc(rgcInput);
        } catch (Exception e) {
            traceMsg.addEvent("updateAdmin3_rgc_failed", e.toString());
            return;
        }
        if (rgcOutPut == null || rgcOutPut.hasError) {
            traceMsg.addEvent("updateAdmin3_rgc_failed", rgcOutPut != null ? rgcOutPut.getError() : "null response");
            return;
        }
        if (rgcOutPut.getDivision_info_list() == null || rgcOutPut.getDivision_info_list().size() < 4) {
            traceMsg.addEvent("updateAdmin3_rgc_failed", "division_info_list null or size < 4");
            return;
        }

        String ad1Rgc = rgcOutPut.getDivision_info_list().get(1).getDivision_name();
        String ad2Rgc = rgcOutPut.getDivision_info_list().get(2).getDivision_name();
        String ad3Rgc = rgcOutPut.getDivision_info_list().get(3).getDivision_name();
        if (ad1Rgc == null) ad1Rgc = "";
        if (ad2Rgc == null) ad2Rgc = "";

        if (!ad1.equals(ad1Rgc) || !ad2.equals(ad2Rgc)) {
            traceMsg.addEvent("updateAdmin3_rgc_ad12_mismatch",
                    "pp ad1=" + ad1 + " ad2=" + ad2 + " vs rgc ad1=" + ad1Rgc + " ad2=" + ad2Rgc);
            return;
        }
        if (StringUtils.isNotBlank(ad3Rgc)) {
            pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(ad3Rgc);
            Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
            pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
            pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
            traceMsg.addEvent("updateAdmin3_corrected_by_rgc", "ad3 set to: " + ad3Rgc);
        }
    }


    private void setCommonInfo(PPSchema pp, InputMessage inputMessage,TraceMsg traceMsg,Map<String, String> address_component) {
        String source = inputMessage.getSource();
        if (source.equals(Risk)){
            pp.getAdmin_info().getAdmin_division().setRegion(Region.TH_RISK);
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry(),address_component.get("unique_id")));

        } else if (PoiPlatform.equals(inputMessage.getSource())){
            pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);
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

        }else if (inputMessage.getSource().equals(ParentChild)){
            pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry(),inputMessage.getSource()));
        }
        else {
            pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry()));

        }
        traceMsg.pp_id = pp.getPp_id();
        pp.set_deleted(false);
        pp.setPlace_type(StringUtils.isNotBlank(pp.getPoiName(lang_code))? 0 : 1);
        pp.getLocation_info().getCenter().setConfidence(th_confidence.get(inputMessage.getSource()));
        pp.getCommon_info().setSource_name(inputMessage.getSource());
        pp.getCommon_info().setConfidence(th_confidence.get(inputMessage.getSource()));
        pp.getCommon_info().setSource_version(inputMessage.getDebugInfo().getVersion());
        pp.getCommon_info().setCopyright(true);
        pp.getExtra_info().put("ods_id", inputMessage.getOds_id());
        pp.getExtra_info().put("raw_addr_admin",pp.getRawAddress() + " " + pp.GetAdmin2() + " " + pp.GetAdmin1());
        pp.getExtra_info().put("ner_result_json",address_component.getOrDefault("ner_result_json",""));
        pp.getExtra_info().put("parsed_ner_result",address_component.getOrDefault("parsed_ner_result",""));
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

        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "final_pp_data";
        traceMsg.addEvent(message_type, message_content);
        traceMsg.formatted_address = pp.getFormattedAddress(lang_code);
        traceMsg.raw_address = pp.getRawAddress();
    }

    private Map<String,String> getParsedField(Map<String, String> address_component){

        Map<String,String> result = new HashMap<>();
        if (use_parsing_tool){
            result.put("admin_division_3",address_component.getOrDefault("admin_division_3_parsed",""));
            result.put("village_name",address_component.getOrDefault("village_name_parsed",""));
            result.put("village_number",address_component.getOrDefault("village_number_parsed",""));
            result.put("poi_name",address_component.getOrDefault("poi_name_parsed",""));
            result.put("building_number",address_component.getOrDefault("block_parsed",""));
            result.put("road_name",address_component.getOrDefault("street_level_1_name_parsed",""));
            result.put("road_number",address_component.getOrDefault("street_level_1_number_parsed",""));
            result.put("soi_name",address_component.getOrDefault("street_level_2_name_parsed",""));
            result.put("soi_number",address_component.getOrDefault("street_level_2_number_parsed",""));
            result.put("yaek",address_component.getOrDefault("street_level_2_yaek_parsed",""));;
            result.put("trok",address_component.getOrDefault("street_level_3_name_and_number_parsed",""));;
            result.put("house_number",address_component.getOrDefault("house_number_parsed",""));;
            result.put("room_number",address_component.getOrDefault("floor/unit_parsed",""));;
            result.put("floor_number",address_component.getOrDefault("floor_parsed",""));
            result.put("zipcode",address_component.getOrDefault("zipcode_parsed",""));;
        }else{
            result.put("admin_division_3",address_component.getOrDefault("subdistrict_parsed",""));
            result.put("village_name",address_component.getOrDefault("village_parsed",""));
            result.put("village_number",address_component.getOrDefault("group_parsed",""));
            result.put("poi_name",address_component.getOrDefault("place_name_parsed",""));
            result.put("building_number",address_component.getOrDefault("building_parsed",""));
            result.put("road",address_component.getOrDefault("street_parsed",""));
            result.put("road_name",address_component.getOrDefault("street_name_parsed",""));
            result.put("road_number",address_component.getOrDefault("street_number_parsed",""));
            result.put("soi",address_component.getOrDefault("alley_parsed",""));
            result.put("soi_name",address_component.getOrDefault("alley_name_parsed",""));
            result.put("soi_number",address_component.getOrDefault("alley_number_parsed",""));
            result.put("yaek",address_component.getOrDefault("intersection_parsed",""));
            result.put("trok",address_component.getOrDefault("trok_parsed",""));
            result.put("house_number",address_component.getOrDefault("house_number_parsed",""));
            result.put("room_number",address_component.getOrDefault("room_parsed",""));
            result.put("floor_number",address_component.getOrDefault("floor_parsed",""));
            result.put("zipcode",address_component.getOrDefault("zipcode_parsed",""));
        }
        return result;
    }

    private PPSchema processAdminFilled(Map<String, String> address_component, TraceMsg traceMsg) {
        String pp_json = address_component.get("pp_json");
        PPSchema pp = GsonUtil.GsonToBean(pp_json, PPSchema.class);


        pp.getAddress_info().getAlias_formatted_address().clear();
        pp.getDebug_info().getTrace_id().clear();
        pp.getPoi_info().getName_info().getAlias_name().clear();
        pp.getAddress_info().getRaw_address().clear();

        Tuple2<String, String> fmt = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code,fmt.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code,fmt.f1);
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(pp.getExtra_info().getOrDefault("raw_address",""),lang_code));
        address_component.put("ner_result_json",pp.getExtra_info().getOrDefault("ner_result_json",""));
        pp.setExtra_info(new HashMap<>());

        pp.getExtra_info().put("admin_filled_id",pp.getPp_id());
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

    private PPSchema processGoogle(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);


        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(parsedField.get("admin_division_3"));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);

//        if (address_component.containsKey("google_crawler_data")){
//            pp.getPoi_info().getName_info().getName().put(lang_code, address_component.get("poi_name"));
//        }else{
//            pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
//        }
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            "village"
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            "road",
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            "soi",
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "yaek",
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "trok",
                            parsedField.get("trok")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        pp.getAdmin_info().getAdmin_division().setRegion(country);

        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("postal_code", ""));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processSPX(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(parsedField.get("admin_division_3"));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            "village"
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            "road",
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            "soi",
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "yaek",
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "trok",
                            parsedField.get("trok")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));

        pp.getAdmin_info().getAdmin_division().setRegion(country);

        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processUser(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);

        // place_type
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);
        // poi_info
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));


        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        // th user ad3: 如果有自带的ad3就用自带的，没有的用NER切的
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(
                StringUtils.defaultIfBlank(address_component.get("admin_division_3_ods"), parsedField.get("admin_division_3"))
        );


        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            "village"
                    ));
                }}
        );

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            "road",
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            "soi",
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "yaek",
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "trok",
                            parsedField.get("trok")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode",""));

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

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);


        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "after processUser";
        traceMsg.addEvent(message_type, message_content);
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

        Map<String, String> parsedField = getParsedField(address_component);

        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.get("original_poi_name"));  // poi_name使用原始自带数据
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(parsedField.get("admin_division_3"));


        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            "village"
                    ));
                }}
        );

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            "road",
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            "soi",
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "yaek",
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "trok",
                            parsedField.get("trok")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);
        pp.getAdmin_info().getZipcode().add(parsedField.get("zipcode"));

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

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.getOrDefault("admin_division_3_rgc", ""));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("official_poi_name", ""));

        pp.getAddress_info().getFormatted_address().put(lang_code, "");
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, "");

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            "village"
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            "road",
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            "soi",
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "yaek",parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "trok",parsedField.get("trok")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("geocoded_house_number",""));
        pp.getAddress_info().getAddress_component().setRoom_number("");
        pp.getAddress_info().getAddress_component().setFloor_number("");
        pp.getAddress_info().getAddress_component().setBuilding_number("");
        pp.getAdmin_info().getAdmin_division().setRegion(country);

        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("geocoded_postal_code", ""));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;
    }
    private PPSchema processTomtom(Map<String, String> address_component, TraceMsg traceMsg) {
        return null;
    }
    private PPSchema processDataMining(Map<String, String> address_component, TraceMsg traceMsg) {
        return null;
    }
    private PPSchema processFoody(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("parsedField info", GsonUtil.BeanToJson(parsedField));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.getOrDefault("latitude", "0.0")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.getOrDefault("longitude", "0.0")));

        // ner填充结果
        // poi_name
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);
        // area
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            th_area_1_tag
                    ));
                }}
        );
        // street
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            th_street_1_tag,
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            th_street_2_tag,
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            th_street_3_tag,
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            th_street_4_tag,
                            parsedField.get("trok")
                    ));
                }}
        );
        // building_number
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        // floor_number
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        // house_number
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        // room_number
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        // zipcode
        pp.getAdmin_info().getZipcode().add(parsedField.getOrDefault("zipcode",""));
        // admin_division_3
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(parsedField.get("admin_division_3"));

        // 算法保留字段填充
        pp.getExtra_info().put("total_size", address_component.get("total_size"));
        pp.getExtra_info().put("cluster_ratio", address_component.get("cluster_ratio"));
        pp.getExtra_info().put("id", address_component.get("id"));

        // 原始数据填充
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));

        // formatted_address/partial_formatted_address填充
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;
    }

    private PPSchema processStat(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("parsedField info", GsonUtil.BeanToJson(parsedField));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.getOrDefault("latitude", "0.0")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.getOrDefault("longitude", "0.0")));

        // ner填充结果
        // poi_name
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);
        // area
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            th_area_1_tag
                    ));
                }}
        );
        // street
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            th_street_1_tag,
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            th_street_2_tag,
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            th_street_3_tag,
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            th_street_4_tag,
                            parsedField.get("trok")
                    ));
                }}
        );
        // building_number
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        // floor_number
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        // house_number
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        // room_number
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        // zipcode
        pp.getAdmin_info().getZipcode().add(parsedField.getOrDefault("zipcode",""));
        // admin_division_3
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(parsedField.get("admin_division_3"));


        // 原始数据填充
        String ad1 = "";
        String ad2 = "";
        String ad3 = "";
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
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(ad3);
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));

        // formatted_address/partial_formatted_address填充
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;
    }


    private PPSchema processRisk(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("parsedField info", GsonUtil.BeanToJson(parsedField));

        //直接填充
        pp.getAdmin_info().setZipcode(new LinkedList<String>(){{add(address_component.getOrDefault("zipcode",""));}});
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.getOrDefault("admin_division_1_ods",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.getOrDefault("admin_division_2_ods",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.getOrDefault("admin_division_3_ods",""));
        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.getOrDefault("latitude","0.0")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.getOrDefault("longitude","0.0")));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        pp.getAdmin_info().getAdmin_division().setRegion(country);

        // ner填充结果
        // poi_name
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);
        // area
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            th_area_1_tag
                    ));
                }}
        );
        // street
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            th_street_1_tag,
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            th_street_2_tag,
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            th_street_3_tag,
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            th_street_4_tag,
                            parsedField.get("trok")
                    ));
                }}
        );
        // building_number
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        // floor_number
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        // house_number
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        // room_number
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));

        // 原始状态信息透传
        pp.getExtra_info().put("status",address_component.get("status"));

        // formatted_address/partial_formatted_address填充
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;
    }
    private PPSchema processGoogleCrawler(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);


        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(parsedField.get("admin_division_3"));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);

//        if (address_component.containsKey("google_crawler_data")){
//            pp.getPoi_info().getName_info().getName().put(lang_code, address_component.get("poi_name"));
//        }else{
//            pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
//        }
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            "village"
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            "road",
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            "soi",
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "yaek",
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "trok",
                            parsedField.get("trok")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        pp.getAdmin_info().getAdmin_division().setRegion(country);

        pp.getAdmin_info().getZipcode().add(parsedField.getOrDefault("zipcode", ""));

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
        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("parsedField info", GsonUtil.BeanToJson(parsedField));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.getOrDefault("latitude", "0.0")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.getOrDefault("longitude", "0.0")));

        // ner填充结果
        // poi_name
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.setPlace_type(filterUtils.isNotNull(parsedField.get("poi_name")) ? 0 : 1);
        // area
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            th_area_1_tag
                    ));
                }}
        );
        // street
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            th_street_1_tag,
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            th_street_2_tag,
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            th_street_3_tag,
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            th_street_4_tag,
                            parsedField.get("trok")
                    ));
                }}
        );
        // building_number
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        // floor_number
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        // house_number
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        // room_number
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        // zipcode
        pp.getAdmin_info().getZipcode().add(parsedField.getOrDefault("zipcode",""));
      


        // 原始数据填充
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));

        // formatted_address/partial_formatted_address填充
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

        traceMsg.addEvent("generate_pp", GsonUtil.BeanToJson(pp));
        return pp;
    }
    private PPSchema processGrabCrawler(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);


        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getExtra_info().put("polygon", address_component.getOrDefault("polygon", ""));

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(parsedField.get("admin_division_3"));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            "village"
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            "road",
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            "soi",
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "yaek",
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "trok",
                            parsedField.get("trok")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        pp.getAdmin_info().getAdmin_division().setRegion(country);

        pp.getAdmin_info().getZipcode().add(parsedField.getOrDefault("zipcode", ""));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processWaze(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(parsedField.get("admin_division_3"));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.TH);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.get("village_name"),
                            lang_code,
                            parsedField.get("village_number"),
                            "village"
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("road_name"),
                            lang_code,
                            parsedField.get("road_number"),
                            "road",
                            parsedField.get("road")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.get("soi_name"),
                            lang_code,
                            parsedField.get("soi_number"),
                            "soi",
                            parsedField.get("soi")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "yaek",
                            parsedField.get("yaek")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_4",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            "",
                            lang_code,
                            "",
                            "trok",
                            parsedField.get("trok")
                    ));
                }}
        );
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.get("house_number"));
        pp.getAddress_info().getAddress_component().setRoom_number(parsedField.get("room_number"));
        pp.getAddress_info().getAddress_component().setFloor_number(parsedField.get("floor_number"));
        pp.getAddress_info().getAddress_component().setBuilding_number(parsedField.get("building_number"));
        pp.getAdmin_info().getAdmin_division().setRegion(country);

        pp.getAdmin_info().getZipcode().add(parsedField.getOrDefault("zipcode", ""));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }

}
