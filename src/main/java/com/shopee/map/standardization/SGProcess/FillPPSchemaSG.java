package com.shopee.map.standardization.SGProcess;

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
import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2025/4/7 14:54
 */
public class FillPPSchemaSG extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, PPSchema, TraceMsg>> {

    private static final String lang_code = "en";
    private static final String country = Region.SG;
    private static final String sg_street_1_tag = "street";
    private boolean use_parsing_tool = false;
    public static final Map<String, Integer> sg_confidence = new HashMap<String, Integer>() {{
        put(PoiPlatform, 99);
        put(Google, 60);
        put(GoogleCrawler,60);
        put(User, 18);
        put(Stat,0);
        put(GrabCrawler,60);
        put(SGOfficialZipcode,98);
    }};

    public FillPPSchemaSG(boolean use_parsing_tool){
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
            result = processUser(address_components, traceMsg);
        } else if (GoogleCrawler.equals(source)){
            result = processGoogleCrawler(address_components, traceMsg);
        }else if (Stat.equals(source)) {
            result = processStat(address_components,traceMsg);
        }else if (PoiPlatform.equals(source)) {
            result = processPoiPlatform(input.f0, input.f1,input.f2);
        }else if (GrabCrawler.equals(source)) {
            result = processGrabCrawler(address_components, traceMsg);
        } else if (SGOfficialZipcode.equals(source)) {
            result = processSGOfficialZipcode(address_components, traceMsg);
        }

        setCommonInfo(result, input.f0, traceMsg, address_components);

        result = filterUnofficialSGZipcode(result, traceMsg);

        // !!!!!!!!!
        //这一定要放在最好一个步骤，在其后面添加更新fmt的步骤会导致运营平台的强制fmt功能失效
        if (PoiPlatform.equals(source)){
            if (address_components.getOrDefault("use_address_as_fmt", "no").toLowerCase(Locale.ROOT).equals("yes")) {
                GenerateFmt.updatePpAddress(result, address_components, lang_code, traceMsg);
            }
        }

        traceMsg.formatted_address = result.getFormattedAddress(lang_code);
        traceMsg.raw_address = result.getRawAddress();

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
        String source = inputMessage.getSource();
        pp.getLocation_info().getCenter().setConfidence(sg_confidence.get(source));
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
        traceMsg.addEvent("after_fillpp,pp=",GsonUtil.BeanToJson(pp));
    }

    private PPSchema processGoogle(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));

//        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
//        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));

        pp.getAdmin_info().getZipcode().add( address_component.get("postal_code"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().setRegion(address_component.get("country"));
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("street_name_parsed", ""),
                            lang_code,
                            address_component.getOrDefault("street_number_parsed", ""),
                            sg_street_1_tag,
                            address_component.getOrDefault("street_parsed","")
                    ));
                }});

        pp.getAddress_info().getAddress_component().setRoom_number(address_component.getOrDefault("room_parsed",""));
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("floor_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        //traceMsg.addEvent("after_fillpp,pp=",GsonUtil.BeanToJson(pp));
        return pp;
    }
    private PPSchema processUser(Map<String, String> address_component, TraceMsg traceMsg) {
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
                            address_component.getOrDefault("street_name_parsed", ""),
                            lang_code,
                            address_component.getOrDefault("street_number_parsed", ""),
                            sg_street_1_tag,
                            address_component.getOrDefault("street_parsed","")
                    ));
                }});

        pp.getAddress_info().getAddress_component().setRoom_number(address_component.getOrDefault("room_parsed",""));
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("floor_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        //traceMsg.addEvent("after_fillpp,pp=",GsonUtil.BeanToJson(pp));

        return pp;
    }

    private PPSchema processGoogleCrawler(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();


        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        //full_address中连续的6位数字
        pp.getAdmin_info().getZipcode().add(address_component.get("original_zipcode"));
//        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
//        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));

        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));
        pp.getPoi_info().getCategory().setValue(address_component.get("category"));

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("street_name_parsed", ""),
                            lang_code,
                            address_component.getOrDefault("street_number_parsed", ""),
                            sg_street_1_tag,
                            address_component.getOrDefault("street_parsed","")
                    ));
                }});

        pp.getAddress_info().getAddress_component().setRoom_number(address_component.getOrDefault("room_parsed",""));
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("floor_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        //traceMsg.addEvent("after_fillpp,pp=",GsonUtil.BeanToJson(pp));

        return pp;
    }

    private PPSchema processStat(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));
        pp.getAdmin_info().getZipcode().add( address_component.getOrDefault("zipcode",""));
//        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
//        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("street_name_parsed", ""),
                            lang_code,
                            address_component.getOrDefault("street_number_parsed", ""),
                            sg_street_1_tag,
                            address_component.getOrDefault("street_parsed","")
                    ));
                }});

        pp.getAddress_info().getAddress_component().setRoom_number(address_component.getOrDefault("room_parsed",""));
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("floor_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));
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
        pp.getAdmin_info().getZipcode().add( address_component.getOrDefault("zipcode_parsed",""));
//        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
//        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("street_name_parsed", ""),
                            lang_code,
                            address_component.getOrDefault("street_number_parsed", ""),
                            sg_street_1_tag,
                            address_component.getOrDefault("street_parsed","")
                    ));
                }});

        pp.getAddress_info().getAddress_component().setRoom_number(address_component.getOrDefault("room_parsed",""));
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("floor_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));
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

    private PPSchema processGrabCrawler(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        traceMsg.addEvent("PARSING_RESULT", GsonUtil.BeanToJson(address_component));
        
        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        String polygon = address_component.getOrDefault("polygon", "");
        if (StringUtils.isNotBlank(polygon)) {
            traceMsg.addEvent("polygon_info", polygon);
        }
        pp.getExtra_info().put("polygon", address_component.getOrDefault("polygon", ""));


        pp.getAdmin_info().getAdmin_division().setRegion(country);
        if(StringUtils.isNotBlank(address_component.get("zipcode")) && address_component.get("zipcode").length() == 6){
            pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));
        }
        else{
            pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode_address",""));
        } 
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));

        
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("street_name_parsed", ""),
                            lang_code,
                            address_component.getOrDefault("street_number_parsed", ""),
                            sg_street_1_tag,
                            address_component.getOrDefault("street_parsed","")
                    ));
                }});

        pp.getAddress_info().getAddress_component().setRoom_number(address_component.getOrDefault("room_parsed",""));
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("floor_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
        
        return pp;
    }


    // doc: https://confluence.shopee.io/pages/viewpage.action?pageId=2705768071
    private PPSchema processSGOfficialZipcode(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        try {
            traceMsg.addEvent("PARSING_RESULT", GsonUtil.BeanToJson(address_component));

            if (address_component.getOrDefault("is_need_distribute", "false").toLowerCase(Locale.ROOT).equals("true")) {
                pp.getExtra_info().put("is_need_distribute", "true");
                traceMsg.addEvent("is_need_distribute_true", "true");
            } else {
                pp.getExtra_info().put("is_need_distribute", "false");
                traceMsg.addEvent("is_need_distribute_false", "false");
            }
            pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
            pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

            pp.getAdmin_info().getAdmin_division().setRegion(country);
            pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));
            pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("blk_no",""));
            pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("building",""));
            pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("street", ""),
                            lang_code,
                            "",
                            sg_street_1_tag,
                            address_component.getOrDefault("street","")
                    ));
                }});


            pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
    

            Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
            String formatted_address = addresses.f0;
            String partial_formatted_address = addresses.f1;

            traceMsg.formatted_address = formatted_address;
            pp.getAddress_info().getFormatted_address().put(lang_code, formatted_address);
            pp.getAddress_info().getPartial_formatted_address().put(lang_code, partial_formatted_address);
                
            return pp;
        } catch (Exception e) {
            traceMsg.addEvent("fill_pp_exception", CommonUtil.getStackTrace(e));
            return pp;
        }
    }


    private PPSchema filterUnofficialSGZipcode(PPSchema pp, TraceMsg traceMsg) {
        String zipcode = pp.getZipcode();
        if (StringUtils.isBlank(zipcode)) {
            traceMsg.addEvent("pp_zipcode_empty", "pp zipcode is empty");
            return pp;
        }
        String s = PPHbase.readFromSGZipcodeTable(zipcode, traceMsg);
        if (StringUtils.isNotBlank(s)) {
            traceMsg.addEvent("zipcode_found_in_official_list", "zipcode: " + zipcode + ", zipcode from hbase: " + s);
            return pp;
        }
        traceMsg.addEvent("zipcode_not_found_in_official_list", "zipcode: " + zipcode + ", need to filter this zipcode");
        pp.getAdmin_info().getZipcode().clear();
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        String old_fmt = pp.getFormattedAddress(lang_code);
        String old_pfmt = pp.getPartialFormattedAddress(lang_code);
        String new_fmt = addresses.f0;
        String new_pfmt = addresses.f1;
        pp.getAddress_info().getFormatted_address().put(lang_code, new_fmt  );
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, new_pfmt);
        traceMsg.addEvent("zipcode_filtered_update_fmt_and_pfmt", "old_fmt: " + old_fmt + ", old_pfmt: " + old_pfmt + ", new_fmt: " + new_fmt + ", new_pfmt: " + new_pfmt);
        pp.getExtra_info().put("zipcode_filtered_update_fmt_and_pfmt", "old_fmt: " + old_fmt + ", old_pfmt: " + old_pfmt + ", new_fmt: " + new_fmt + ", new_pfmt: " + new_pfmt);
        return pp;
    }

}
