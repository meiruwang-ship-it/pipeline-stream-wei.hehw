package com.shopee.map.standardization.BRProcess;

import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.standardization.RgcUtil;
import com.shopee.map.standardization.IDProcess.FillPPSchemaID;
import com.shopee.map.standardization.UnivasalOperator.GenerateFmt;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.utils.GsonUtil;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.ToString;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;
import org.apache.kafka.common.protocol.types.Field.Str;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static com.shopee.map.utils.AccessUtil.*;

public class FillPPSchemaBR extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, PPSchema, TraceMsg>> {

    private static final String lang_code = "pt";
    private static final String country = Region. BR;
    private static final String br_street_1_tag = "street";
    private boolean use_parsing_tool = false;
    private static final double BRPolygonDistanceForAdmin2 = 0;
    public static final String BadLocation = "bad_location";

    public static final Map<String, Integer> br_confidence = new HashMap<String, Integer>() {{
        put(PoiPlatform, 99);
        put(Google, 60);
        put(GoogleCrawler,60);
        put(User, 18);
        put(SpxDriver,15);
        put(Stat,0);
        put(ULFillCoordinates,66);
        put(BrZipcodeMappingLatLng,10);
        put(BadLocation,5);
        put(Waze,60);
    }};

//    public static final Map<String, FillPPSchemaBR.ZipcodeToLatlng> zipcode_latlng_mapping = new HashMap<>();
    @AllArgsConstructor
    @Getter
    @ToString
    static
    class ZipcodeToLatlng{
        String zipcode;
        double longitude;
        double latitude;
        String admin1;
        String admin2;
    }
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

    public FillPPSchemaBR(boolean use_parsing_tool){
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
        }else if (GoogleCrawler.equals(source)){
            result = processGoogleCrawler(address_components, traceMsg);
        }
        else if (User.equals(source)) {
            result = processSPX(address_components, traceMsg);
        } else if (SpxDriver.equals(source)) {
            result = processSPX(address_components, traceMsg);
        } else if (ULFillCoordinates.equals(source)) {
            result = processSPX(address_components,traceMsg);
        } else if (Stat.equals(source)) {
            result = processStat(address_components,traceMsg);
        }else if (PoiPlatform.equals(source)) {
            result = processPoiPlatform(input.f0, input.f1,input.f2);
        }else if (Waze.equals(source)) {
            result = processWaze(address_components, traceMsg);
        }

//        filter deprecatd zipcode and update fmt pfmt
        filterZipcode(result, address_components, traceMsg);

        setCommonInfo(result, input.f0, traceMsg, address_components);

//        使用zipcode补充坐标
        addLatlngFromZipcodeMapping(result, traceMsg);

       
        

        // 降低 ad2-坐标 不一致数据的confidence， 坐标与AD2轮廓相聚超过2000m以上距离时, 降低置信度
        // https://confluence.shopee.io/pages/viewpage.action?pageId=2524185229
        checkLocation(result, traceMsg);
        

        // https://confluence.shopee.io/pages/viewpage.action?pageId=2787478969
        // 处理标准地址映射
        processStdAddressMapping(result, address_components, traceMsg);


        // 校验、补充zipcode
        // doc: https://confluence.shopee.io/pages/viewpage.action?pageId=3103500408
        FillPPSchemaID.updateZipcode(result, input.f0, address_components, traceMsg, lang_code);



        // 该函数会给zipcode加减号，后移到这里
        processZipcodeAndAd3(result);


        // !!!!!!!!!
        //这一定要放在最好一个步骤，在其后面添加更新fmt的步骤会导致运营平台的强制fmt功能失效
        if (PoiPlatform.equals(source)){
            if (address_components.getOrDefault("use_address_as_fmt", "no").toLowerCase(Locale.ROOT).equals("yes")) {
                GenerateFmt.updatePpAddress(result, address_components, lang_code, traceMsg);
            }
        }

        traceMsg.formatted_address = result.getFormattedAddress(lang_code);
        traceMsg.raw_address = result.getRawAddress();

        traceMsg.addEvent("final_pp_data_before_save", GsonUtil.BeanToJson(result));
        collector.collect(Tuple3.of(input.f0, result, traceMsg));
    }
    private PPSchema processZipcodeAndAd3(PPSchema pp){
        String zipcode = pp.getZipcode();
        if (zipcode.length() == 8 && StringUtils.isNumeric(zipcode)){
            String new_zipcode = zipcode.substring(0, 5) + "-" + zipcode.substring(5);
            pp.getAdmin_info().getZipcode().clear();
            pp.getAdmin_info().getZipcode().add(new_zipcode);

            Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
            pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
            pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        }
        String s = pp.GetAdmin3();
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(s.trim());
        return pp;
    }
    private PPSchema processStdAddressMapping(PPSchema pp, Map<String, String> address_component, TraceMsg traceMsg) {
        String source = pp.getCommon_info().getSource_name();
        if (Google.equals(source) || GoogleCrawler.equals(source)){
            return processStdAddressMappingGoogle(pp, address_component, traceMsg);
        } else if (User.equals(source) || SpxDriver.equals(source)){
            return processStdAddressMappingUser(pp, address_component, traceMsg);
        } else if (Waze.equals(source)){
            return processStdAddressMappingWaze(pp, address_component, traceMsg);
        }
        return pp;
    }

    public static PPSchema processStdAddressMappingGoogle(PPSchema pp, Map<String, String> address_component, TraceMsg traceMsg) {
    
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

        String poi_name = brStdAddressMapping.poi_name;
        if (StringUtils.isNotBlank(poi_name)){
            String old_poi_name = pp.getPoiName(lang_code);
            int old_place_type = pp.getPlace_type();
            pp.getPoi_info().getName_info().getName().put(lang_code, poi_name);
            pp.setPlace_type(0);
            traceMsg.addEvent("std_address_mapping_update_poi_name", "old poi_name: " + old_poi_name + ", new poi_name: " + poi_name);
            traceMsg.addEvent("std_address_mapping_update_place_type", "old place_type: " + old_place_type + ", new place_type: 0");
            pp.getExtra_info().put("std_address_mapping_update_poi_name", "old poi_name: " + old_poi_name + ", new poi_name: " + poi_name);
            pp.getExtra_info().put("std_address_mapping_update_place_type", "old place_type: " + old_place_type + ", new place_type: 0");
        }

        String ad3_from_mapping = brStdAddressMapping.ad3;
        String ad3_from_pp = pp.GetAdmin3();
        boolean need_keep_ad3 = false;

        if (StringUtils.isNotBlank(ad3_from_mapping) && StringUtils.isNotBlank(ad3_from_pp)){
            boolean is_ad3_from_zipcode_mapping = address_component.get("admin_division_3_parsed_from_zipcode_mapping") != null;
            if (is_ad3_from_zipcode_mapping && !ad3_from_mapping.equals(ad3_from_pp)){
                need_keep_ad3 = true;
                traceMsg.addEvent("std_address_mapping_update_ad3", "pp_ad3_from_zipcode: " + ad3_from_pp + ", ad3_from_mapping: " + ad3_from_mapping);
            }
        }

        String mapping_std_address = brStdAddressMapping.partial_fmt;
        if (StringUtils.isBlank(mapping_std_address)){
            traceMsg.addEvent("std_address_mapping_pfmt_is_empty", "std_mapping: " + std_mapping);
            return pp;
        }
        String mapping_std_address_old = mapping_std_address;
        if (need_keep_ad3){
            // 需要使用pipeline 从zipcode 映射得到的官方ad3
            traceMsg.addEvent("std_address_mapping_update_mapping_pfmt_by_zipcode_ad3", "ad3_from_mapping: " + ad3_from_mapping + ", ad3_from_pp: " + ad3_from_pp);
            mapping_std_address = mapping_std_address.replaceAll(ad3_from_mapping + "$", ad3_from_pp);
            if (containsParentheses(ad3_from_mapping)){
                traceMsg.addEvent("std_address_mapping_ad3_from_mapping_contains_parentheses", "ad3_from_mapping: " + ad3_from_mapping);
                if (mapping_std_address.endsWith(ad3_from_mapping)) {
                    traceMsg.addEvent("std_address_mapping_ad3_from_mapping_contains_parentheses_end_with_ad3", "ad3_from_mapping: " + ad3_from_mapping);
                    int ad3Len = ad3_from_mapping.length();
                    int allLen = mapping_std_address.length();
                    String tmp = mapping_std_address.substring(0, allLen-ad3Len);
                    String newPfmt = tmp + ad3_from_pp;
                    mapping_std_address = newPfmt;
                }
            }
            traceMsg.addEvent("std_address_mapping_keep_ad3_from_zipcode", "pfmt_from_mapping: " + mapping_std_address_old + ", new: " + mapping_std_address);
            pp.getExtra_info().put("std_address_mapping_keep_ad3_from_zipcode", "pfmt_from_mapping: " + mapping_std_address_old + ", new: " + mapping_std_address);
        } else {
            // pipeline 没有从zipcode 映射得到ad3， 考虑使用mapping 的ad3
            if(!ad3_from_mapping.isEmpty()){
                // 不为空，使用mapping 的ad3
                pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(ad3_from_mapping);
                traceMsg.addEvent("std_address_mapping_update_ad3", "old: " + ad3_from_pp + ", new: " + ad3_from_mapping);
                pp.getExtra_info().put("std_address_mapping_update_ad3", "old: " + ad3_from_pp + ", new: " + ad3_from_mapping);
            } else {
                // mapping 的ad3 为空, do nothing
                traceMsg.addEvent("std_address_mapping_ad3_empty", "old: " + ad3_from_pp + ", ad3_from_mapping: " + ad3_from_mapping);
            }
        }
        if ("".equals(ad3_from_mapping)){
            // 如果mapping 的ad3 为空， 但是pp 的ad3 不为空， 则需要更新mapping 的ad3
            traceMsg.addEvent("std_address_mapping_ad3_from_mapping_empty", "ad3_from_mapping: " + ad3_from_mapping + ", ad3_from_pp: " + ad3_from_pp);
            boolean is_ad3_from_zipcode_mapping = address_component.get("admin_division_3_parsed_from_zipcode_mapping") != null;
            if (is_ad3_from_zipcode_mapping && !ad3_from_pp.equals(ad3_from_mapping)){
                if (!mapping_std_address.toLowerCase().endsWith(ad3_from_pp.toLowerCase())) {
                    String newPfmt = mapping_std_address_old.trim() + ", " + ad3_from_pp;
                    mapping_std_address = newPfmt.trim();
                    traceMsg.addEvent("std_address_mapping_add_ad3_to_mapping_pfmt", "pfmt_from_mapping: " + mapping_std_address_old + ", mapping_pfmt after add ad3: " + mapping_std_address);
                }
                else {
                    traceMsg.addEvent("std_address_mapping_zipcode_mapped_ad3_already_in_mapping_pfmt", "pfmt_from_mapping: " + mapping_std_address_old + ", ad3_from_pp: " + ad3_from_pp);
                }
            }

        }
        String old_partial_formatted_address = pp.getAddress_info().getPartial_formatted_address().get(lang_code);
        if (StringUtils.isBlank(old_partial_formatted_address)){
            traceMsg.addEvent("pp_pfmt_is_blank", "pp_pfmt: " + old_partial_formatted_address);
            return pp;
        }
        String old_formatted_address = pp.getAddress_info().getFormatted_address().get(lang_code);
        String new_formatted_address = old_formatted_address.replace(old_partial_formatted_address, mapping_std_address);
        // if (containsParentheses(old_partial_formatted_address)){
        //     traceMsg.addEvent("std_address_mapping_old_formatted_address_contains_parentheses", "old: " + old_formatted_address);
        //     new_formatted_address = old_formatted_address.replace(old_partial_formatted_address, mapping_std_address);
        // }
        pp.getAddress_info().getFormatted_address().put(lang_code, new_formatted_address);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, mapping_std_address);
        traceMsg.addEvent("std_address_mapping_update_fmt", "old: " + old_formatted_address + ", new: " + new_formatted_address);
        traceMsg.addEvent("std_address_mapping_update_pfmt", "old: " + old_partial_formatted_address + ", new: " + mapping_std_address);
        pp.getExtra_info().put("std_address_mapping_update_pfmt", "old: " + old_partial_formatted_address + ", new: " + mapping_std_address);
        pp.getExtra_info().put("std_address_mapping_update_fmt", "old: " + old_formatted_address + ", new: " + new_formatted_address);

        return pp;
    }

    private PPSchema processStdAddressMappingWaze(PPSchema pp, Map<String, String> address_component, TraceMsg traceMsg) {
    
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

        // 强制使用mapping 的poi name，即使其值可能为空, 注意更新place type
        String poi_name = brStdAddressMapping.poi_name;
        String old_poi_name = pp.getPoiName(lang_code);
        int old_place_type = pp.getPlace_type();
        int new_place_type = 0;
        if (StringUtils.isNotBlank(poi_name)){
            new_place_type = 0;
        } else {
            new_place_type = 1;
        }
        pp.getPoi_info().getName_info().getName().put(lang_code, poi_name);
        pp.setPlace_type(new_place_type);
        if (old_place_type != new_place_type){
            traceMsg.addEvent("std_address_mapping_update_place_type", "old place_type: " + old_place_type + ", new place_type: " + new_place_type);
            pp.getExtra_info().put("std_address_mapping_update_place_type", "old place_type: " + old_place_type + ", new place_type: " + new_place_type);
        }

        if (!old_poi_name.equals(poi_name)){
            traceMsg.addEvent("std_address_mapping_update_poi_name", "old poi_name: " + old_poi_name + ", new poi_name: " + poi_name);
            pp.getExtra_info().put("std_address_mapping_update_poi_name", "old poi_name: " + old_poi_name + ", new poi_name: " + poi_name);
        }

        String ad3_from_mapping = brStdAddressMapping.ad3;
        String ad3_from_pp = pp.GetAdmin3();
        boolean need_keep_ad3 = false;

        if (StringUtils.isNotBlank(ad3_from_mapping) && StringUtils.isNotBlank(ad3_from_pp)){
            boolean is_ad3_from_zipcode_mapping = address_component.get("admin_division_3_parsed_from_zipcode_mapping") != null;
            if (is_ad3_from_zipcode_mapping && !ad3_from_mapping.equals(ad3_from_pp)){
                need_keep_ad3 = true;
                traceMsg.addEvent("std_address_mapping_update_ad3", "pp_ad3_from_zipcode: " + ad3_from_pp + ", ad3_from_mapping: " + ad3_from_mapping);
            }
        }

        String mapping_std_address = brStdAddressMapping.partial_fmt;
        if (StringUtils.isBlank(mapping_std_address)){
            traceMsg.addEvent("std_address_mapping_pfmt_is_empty", "std_mapping: " + std_mapping);
            return pp;
        }
        String mapping_std_address_old = mapping_std_address;
        if (need_keep_ad3){
            // 需要使用pipeline 从zipcode 映射得到的官方ad3
            traceMsg.addEvent("std_address_mapping_update_mapping_pfmt_by_zipcode_ad3", "ad3_from_mapping: " + ad3_from_mapping + ", ad3_from_pp: " + ad3_from_pp);
            mapping_std_address = mapping_std_address.replaceAll(ad3_from_mapping + "$", ad3_from_pp);
            if (containsParentheses(ad3_from_mapping)){
                traceMsg.addEvent("std_address_mapping_ad3_from_mapping_contains_parentheses", "ad3_from_mapping: " + ad3_from_mapping);
                if (mapping_std_address.endsWith(ad3_from_mapping)) {
                    traceMsg.addEvent("std_address_mapping_ad3_from_mapping_contains_parentheses_end_with_ad3", "ad3_from_mapping: " + ad3_from_mapping);
                    int ad3Len = ad3_from_mapping.length();
                    int allLen = mapping_std_address.length();
                    String tmp = mapping_std_address.substring(0, allLen-ad3Len);
                    String newPfmt = tmp + ad3_from_pp;
                    mapping_std_address = newPfmt;
                }
            }
            traceMsg.addEvent("std_address_mapping_keep_ad3_from_zipcode", "pfmt_from_mapping: " + mapping_std_address_old + ", new: " + mapping_std_address);
            pp.getExtra_info().put("std_address_mapping_keep_ad3_from_zipcode", "pfmt_from_mapping: " + mapping_std_address_old + ", new: " + mapping_std_address);
        } else {
            // pipeline 没有从zipcode 映射得到ad3， 考虑使用mapping 的ad3
            if(!ad3_from_mapping.isEmpty()){
                // 不为空，使用mapping 的ad3
                pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(ad3_from_mapping);
                traceMsg.addEvent("std_address_mapping_update_ad3", "old: " + ad3_from_pp + ", new: " + ad3_from_mapping);
                pp.getExtra_info().put("std_address_mapping_update_ad3", "old: " + ad3_from_pp + ", new: " + ad3_from_mapping);
            } else {
                // mapping 的ad3 为空, do nothing
                traceMsg.addEvent("std_address_mapping_ad3_empty", "old: " + ad3_from_pp + ", ad3_from_mapping: " + ad3_from_mapping);
            }
        }
        if ("".equals(ad3_from_mapping)){
            // 如果mapping 的ad3 为空， 但是pp 的ad3 不为空， 则需要更新mapping 的ad3
            traceMsg.addEvent("std_address_mapping_ad3_from_mapping_empty", "ad3_from_mapping: " + ad3_from_mapping + ", ad3_from_pp: " + ad3_from_pp);
            boolean is_ad3_from_zipcode_mapping = address_component.get("admin_division_3_parsed_from_zipcode_mapping") != null;
            if (is_ad3_from_zipcode_mapping && !ad3_from_pp.equals(ad3_from_mapping)){
                if (!mapping_std_address.toLowerCase().endsWith(ad3_from_pp.toLowerCase())) {
                    String newPfmt = mapping_std_address_old.trim() + ", " + ad3_from_pp;
                    mapping_std_address = newPfmt.trim();
                    traceMsg.addEvent("std_address_mapping_add_ad3_to_mapping_pfmt", "pfmt_from_mapping: " + mapping_std_address_old + ", mapping_pfmt after add ad3: " + mapping_std_address);
                }
                else {
                    traceMsg.addEvent("std_address_mapping_zipcode_mapped_ad3_already_in_mapping_pfmt", "pfmt_from_mapping: " + mapping_std_address_old + ", ad3_from_pp: " + ad3_from_pp);
                }
            }

        }
        String old_partial_formatted_address = pp.getAddress_info().getPartial_formatted_address().get(lang_code);
        if (StringUtils.isBlank(old_partial_formatted_address)){
            traceMsg.addEvent("pp_pfmt_is_blank", "pp_pfmt: " + old_partial_formatted_address);
            return pp;
        }
        String old_formatted_address = pp.getAddress_info().getFormatted_address().get(lang_code);
        String new_formatted_address = old_formatted_address.replace(old_partial_formatted_address, mapping_std_address);
        // if (containsParentheses(old_partial_formatted_address)){
        //     traceMsg.addEvent("std_address_mapping_old_formatted_address_contains_parentheses", "old: " + old_formatted_address);
        //     new_formatted_address = old_formatted_address.replace(old_partial_formatted_address, mapping_std_address);
        // }
        pp.getAddress_info().getFormatted_address().put(lang_code, new_formatted_address);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, mapping_std_address);
        traceMsg.addEvent("std_address_mapping_update_fmt", "old: " + old_formatted_address + ", new: " + new_formatted_address);
        traceMsg.addEvent("std_address_mapping_update_pfmt", "old: " + old_partial_formatted_address + ", new: " + mapping_std_address);
        pp.getExtra_info().put("std_address_mapping_update_pfmt", "old: " + old_partial_formatted_address + ", new: " + mapping_std_address);
        pp.getExtra_info().put("std_address_mapping_update_fmt", "old: " + old_formatted_address + ", new: " + new_formatted_address);

        return pp;
    }

    private PPSchema processStdAddressMappingUser(PPSchema pp, Map<String, String> address_component, TraceMsg traceMsg) {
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

        String poi_name = brStdAddressMapping.poi_name;
        if (StringUtils.isNotBlank(poi_name)){
            String old_poi_name = pp.getPoiName(lang_code);
            int old_place_type = pp.getPlace_type();
            pp.getPoi_info().getName_info().getName().put(lang_code, poi_name);
            pp.setPlace_type(0);
            traceMsg.addEvent("std_address_mapping_update_poi_name", "old poi_name: " + old_poi_name + ", new poi_name: " + poi_name);
            traceMsg.addEvent("std_address_mapping_update_place_type", "old place_type: " + old_place_type + ", new place_type: 0");
            pp.getExtra_info().put("std_address_mapping_update_poi_name", "old poi_name: " + old_poi_name + ", new poi_name: " + poi_name);
            pp.getExtra_info().put("std_address_mapping_update_place_type", "old place_type: " + old_place_type + ", new place_type: 0");
        }

        String mapping_std_address = brStdAddressMapping.partial_fmt;
        String mapping_std_address_old = mapping_std_address;

        // 处理ad3

        String ad3_from_mapping = brStdAddressMapping.ad3;
        String ad3_from_pp = pp.GetAdmin3();
        if (StringUtils.isNotBlank(ad3_from_mapping)){
            // 用pp的ad3 replace mapping的a3,  需要注意ad3_from_mapping 可能包含括号， 需要特殊处理
            mapping_std_address = mapping_std_address.replaceAll(ad3_from_mapping + "$", ad3_from_pp);
            if (containsParentheses(ad3_from_mapping)){
                traceMsg.addEvent("std_address_mapping_ad3_from_mapping_contains_parentheses", "ad3_from_mapping: " + ad3_from_mapping);
                if (mapping_std_address.endsWith(ad3_from_mapping)) {
                    traceMsg.addEvent("std_address_mapping_ad3_from_mapping_contains_parentheses_end_with_ad3", "ad3_from_mapping: " + ad3_from_mapping);
                    int ad3Len = ad3_from_mapping.length();
                    int allLen = mapping_std_address.length();
                    String tmp = mapping_std_address.substring(0, allLen-ad3Len);
                    String newPfmt = tmp + ad3_from_pp;
                    mapping_std_address = newPfmt;
                }
            }
            traceMsg.addEvent("std_address_mapping_replace_ad3_from_mapping", "pfmt_from_mapping: " + mapping_std_address_old + ", new: " + mapping_std_address);
            pp.getExtra_info().put("std_address_mapping_replace_ad3_from_mapping", "pfmt_from_mapping: " + mapping_std_address_old + ", new: " + mapping_std_address);
        } else {
            // mapping 的ad3 为空， 考虑使用pp的ad3
            if (StringUtils.isNotBlank(ad3_from_pp)){
                // 如果mapping的ad3 为空， 但是pp的ad3 不为空， 则需要更新mapping 的ad3
                mapping_std_address = mapping_std_address.trim() + ", " + ad3_from_pp;
                traceMsg.addEvent("std_address_mapping_add_ad3_to_mapping_pfmt", "pfmt_from_mapping: " + mapping_std_address_old + ", mapping_pfmt after add ad3: " + mapping_std_address);
                pp.getExtra_info().put("std_address_mapping_add_ad3_to_mapping_pfmt", "pfmt_from_mapping: " + mapping_std_address_old + ", mapping_pfmt after add ad3: " + mapping_std_address);
            }
        }

        // 处理ad3 done
        


        
        String old_partial_formatted_address = pp.getAddress_info().getPartial_formatted_address().get(lang_code);
        if (StringUtils.isBlank(old_partial_formatted_address)){
            traceMsg.addEvent("pp_pfmt_is_blank", "pp_pfmt: " + old_partial_formatted_address);
            return pp;
        }
        String old_formatted_address = pp.getAddress_info().getFormatted_address().get(lang_code);
        String new_formatted_address = old_formatted_address.replace(old_partial_formatted_address, mapping_std_address);
        // if (containsParentheses(old_partial_formatted_address)){
        //     traceMsg.addEvent("std_address_mapping_old_formatted_address_contains_parentheses", "old: " + old_formatted_address);
        //     new_formatted_address = old_formatted_address.replace(old_partial_formatted_address, mapping_std_address);
        // }
        pp.getAddress_info().getFormatted_address().put(lang_code, new_formatted_address);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, mapping_std_address);
        traceMsg.addEvent("std_address_mapping_update_fmt", "old: " + old_formatted_address + ", new: " + new_formatted_address);
        traceMsg.addEvent("std_address_mapping_update_pfmt", "old: " + old_partial_formatted_address + ", new: " + mapping_std_address);
        pp.getExtra_info().put("std_address_mapping_update_pfmt", "old: " + old_partial_formatted_address + ", new: " + mapping_std_address);
        pp.getExtra_info().put("std_address_mapping_update_fmt", "old: " + old_formatted_address + ", new: " + new_formatted_address);

        return pp;
    }

    public static boolean containsParentheses(String str) {
        // 正则表达式用于匹配小括号
        String regex = "[()]";
        // 使用 Pattern 和 Matcher 类来匹配括号
        return str.matches(".*[" + regex + "].*");
    }


    private PPSchema checkLocation(PPSchema pp, TraceMsg traceMsg) {
        // https://confluence.shopee.io/pages/viewpage.action?pageId=2524185229
        boolean distance_valid = true;
        String region = pp.getRegion();
        String ad1 = pp.getAdmin1();
        String ad2 = pp.GetAdmin2();
        double lat = pp.getLocation_info().getCenter().getLat();
        double lng = pp.getLocation_info().getCenter().getLon();
        if (Double.compare(lat, 0.0d) == 0 && Double.compare(lng, 0.0d) == 0){
            traceMsg.addEvent("location_to_ad2_polygon_distance_skip", "lat and lng is 0.0, lat: " + lat + ", lng: " + lng);
            return pp;
        }
        double distance = RgcUtil.GetDistanceToAdmin2Polygon(region, ad1, ad2, lat, lng, traceMsg, false);
        distance_valid = (distance < BRPolygonDistanceForAdmin2);
        if (distance_valid) {
            traceMsg.addEvent("location_to_ad2_polygon_distance_ok", "distance: " + distance + ", < " + BRPolygonDistanceForAdmin2);
        } else {
            traceMsg.addEvent("location_to_ad2_polygon_distance_not_ok", "distance: " + distance + ", not < " + BRPolygonDistanceForAdmin2);
            int oldConfidence = br_confidence.get(pp.getCommon_info().getSource_name());
            int newConfidence = br_confidence.get(BadLocation);
            pp.getLocation_info().getCenter().setConfidence(newConfidence);
            pp.getCommon_info().setConfidence(pp.getLocation_info().getCenter().getConfidence());
            traceMsg.addEvent("update_location_confidence_because_bad_location", "new confidence: " + newConfidence + ", old confidence: " + oldConfidence);
            pp.getExtra_info().put("update_location_confidence_because_bad_location", "distance: " + distance + ", not < " + BRPolygonDistanceForAdmin2);
        }
        return pp;
    }

    private PPSchema processGoogleCrawler(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();



        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode_parsed", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.getOrDefault("admin_division_3_parsed",""));



        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.get("street_name_parsed"),
                            lang_code,
                            "",
                            br_street_1_tag,
                            address_component.getOrDefault("street_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("unit_parsed",""));
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("house_number_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
        if (StringUtils.isNotBlank(pp.getPoiName(lang_code))){
            String raw = address_component.get("raw_address");
            String[] raw_splits = raw.split(",");
            String partial_raw = raw_splits.length >= 4 ?
                    String.join("", Arrays.copyOfRange(raw_splits,raw_splits.length - 4,raw_splits.length)) :
                    raw;
            String poi = pp.getPoiName(lang_code);
            String match_poi = poi.toLowerCase().replaceAll("[\\s\\-.,()&:]", "").replace("residencial","res").replace("alameda","al");
            String match_partial = partial_raw.toLowerCase().replaceAll("[\\s\\-.,()&:]", "");
            if (match_partial.contains(match_poi)){
                //移除ner poi
                pp.getPoi_info().getName_info().getName().put(lang_code, "");
                traceMsg.addErrorCode("REMOVE NER POI");
                traceMsg.addEvent("remove_ner_poi","raw = " + raw + " ner poi = " + poi);
                addresses = GenerateFmt.generateFmt(pp);
                pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
                pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
            }

        }

        if ("".equals(pp.getPoiName(lang_code))  // poi 切不出
                && StringUtils.isNotBlank(address_component.get("category")) //品类不为空
                && !address_component.get("category").equals("Edifício")// 品类词不为 Edifício
                && !address_component.get("category").equals("CEP")// 品类词不为CEP
                && !address_component.get("category").equals("Ponto de ônibus")//公交车站
                && !address_component.get("category").equals("Centro comunitário") //社区中心
                && StringUtils.isNotBlank(address_component.get("poi_name")) //原始数据包含poi
        ){
            String ori_poi = address_component.get("poi_name").toLowerCase().replaceAll("[\\s\\-.,()&:]", "");
            String fmt = pp.getFormattedAddress(lang_code).toLowerCase().replaceAll("[\\s\\-.,()&:]", "");
            if (StringUtils.isNotBlank(fmt) && fmt.contains(ori_poi)){
                traceMsg.addErrorCode("BR FMT CONTAINS POI");
                traceMsg.addEvent("msg","fmt = " + pp.getFormattedAddress(lang_code) + " poi = " + address_component.get("poi_name"));
            }else{
                pp.getPoi_info().getName_info().getName().put(lang_code, CommonUtil.capitalizeVietnamese(address_component.get("poi_name")));
                addresses = GenerateFmt.generateFmt(pp);
                pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
                pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
                traceMsg.addErrorCode("ADD ORI POI");
                traceMsg.addEvent("msg","fmt = " + pp.getFormattedAddress(lang_code) + " poi = " + address_component.get("poi_name"));
            }
        }


        return pp;
    }

    private void setCommonInfo(PPSchema pp, InputMessage inputMessage,TraceMsg traceMsg,Map<String, String> address_component) {
        if (inputMessage.getSource().equals(ParentChild)){
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry(),inputMessage.getSource()));
        } else if (PoiPlatform.equals(inputMessage.getSource())){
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
        pp.getLocation_info().getCenter().setConfidence(br_confidence.get(source));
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
    }

    private PPSchema processGoogle(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();


        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode_parsed", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.getOrDefault("admin_division_3_parsed",""));


        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.get("street_name_parsed"),
                            lang_code,
                            "",
                            br_street_1_tag,
                            address_component.getOrDefault("street_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("unit_parsed",""));
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("house_number_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
        if (StringUtils.isNotBlank(pp.getPoiName(lang_code))){
            String raw = address_component.get("raw_address");
            String[] raw_splits = raw.split(",");
            String partial_raw = raw_splits.length >= 4 ?
                    String.join("", Arrays.copyOfRange(raw_splits,raw_splits.length - 4,raw_splits.length)) :
                    raw;
            String poi = pp.getPoiName(lang_code);
            String match_poi = poi.toLowerCase().replaceAll("[\\s\\-.,()&:]", "").replace("residencial","res").replace("alameda","al");
            String match_partial = partial_raw.toLowerCase().replaceAll("[\\s\\-.,()&:]", "");
            if (match_partial.contains(match_poi)){
                //移除ner poi
                pp.getPoi_info().getName_info().getName().put(lang_code, "");
                traceMsg.addErrorCode("REMOVE NER POI");
                traceMsg.addEvent("remove_ner_poi","raw = " + raw + " ner poi = " + poi);
                addresses = GenerateFmt.generateFmt(pp);
                pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
                pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
            }

        }

        return pp;
    }

    private PPSchema processWaze(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.getOrDefault("zipcode_parsed", ""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.getOrDefault("admin_division_3_parsed",""));

        // BR Waze源兜底策略：检查POI名称是否包含State Of/Federal District
        String placeName = address_component.getOrDefault("place_name_parsed","");
        if (StringUtils.isNotBlank(placeName) && containsStateOrFederalDistrict(placeName)) {
            traceMsg.addEvent("br_waze_poi_name_fallback_strategy", "BR Waze源POI名称包含State Of/Federal District，跳过使用: " + placeName);
            placeName = ""; // 清空POI名称
        }
        
        pp.getPoi_info().getName_info().getName().put(lang_code, placeName);

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.get("street_name_parsed"),
                            lang_code,
                            "",
                            br_street_1_tag,
                            address_component.getOrDefault("street_parsed","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("unit_parsed",""));
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("house_number_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processSPX(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add( address_component.getOrDefault("zipcode",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));

        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.get("street_name_parsed"),
                            lang_code,
                            "",
                            br_street_1_tag,
                            address_component.get("street_parsed")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("unit_parsed",""));
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("house_number_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }

    private PPSchema processStat(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        traceMsg.addEvent("PARSING_RESULT",GsonUtil.BeanToJson(address_component));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add( address_component.getOrDefault("zipcode",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));

        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.get("street_name_parsed"),
                            lang_code,
                            "",
                            br_street_1_tag,
                            address_component.get("street_parsed")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("unit_parsed",""));
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("house_number_parsed",""));
        pp.getAddress_info().getAddress_component().setBuilding_number(address_component.getOrDefault("block_parsed",""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }

    //    filter zipcode
    public void filterZipcode(PPSchema pp, Map<String, String>address_components, TraceMsg traceMsg) {
        String zipcode = pp.getZipcode();
        if ("".equals(zipcode)) {
            traceMsg.addEvent("zipcode_is_empty", "");
            return;
        }
        String key = "br_zipcode_street_mapping_found";  // set from StandarlizeComponentsBR
        if (address_components.containsKey(key)) {
            traceMsg.addEvent("zipcode_exists_in_current_mapping", "zipcode: " + zipcode);
            return;
        }
        traceMsg.addEvent("zipcode_not_exists_in_current_mapping", "need to delete zipcode: " + zipcode);
        pp.getAdmin_info().getZipcode().clear();
        pp.getAdmin_info().getZipcode().add("");
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
    }
    //    根据zipcode，添加坐标信息
    public void addLatlngFromZipcodeMapping(PPSchema pp, TraceMsg traceMsg) {
        String zipcode = pp.getZipcode();
        String lat = pp.getLat();
        String lng = pp.getLng();
        traceMsg.addEvent("pp_current_latlng", "lat: " + lat + ", lng: " + lng);
        if ((!"".equals(lat)) && !"".equals(lng) && (!"0.0".equals(lat)) && !"0.0".equals(lng)) {
            traceMsg.addEvent("not_need_latlng_from_zipcode", "lat: " + lat + ", lng: " + lng);
            return ;
        }
        traceMsg.addEvent("need_latlng_from_zipcode", "");
        // 此时pp没有坐标，为了后续检查时将此类pp过滤掉，在此设置标记
        traceMsg.addErrorCode("LATITUDE OR LONGITUDE IS NULL");
        if ("".equals(zipcode)) {
            traceMsg.addEvent("pp_zipcode_empty", "");
            return ;
        }

//        traceMsg.addEvent("zipcode_latlng_mapping_size", "" + zipcode_latlng_mapping.size());
//        if (!zipcode_latlng_mapping.containsKey(zipcode)) {
//            traceMsg.addEvent("zipcode_latlng_mapping_not_found", zipcode);
//            return ;
//        }
//        ZipcodeToLatlng zipcodeToLatlng = zipcode_latlng_mapping.get(zipcode);

        String s = PPHbase.readFromBRZipcodeLatLngMappingTable(pp, traceMsg);
        if (s == null || "".equals(s)) {
            traceMsg.addEvent("zipcode_latlng_mapping_not_found", zipcode);
            return;
        }
        ZipcodeToLatlng zipcodeToLatlng = GsonUtil.GsonToBean(s, ZipcodeToLatlng.class);

        traceMsg.addEvent("zipcode_latlng_mapping_exists", "zipcode: " + zipcode + ", latlng: " + zipcodeToLatlng);
        pp.getLocation_info().getCenter().setLat(zipcodeToLatlng.latitude);
        pp.getLocation_info().getCenter().setLon(zipcodeToLatlng.longitude);
        pp.getLocation_info().getCenter().setConfidence(br_confidence.get(BrZipcodeMappingLatLng));
        pp.getCommon_info().setConfidence(pp.getLocation_info().getCenter().getConfidence());
        pp.getExtra_info().put("latlng_from_zipcode", "true");
        pp.getExtra_info().put("lat_from_zipcode", "" + zipcodeToLatlng.latitude);
        pp.getExtra_info().put("lng_from_zipcode", "" + zipcodeToLatlng.longitude);
        traceMsg.addEvent("pp_add_latlng_from_zipcode", "lat: " + pp.getLocation_info().getCenter().getLat() + ", lng: " + pp.getLocation_info().getCenter().getLon());
        traceMsg.error_code_set.remove("LATITUDE OR LONGITUDE IS NULL");
    }

    //    根据zipcode，添加坐标信息
    // https://confluence.shopee.io/pages/viewpage.action?pageId=2530433036
    public void addLatlngFromStreetMapping(PPSchema pp, TraceMsg traceMsg) {
        String ad1 = pp.getAdmin1();
        String ad2 = pp.getAdmin2();
        String ad3 = pp.getAdmin3();
        String street1 = pp.getStreetValue("street_1", lang_code);;
        String lat = pp.getLat();
        String lng = pp.getLng();
        traceMsg.addEvent("pp_current_latlng", "lat: " + lat + ", lng: " + lng);
        if ((!"".equals(lat)) && !"".equals(lng) && (!"0.0".equals(lat)) && !"0.0".equals(lng)) {
            traceMsg.addEvent("not_need_latlng_from_street", "lat: " + lat + ", lng: " + lng);
            return ;
        }
        traceMsg.addEvent("need_latlng_from_street", "");
        // 此时pp没有坐标，为了后续检查时将此类pp过滤掉，在此设置标记
        traceMsg.addErrorCode("LATITUDE OR LONGITUDE IS NULL");
        if ("".equals(street1)) {
            traceMsg.addEvent("pp_street_empty", "");
            return ;
        }

//        traceMsg.addEvent("zipcode_latlng_mapping_size", "" + zipcode_latlng_mapping.size());
//        if (!zipcode_latlng_mapping.containsKey(zipcode)) {
//            traceMsg.addEvent("zipcode_latlng_mapping_not_found", zipcode);
//            return ;
//        }
//        ZipcodeToLatlng zipcodeToLatlng = zipcode_latlng_mapping.get(zipcode);
        String key = ad1 + "_" + ad2 + "_" + ad3 + "_" + street1;
        String s = PPHbase.readFromBRStreetLatLngMappingTable(key.toLowerCase(), traceMsg);
        if (s == null || "".equals(s)) {
            traceMsg.addEvent("street_latlng_mapping_not_found", ad1 + "_" + ad2 + "_" + ad3 + "_" + street1);
            return;
        }
        traceMsg.addEvent("street_latlng_mapping_json", s);
        ZipcodeToLatlng streetToLatlng = GsonUtil.GsonToBean(s, ZipcodeToLatlng.class);

        traceMsg.addEvent("street_latlng_mapping_exists", "street info: " + key + ", latlng: " + streetToLatlng);
        pp.getLocation_info().getCenter().setLat(streetToLatlng.latitude);
        pp.getLocation_info().getCenter().setLon(streetToLatlng.longitude);
        pp.getLocation_info().getCenter().setConfidence(br_confidence.get(BrZipcodeMappingLatLng));
        pp.getCommon_info().setConfidence(pp.getLocation_info().getCenter().getConfidence());
        pp.getExtra_info().put("latlng_from_zipcode", "true");
        pp.getExtra_info().put("lat_from_zipcode", "" + streetToLatlng.latitude);
        pp.getExtra_info().put("lng_from_zipcode", "" + streetToLatlng.longitude);
        traceMsg.addEvent("pp_add_latlng_from_zipcode", "lat: " + pp.getLocation_info().getCenter().getLat() + ", lng: " + pp.getLocation_info().getCenter().getLon());
        traceMsg.error_code_set.remove("LATITUDE OR LONGITUDE IS NULL");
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

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add( address_component.getOrDefault("zipcode",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));

        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.getOrDefault("place_name_parsed",""));

        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>(){{
                    put(lang_code,new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.get("street_name_parsed"),
                            lang_code,
                            "",
                            br_street_1_tag,
                            address_component.get("street_parsed")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setFloor_number(address_component.getOrDefault("unit_parsed",""));
        pp.getAddress_info().getAddress_component().setHouse_number(address_component.getOrDefault("house_number_parsed",""));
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

    /**
     * 检查POI名称是否包含State Of或Federal District字段
     * 兜底策略：如果POI名称中包含这些字段，则不使用该POI名称
     * 专门针对BR的Waze数据源
     * @param poiName POI名称
     * @return true如果包含State Of或Federal District，false否则
     */
    private static boolean containsStateOrFederalDistrict(String poiName) {
        if (StringUtils.isBlank(poiName)) {
            return false;
        }
        
        String lowerCasePoiName = poiName.toLowerCase().trim();
        
        // 检查是否包含"state of"或"federal district"
        return lowerCasePoiName.contains("state of") || lowerCasePoiName.contains("federal district");
    }

    public static void main(String[] args) {
        String str = "Av.Minstr Fernando Costa (Prédio Vidro Azul) Km 50, 1538a, Boa Esperança vila Sônia, Seropédica-Rio de Janeiro, 23894-886, Brasil";
        String str2 = "Av.Minstr Fernando Costa (Prédio Vidro Azul) Km 50, 1538a, Boa Esperança vila Sônia";
        String str3 = "Ferreira Araújo Advogados, Avenida Minstr Fernando Costa, 1538a, Boa Esperança vila Sônia";
        String str4 = str.replace(str2, str3);
        System.out.println(str4);
    }


}
