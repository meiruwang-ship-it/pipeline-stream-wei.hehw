package com.shopee.map.filter;

import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.shopee.map.filter.filterUtils.*;
import static com.shopee.map.utils.AccessUtil.*;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2025/4/9 09:58
 */
public class filterSG {

    private static final String lang_code = "en";

    private static final Map<String,String> street_tag = new HashMap<String,String>(){{
        put("street_1", "street");
    }};
    private static final Map<String,String> area_tag = new HashMap<String,String>(){{
        put("area_1", "village");
    }};

    protected static boolean filter (PPSchema pp, TraceMsg traceMsg){
        boolean common_value_check = common_value_check(pp);
        boolean admin_division_valid = is_admin_division_valid(pp);
        boolean poi_info_valid = is_poi_info_valid(pp);
        boolean address_info_valid = is_address_info_valid(pp, traceMsg);
        boolean location_info_valid = is_location_info_valid(pp,traceMsg);
        return common_value_check && address_info_valid && admin_division_valid && poi_info_valid && location_info_valid;
    }
    private static boolean common_value_check(PPSchema pp){
        String pp_id = pp.getPp_id();
        int place_type = pp.getPlace_type();
        long ctime = pp.getDebug_info().getCtime();
        long mtime = pp.getDebug_info().getMtime();
        String source_name = pp.getCommon_info().getSource_name();
        int confidence = pp.getCommon_info().getConfidence();
        boolean pp_id_flag = isNotNull(pp_id);
        boolean place_type_flag = place_type >=0 && place_type <=3;
        boolean ctime_flag = ctime > 0 && ctime <= System.currentTimeMillis();
        boolean mtime_flag = mtime > 0 && mtime <= System.currentTimeMillis();
        boolean source_flag = sources.contains(source_name);

        boolean confidence_flag = confidence >=0 && confidence <=100;
        if (!pp_id_flag)
            pp.getDebug_info().getHealth_check().add("pp id error "+ pp_id);
        if (!place_type_flag)
            pp.getDebug_info().getHealth_check().add("place type error "+ place_type);
        if (!ctime_flag)
            pp.getDebug_info().getHealth_check().add("ctime error "+ ctime);
        if (!mtime_flag)
            pp.getDebug_info().getHealth_check().add("mtime error "+ mtime);
        if (!source_flag)
            pp.getDebug_info().getHealth_check().add("source error "+ source_name);
        if (!confidence_flag)
            pp.getDebug_info().getHealth_check().add("confidence error "+ confidence);

        return pp_id_flag && place_type_flag && ctime_flag && mtime_flag && source_flag && confidence_flag;
    }

    private static boolean is_admin_division_valid(PPSchema pp){

        String ad1 = pp.GetAdmin1();
        String ad2 = pp.GetAdmin2();
        boolean ad1_flag = isNull(ad1);
        boolean ad2_flag = isNull(ad2);
        String zipcode = pp.getZipcode();
        //zipcode = zipcode.replace("-","");
        //boolean zipcode_flag = isNull(zipcode) || (zipcode.length() == 6 && StringUtils.isNumeric(zipcode));
        // 修复zipcode=000000的情况
        boolean zipcode_flag = isNull(zipcode) ||
        (zipcode.length() == 6 && StringUtils.isNumeric(zipcode) && !"000000".equals(zipcode));
        if (!ad1_flag)
            pp.getDebug_info().getHealth_check().add("ad1 error "+pp.GetAdmin1());
        if (!ad2_flag)
            pp.getDebug_info().getHealth_check().add("ad2 error "+pp.GetAdmin2());
        if (!zipcode_flag)
            pp.getDebug_info().getHealth_check().add("zipcode error "+ zipcode);

        return  ad1_flag && ad2_flag && zipcode_flag;
    }

    private static boolean is_poi_info_valid(PPSchema pp){
        String poi_name = pp.getPoi_info().getName_info().getName().getOrDefault(lang_code, "");
        int place_type = pp.getPlace_type();
        boolean poi_flag = (isNull(poi_name) && place_type == 1) || (place_type == 0 && isNotNull(poi_name) && hasNoSpecialChar(poi_name) && poi_name.length() <= 300);
        if (!poi_flag)
            pp.getDebug_info().getHealth_check().add("poi error " + poi_name);
        return poi_flag;
    }

    private static boolean is_address_info_valid(PPSchema pp, TraceMsg traceMsg){
        String fmt_address = pp.getFormattedAddress(lang_code);
        String partial_formatted_dddress = pp.getPartialFormattedAddress(lang_code);
        String street_1 = pp.getStreetName("street_1", lang_code);
        String street_1_number = pp.getStreetNumber("street_1", lang_code);
        String street_1_name = pp.getStreetName("steet_1", lang_code);


        String raw_address = pp.getRawAddress();
        String source_name = pp.getCommon_info().getSource_name();
        
        // 基础fmt_flag检测
        boolean fmt_flag = isNotNull(fmt_address) && fmt_address.length() <= 1000 && hasNoSpecialChar(fmt_address);
        // 对user源增加中文字符过滤：formatted_address包含中文字符则拦截
        if (User.equals(source_name) && isNotNull(fmt_address) && containsChinese(fmt_address)) {
            fmt_flag = false;
            traceMsg.addErrorCode("FORMATTED_ADDRESS_CONTAINS_CHINESE");
        }
        
        // 基础partial_fmt_flag检测
        boolean partial_fmt_flag = isNotNull(partial_formatted_dddress) && partial_formatted_dddress.length() <= 1000 && hasNoSpecialChar(partial_formatted_dddress);
        boolean street_1_flag = isNull(street_1) || (street_1.length() <= 500 && hasNoSpecialChar(street_1) && street_tag.get("street_1").equals(pp.getStreetTag("street_1",lang_code)));
        boolean street_1_number_flag = isNull(street_1_number) || (street_1_number.length() <= 30 && hasNoSpecialChar(street_1_number) && street_tag.get("street_1").equals(pp.getStreetTag("street_1",lang_code)));
        boolean street_1_name_flag = isNull(street_1_name) || (street_1_name.length() <= 300 && hasNoSpecialChar(street_1_name) && street_tag.get("street_1").equals(pp.getStreetTag("street_1",lang_code)));
        // sg没有admin，google_crawler通过raw_address是否带singapore确定是否为sg的地址
        boolean raw_address_flag = raw_address.length() <= 1000 && (!source_name.equals("google_crawler") || raw_address.contains("Singapore"));

        String area_1 = pp.getArea("area_1",lang_code);
        String area_1_number = pp.getAreaNumber("area_1",lang_code);
        boolean area_1_flag = isNull(area_1) ||
                (Objects.equals(pp.getAreaTag("area_1", lang_code), area_tag.get("area_1")) &&
                        area_1.length() <= 300 &&
                        hasNoSpecialChar(area_1));
        boolean area_1_number_flag = isNull(area_1_number) || (area_1_number.length() <= 30 && hasNoSpecialChar(area_1_number));

        if (!fmt_flag)
            pp.getDebug_info().getHealth_check().add("sg_fmt_error " + fmt_address);
        if (!partial_fmt_flag)
            pp.getDebug_info().getHealth_check().add("sg_partial_fmt_error " + partial_formatted_dddress);
        if (!street_1_flag)
            pp.getDebug_info().getHealth_check().add("street_1 error " + street_1);
        if (!street_1_name_flag)
            pp.getDebug_info().getHealth_check().add("street_1_name error " + street_1_name);
        if (!street_1_number_flag)
            pp.getDebug_info().getHealth_check().add("street_1_number error " + street_1_number);
        if (!area_1_flag)
            pp.getDebug_info().getHealth_check().add("area_1_name error " + area_1);
        if (!area_1_number_flag)
            pp.getDebug_info().getHealth_check().add("area_1_number error " + area_1_number);

        if (!raw_address_flag)
            pp.getDebug_info().getHealth_check().add("raw_address error " + raw_address);

        return fmt_flag && partial_fmt_flag
                && street_1_flag && street_1_number_flag && street_1_name_flag
                && area_1_flag && area_1_number_flag
                && raw_address_flag;

    }

    private static boolean is_location_info_valid(PPSchema pp, TraceMsg traceMsg){
        Set<String> error_code_set = traceMsg.error_code_set;
        boolean location_flag = !error_code_set.contains("LATITUDE OR LONGITUDE IS NULL") && !error_code_set.contains("No Division Found") && !error_code_set.contains("CALL RGC ERROR");
        if (error_code_set.contains("LATITUDE OR LONGITUDE IS NULL"))
            pp.getDebug_info().getHealth_check().add("coordinate_null error");
        if (error_code_set.contains("No Division Found") || error_code_set.contains("CALL RGC ERROR"))
            pp.getDebug_info().getHealth_check().add("coordinate_out_of_bound error");
        return location_flag;
    }

    public static void main(String[] args) {
//        System.out.println(tw_admin_hierarchy);
//        System.out.println(tw_admin_hierarchy.containsKey("澎湖縣"));
//        System.out.println(tw_admin_hierarchy.get("澎湖縣").contains("馬公市"));
        String s = "{\"is_deleted\":false,\"place_type\":0,\"extra_info\":{},\"common_info\":{\"confidence\":0,\"copyright\":false,\"source_name\":\"\",\"source_version\":\"\"},\"poi_info\":{\"name_info\":{\"name\":{\"sg\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"sg\":\",  , #05-408, Singapore 520348\"},\"partial_formatted_address\":{\"sg\":\",  , #05-408\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{},\"street_info\":{\"street_1\":{\"sg\":{\"street_name\":\"tampines street \",\"lang_code\":\"sg\",\"street_number\":\"33\",\"tag\":\"street\",\"value\":\"tampines street 33\"}}},\"building_number\":\"\",\"house_number\":\"\",\"floor_number\":\"05\",\"room_number\":\"408\",\"others\":{}},\"raw_address\":[{\"value\":\"348 Tampines Street 33, 05 408 Block 348, Singapore 520348\",\"lang_code\":\"sg\"}]},\"admin_info\":{\"zipcode\":[\"520348\"],\"admin_division\":{\"region\":\"SG\",\"admin_division_1\":{\"value\":\"Singapore\"},\"admin_division_2\":{\"value\":\"Singapore\"},\"admin_division_3\":{\"value\":\"\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":0,\"lat\":1.3526769,\"lon\":103.9633929},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[],\"health_check\":[],\"ctime\":0,\"mtime\":0,\"message_type\":\"\",\"version\":\"\"}}";
        PPSchema pp = GsonUtil.GsonToBean(s, PPSchema.class);
        System.out.println("fmt=" + pp.getFormattedAddress(lang_code));
//        boolean ret = filterSG.filter(pp, TraceMsg.newStandardizationTraceMsg());
//        System.out.println("ret: " + ret);
//        String fmt_address = ",  , #-, Singapore 467179";
//        boolean fmt_flag1 = isNotNull(fmt_address);
//        boolean fmt_flag2 = fmt_address.length() <= 1000;
//
//        boolean fmt_flag = isNotNull(fmt_address) && fmt_address.length() <= 1000;
//        System.out.println(fmt_flag);

    }

}
