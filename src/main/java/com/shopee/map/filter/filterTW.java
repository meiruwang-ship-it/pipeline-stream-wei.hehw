package com.shopee.map.filter;

import com.shopee.map.schema.InfoSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.shopee.map.filter.filterUtils.*;
import static com.shopee.map.utils.AccessUtil.Here;
import static com.shopee.map.utils.AccessUtil.TomTom;

public class filterTW {

    private static final String lang_code = "tw";

    private static final Map<String,String> street_tag = new HashMap<String,String>(){{
        put("street_1", "street");
        put("street_2", "lane");
        put("street_3", "alley");
        put("street_4", "sub_alley");
    }};
    private static final Map<String,String> area_tag = new HashMap<String,String>(){{
        put("area_1", "village");
        put("area_2", "neighborhood");
        put("area_3", "area");
    }};

    protected static boolean filter (PPSchema pp, TraceMsg traceMsg){

        // 如果raw_address符合准入，直接返回
        if (!rawAddressValidate(pp, traceMsg)){
            pp.getDebug_info().getHealth_check().add("raw_address not validate");
            return false;
        }

        boolean common_value_check = common_value_check(pp);
        boolean admin_division_valid = is_admin_division_valid(pp);
        boolean poi_info_valid = is_poi_info_valid(pp);
        boolean address_info_valid = is_address_info_valid(pp);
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
        boolean ad1_flag = isNotNull(ad1) && tw_admin_hierarchy.containsKey(ad1);
        boolean ad2_flag = isNotNull(ad2) && ad1_flag && tw_admin_hierarchy.get(ad1).contains(ad2);
        String zipcode = pp.getZipcode();
        zipcode = zipcode.replace("-","");

        boolean admin_hierarchy_flag = tw_admin_hierarchy.containsKey(ad1) && tw_admin_hierarchy.get(ad1).contains(ad2);

        boolean zipcode_flag = isNull(zipcode) || ((zipcode.length() >= 3 && zipcode.length() <= 6) && StringUtils.isNumeric(zipcode));
        if (!ad1_flag)
            pp.getDebug_info().getHealth_check().add("ad1 error "+pp.GetAdmin1());
        if (!ad2_flag)
            pp.getDebug_info().getHealth_check().add("ad2 error "+pp.GetAdmin2());
        if (!zipcode_flag)
            pp.getDebug_info().getHealth_check().add("zipcode error "+ zipcode);
        if (!admin_hierarchy_flag)
            pp.getDebug_info().getHealth_check().add("admin_hierarchy error");

        return  ad1_flag && ad2_flag  && admin_hierarchy_flag && zipcode_flag;
    }

    private static boolean is_poi_info_valid(PPSchema pp){
        String poi_name = pp.getPoi_info().getName_info().getName().getOrDefault(lang_code, "");
        int place_type = pp.getPlace_type();
        boolean poi_flag = (isNull(poi_name) && place_type == 1) || (place_type == 0 && isNotNull(poi_name) && hasNoSpecialChar(poi_name) && poi_name.length() <= 300);
        if (!poi_flag)
            pp.getDebug_info().getHealth_check().add("poi error " + poi_name);
        return poi_flag;
    }

    private static boolean is_address_info_valid(PPSchema pp){
        String fmt_address = pp.getPartialFormattedAddress(lang_code);
        String street_1 = pp.getStreetName("street_1", lang_code);
        String street_1_number = pp.getStreetNumber("street_1", lang_code);
        String street_2 = pp.getStreetName("street_2", lang_code);
        String street_2_number = pp.getStreetNumber("street_2", lang_code);
        String street_3 = pp.getStreetName("street_3", lang_code);
        String street_3_number = pp.getStreetNumber("street_3", lang_code);
        String street_4 = pp.getStreetName("street_4", lang_code);
        String street_4_number = pp.getStreetNumber("street_4", lang_code);


        String raw_address = pp.getRawAddress();
        String source_name = pp.getCommon_info().getSource_name();
        boolean fmt_flag = isNotNull(fmt_address) && fmt_address.length() <= 1000 && hasNoSpecialChar(fmt_address);

        boolean street_1_flag = isNull(street_1) || (street_1.length() <= 300 && hasNoSpecialChar(street_1) && street_tag.get("street_1").equals(pp.getStreetTag("street_1",lang_code)));
        boolean street_1_number_flag = isNull(street_1_number) || (street_1_number.length() <= 300 && hasNoSpecialChar(street_1_number) && street_tag.get("street_1").equals(pp.getStreetTag("street_1",lang_code)));
        boolean street_2_flag = isNull(street_2) || (street_2.length() <= 300 && hasNoSpecialChar(street_2) && street_tag.get("street_2").equals(pp.getStreetTag("street_2",lang_code)));
        boolean street_2_number_flag = isNull(street_2_number) || (street_2_number.length() <= 300 && hasNoSpecialChar(street_2_number) && street_tag.get("street_2").equals(pp.getStreetTag("street_2",lang_code)));
        boolean street_3_flag = isNull(street_3) || (street_3.length() <= 300 && hasNoSpecialChar(street_3) && street_tag.get("street_3").equals(pp.getStreetTag("street_3",lang_code)));
        boolean street_3_number_flag = isNull(street_3_number) || (street_3_number.length() <= 300 && hasNoSpecialChar(street_3_number) && street_tag.get("street_3").equals(pp.getStreetTag("street_3",lang_code)));
        boolean street_4_flag = isNull(street_4) || (street_4.length() <= 300 && hasNoSpecialChar(street_4) && street_tag.get("street_4").equals(pp.getStreetTag("street_4",lang_code)));
        boolean street_4_number_flag = isNull(street_4_number) || (street_4_number.length() <= 300 && hasNoSpecialChar(street_4_number) && street_tag.get("street_4").equals(pp.getStreetTag("street_4",lang_code)));
        boolean raw_address_flag = (isNull(raw_address) && (Here.equals(source_name) || TomTom.equals(source_name))) || raw_address.length() < 1000;

        String area_1 = pp.getArea("area_1",lang_code);
        String area_1_number = pp.getAreaNumber("area_1",lang_code);
        boolean area_1_flag = isNull(area_1) ||
                (Objects.equals(pp.getAreaTag("area_1", lang_code), area_tag.get("area_1")) &&
                        area_1.length() <= 300 &&
                        hasNoSpecialChar(area_1));
        boolean area_1_number_flag = isNull(area_1_number) || (area_1_number.length() <= 30 && hasNoSpecialChar(area_1_number));

        String area_2 = pp.getArea("area_2",lang_code);
        String area_2_number = pp.getAreaNumber("area_2",lang_code);
        boolean area_2_flag = isNull(area_2) ||
                (Objects.equals(pp.getAreaTag("area_2", lang_code), area_tag.get("area_2")) &&
                        area_2.length() <= 300 &&
                        hasNoSpecialChar(area_2));
        boolean area_2_number_flag = isNull(area_2_number) || (area_2_number.length() <= 30 && hasNoSpecialChar(area_2_number));

        String area_3 = pp.getArea("area_3",lang_code);
        String area_3_number = pp.getAreaNumber("area_3",lang_code);
        boolean area_3_flag = isNull(area_3) ||
                (Objects.equals(pp.getAreaTag("area_3", lang_code), area_tag.get("area_3")) &&
                        area_3.length() <= 300 &&
                        hasNoSpecialChar(area_3));
        boolean area_3_number_flag = isNull(area_3_number) || (area_3_number.length() <= 30 && hasNoSpecialChar(area_3_number));

        if (!fmt_flag)
            pp.getDebug_info().getHealth_check().add("fmt error " + fmt_address);
        if (!street_1_flag)
            pp.getDebug_info().getHealth_check().add("street 1 name error " + street_1);
        if (!street_1_number_flag)
            pp.getDebug_info().getHealth_check().add("street 1 number error " + street_1_number);
        if (!street_2_flag)
            pp.getDebug_info().getHealth_check().add("street 2 name error " + street_1);
        if (!street_2_number_flag)
            pp.getDebug_info().getHealth_check().add("street 2 number error " + street_1_number);
        if (!street_3_flag)
            pp.getDebug_info().getHealth_check().add("street 3 name error " + street_1);
        if (!street_3_number_flag)
            pp.getDebug_info().getHealth_check().add("street 3 number error " + street_1_number);
        if (!street_4_flag)
            pp.getDebug_info().getHealth_check().add("street 4 name error " + street_1);
        if (!street_4_number_flag)
            pp.getDebug_info().getHealth_check().add("street 4 number error " + street_1_number);

        if (!area_1_flag)
            pp.getDebug_info().getHealth_check().add("area 1 name error " + area_1);
        if (!area_1_number_flag)
            pp.getDebug_info().getHealth_check().add("area 1 number error " + area_1_number);
        if (!area_2_flag)
            pp.getDebug_info().getHealth_check().add("area 2 name error " + area_2);
        if (!area_2_number_flag)
            pp.getDebug_info().getHealth_check().add("area 2 number error " + area_2_number);
        if (!area_3_flag)
            pp.getDebug_info().getHealth_check().add("area 3 name error " + area_3);
        if (!area_3_number_flag)
            pp.getDebug_info().getHealth_check().add("area 3 number error " + area_3_number);

        if (!raw_address_flag)
            pp.getDebug_info().getHealth_check().add("raw address error " + raw_address);
        return fmt_flag
                && street_1_flag && street_1_number_flag
                && street_2_flag && street_2_number_flag
                && street_3_flag && street_3_number_flag
                && street_4_flag && street_4_number_flag
                && area_1_flag && area_1_number_flag
                && area_2_flag && area_2_number_flag
                && area_3_flag && area_3_number_flag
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


    // pm prd: https://confluence.shopee.io/pages/viewpage.action?pageId=2447785492, 其中关于中英文处理部分
    private static boolean rawAddressValidate(PPSchema pp, TraceMsg traceMsg) {
        String raw_address = pp.getRawAddress();
        if (!CommonUtil.containsChinese(raw_address)) {
//            不含有中文
            pp.getExtra_info().put("raw_address_not_validate_1", "no_chinese, raw_address: " + raw_address);
            traceMsg.addEvent("raw_address_not_validate_1", "no_chinese, raw_address: " + raw_address);
            return false;
        }
        // 包含汉字，继续
        String[] words = raw_address.trim().split(" ");
        int i = 0;
        for (String w: words) {
            w = w.trim();
            if (!CommonUtil.containsChinese(w)) {
                i = i+1;
            }
        }
        if (i > 2) {
//            包含 2个以上 不含中文的单词
            pp.getExtra_info().put("raw_address_not_validate_2", "more_than_2_no_chinese_words, raw_address: " + raw_address);
            traceMsg.addEvent("raw_address_not_validate_2", "more_than_2_no_chinese_words, raw_address: " + raw_address);
            return false;
        }
        return true;
    }

    public static void main(String[] args) {
//        System.out.println(tw_admin_hierarchy);
//        System.out.println(tw_admin_hierarchy.containsKey("澎湖縣"));
//        System.out.println(tw_admin_hierarchy.get("澎湖縣").contains("馬公市"));
        String s = "{\"pp_id\":\"12TWoLBN3BIV1GNbyE\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"admin_division_1\":\"新北市\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-tw-15602300002-f6b65d9bb-mml57\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"新北市\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"新莊區\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"新北市\\\",\\\"original_value\\\":\\\"新北市\\\",\\\"confidence\\\":0.8,\\\"start\\\":0,\\\"end\\\":3,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"新莊區\\\",\\\"original_value\\\":\\\"新莊區\\\",\\\"confidence\\\":0.8,\\\"start\\\":3,\\\"end\\\":6,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"306之1號\\\",\\\"original_value\\\":\\\"306之1號\\\",\\\"confidence\\\":0.98,\\\"start\\\":9,\\\"end\\\":15,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"road\\\",\\\"target_value\\\":\\\"新樹路\\\",\\\"original_value\\\":\\\"新樹路\\\",\\\"confidence\\\":0.9,\\\"start\\\":6,\\\"end\\\":9,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"road_name\\\",\\\"target_value\\\":\\\"新樹路\\\",\\\"original_value\\\":\\\"新樹路\\\",\\\"confidence\\\":0.9,\\\"start\\\":6,\\\"end\\\":9,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"新北市新莊區新樹路306之1號\\\",\\\"rest_info\\\":[]}}\",\"ods_id\":\"f3e2d_user_e41de6f58cf24f4389b1ba9439785b41b0399504c096b6de765de6c77caf8b12\",\"admin_division_4\":\"\",\"completeness_type\":\"4\",\"admin_division_2\":\"新莊區\",\"admin_division_3\":\"\",\"raw_address\":\"新北市新莊區新樹路306之1號\"},\"common_info\":{\"confidence\":18,\"copyright\":true,\"source_name\":\"user\",\"source_version\":\"20240929-1438\"},\"poi_info\":{\"name_info\":{\"name\":{\"tw\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"tw\":\"0 新北市新莊區新樹路306之1號\"},\"partial_formatted_address\":{\"tw\":\"新樹路306之1號\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"tw\":{\"value\":\"\",\"lang_code\":\"tw\",\"area_number\":\"\",\"tag\":\"village\"}},\"area_3\":{\"tw\":{\"value\":\"\",\"lang_code\":\"tw\",\"area_number\":\"\",\"tag\":\"area\"}},\"area_2\":{\"tw\":{\"value\":\"\",\"lang_code\":\"tw\",\"area_number\":\"\",\"tag\":\"neighborhood\"}}},\"street_info\":{\"street_1\":{\"tw\":{\"street_name\":\"新樹路\",\"lang_code\":\"tw\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"新樹路\"}},\"street_3\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"\",\"tag\":\"alley\",\"value\":\"\"}},\"street_2\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"\",\"tag\":\"lane\",\"value\":\"\"}},\"street_4\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"\",\"tag\":\"sub_alley\",\"value\":\"\"}}},\"building_number\":\"\",\"house_number\":\"306之1號\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"新北市新莊區新樹路306之1號\",\"lang_code\":\"tw\"}]},\"admin_info\":{\"zipcode\":[\"0\"],\"admin_division\":{\"region\":\"TW\",\"admin_division_1\":{\"value\":\"新北市\"},\"admin_division_2\":{\"value\":\"新莊區\"},\"admin_division_3\":{\"value\":\"\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":18,\"lat\":25.006027,\"lon\":121.4325583},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"fb344d4b-aad8-4bf7-8feb-f31a4feeab7b\"],\"health_check\":[],\"ctime\":1727625130920,\"mtime\":1727625130920,\"message_type\":\"new_poi\",\"version\":\"20240929-1438\"}}";
        PPSchema pp = GsonUtil.GsonToBean(s, PPSchema.class);
        pp.getExtra_info().put("raw_address", "hello, world");
        boolean ret = filterTW.filter(pp, TraceMsg.newStandardizationTraceMsg());
        System.out.println("ret: " + ret);

    }

}
