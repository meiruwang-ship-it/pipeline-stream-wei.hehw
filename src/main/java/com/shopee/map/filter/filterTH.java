package com.shopee.map.filter;

import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.RawAddressSource;
import com.shopee.map.utils.AccessUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.table.shaded.com.jayway.jsonpath.internal.function.text.Length;
import org.junit.Test;

import java.util.*;
import java.util.regex.Pattern;

import static com.shopee.map.filter.filterUtils.*;
import static com.shopee.map.utils.AccessUtil.User;

public class filterTH {

    private static final String lang_code = "th";
    // 定义一个 HashSet
    private static Set<String> dont_check_raw = new HashSet<String>(Arrays.asList("here"));
    private static final Map<String,String> area_tag = new HashMap<String,String>(){{
        put("area_1","village");
    }};

    private static final Map<String,String> street_tag = new HashMap<String,String>(){{
        put("street_1","road");
        put("street_2","soi");
        put("street_3","yaek");
        put("street_4","trok");
    }};
    protected static boolean filter (PPSchema pp, TraceMsg traceMsg){
        boolean common_value_check = common_value_check(pp);

        // 父子点数据仅做common_value_check
        String source_name = pp.getCommon_info().getSource_name();
        if (source_name.equals(AccessUtil.ParentChild)){
            return common_value_check;
        }

        boolean admin_division_valid = is_admin_division_valid(pp);
        boolean poi_info_valid = is_poi_info_valid(pp);
        boolean address_info_valid = is_address_info_valid(pp);
        boolean location_info_valid = is_location_info_valid(pp,traceMsg);
        //TH英文排查
        //去除全英文数据中带有google plus code的全部数据（就是全英文带+的数据，共5w条）
        //去除全英文数据中纯数字的全部数据
        //去除全英文数据中foody_no_aggregate来源的全部数据
        boolean raw_address_valid = is_raw_address_valid(pp, traceMsg);
        return common_value_check && address_info_valid && admin_division_valid && poi_info_valid && location_info_valid  && raw_address_valid;
    }
    private static boolean common_value_check(PPSchema pp){
        String pp_id = pp.getPp_id();
        int place_type = pp.getPlace_type();
        long ctime = pp.getDebug_info().getCtime();
        long mtime = pp.getDebug_info().getMtime();
        String source_name = pp.getCommon_info().getSource_name();
        int confidence = pp.getCommon_info().getConfidence();
        boolean pp_id_flag = isNotNull(pp_id);
        boolean place_type_flag = place_type ==0 || place_type ==1;
        boolean ctime_flag = ctime > 0 && ctime <= System.currentTimeMillis();
        boolean mtime_flag = mtime >=0 && mtime <= System.currentTimeMillis();
        boolean source_flag = sources.contains(source_name);
        boolean confidence_flag = confidence >=0 && confidence <100;
        if (!pp_id_flag)
            pp.getDebug_info().getHealth_check().add("pp_id error "+ pp_id);
        if (!place_type_flag)
            pp.getDebug_info().getHealth_check().add("place_type error "+ place_type);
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
        String admin1 = pp.GetAdmin1();
        String admin2 = pp.GetAdmin2();
        String admin3 = pp.GetAdmin3();
        String source_name = pp.getCommon_info().getSource_name();
        boolean ad1_flag = isNotNull(admin1) && th_official_ad1.contains(admin1);
        boolean ad2_flag = isNotNull(admin2) && th_official_ad2.contains(admin2);
        boolean zipcode_flag = isNull(pp.getZipcode()) || (pp.getZipcode().length() == 5 && StringUtils.isNumeric(pp.getZipcode()));
        boolean admin_hierarchy_flag = ad1_flag && ad2_flag && th_admin_hierarchy.get(admin1).contains(admin2);
        
        // 针对user源增加ad3必须在官方列表的检查
        boolean ad3_flag = true;
        if (User.equals(source_name)) {
            ad3_flag = isNotNull(admin3) && th_official_ad3.contains(admin3);
            if (!ad3_flag) {
                pp.getDebug_info().getHealth_check().add("ad3 error (user source) " + admin3);
            }
        }
        
        if (!admin_hierarchy_flag)
            pp.getDebug_info().getHealth_check().add("admin_hierarchy error");
        if (!ad1_flag)
            pp.getDebug_info().getHealth_check().add("ad1 error "+ admin1);
        if (!ad2_flag)
            pp.getDebug_info().getHealth_check().add("ad2 error "+ admin2);
        if (!zipcode_flag)
            pp.getDebug_info().getHealth_check().add("zipcode error "+pp.getZipcode());
        return  ad1_flag && ad2_flag && ad3_flag && zipcode_flag;
    }

    private static boolean is_poi_info_valid(PPSchema pp){
        String poi_name = pp.getPoi_info().getName_info().getName().getOrDefault(lang_code, null);
        int place_type = pp.getPlace_type();
        boolean poi_flag = (isNull(poi_name) && place_type == 1) || (place_type == 0 && isNotNull(poi_name) && hasNoSpecialChar(poi_name) && poi_name.length() <= 300);
        if (!poi_flag)
            pp.getDebug_info().getHealth_check().add("poi error " + poi_name);
        return poi_flag;
    }

    private static boolean is_address_info_valid(PPSchema pp){
        String fmt_address = pp.getFormattedAddress(lang_code);
        String partial_fmt_address = pp.getPartialFormattedAddress(lang_code);

        String village = pp.getArea("area_1",lang_code);
        String village_number = pp.getAreaNumber("area_1",lang_code);

        String road_name = pp.getStreetName("street_1", lang_code);
        String road_number = pp.getStreetNumber("street_1", lang_code);

        String soi_name = pp.getStreetName("street_2", lang_code);
        String soi_number = pp.getStreetNumber("street_2", lang_code);

        String yaek = pp.getStreetName("street_3", lang_code);
        String trok = pp.getStreetName("street_4", lang_code);

        boolean fmt_flag = isNotNull(fmt_address) && fmt_address.length() <= 1000 && hasNoSpecialChar(fmt_address);
        boolean partial_fmt_flag = isNotNull(partial_fmt_address) && partial_fmt_address.length() <= 1000 && hasNoSpecialChar(partial_fmt_address);

        boolean village_flag = isNull(village) ||
                (Objects.equals(pp.getAreaTag("area_1", lang_code), area_tag.get("area_1")) &&
                        village.length() <= 300 &&
                        hasNoSpecialChar(village));

        boolean village_number_flag = isNull(village_number) || (village_number.length() <= 30 && hasNoSpecialChar(village_number));

        boolean road_flag = isNull(road_name) || (
                Objects.equals(pp.getStreetTag("street_1", lang_code), street_tag.get("street_1"))
                    && road_name.length() <= 300
                    && hasNoSpecialChar(road_name));
        boolean road_number_flag = isNull(road_number) || (road_number.length() <= 30 && hasNoSpecialChar(road_number));

        boolean soi_flag = isNull(soi_name) || (
                Objects.equals(pp.getStreetTag("street_2", lang_code), street_tag.get("street_2"))
                        && soi_name.length() <= 300
                        && hasNoSpecialChar(soi_name));
        boolean soi_number_flag = isNull(soi_number) || (soi_number.length() <= 30 && hasNoSpecialChar(road_number));

        boolean yaek_flag = isNull(yaek) || (Objects.equals(pp.getStreetTag("street_3", lang_code), street_tag.get("street_3"))
                && yaek.length() <= 300 && hasNoSpecialChar(yaek));
        boolean trok_flag = isNull(trok) || (Objects.equals(pp.getStreetTag("street_4", lang_code), street_tag.get("street_4"))
                && trok.length() <= 300 && hasNoSpecialChar(trok));


        if (!fmt_flag)
            pp.getDebug_info().getHealth_check().add("fmt error " + fmt_address);
        if (!partial_fmt_flag)
            pp.getDebug_info().getHealth_check().add("partial_fmt error " + partial_fmt_address);
        if (!road_flag)
            pp.getDebug_info().getHealth_check().add("road_name error " + road_name);
        if (!road_number_flag)
            pp.getDebug_info().getHealth_check().add("road_number error " + road_number);
        if (!soi_flag)
            pp.getDebug_info().getHealth_check().add("soi_name error " + soi_name);
        if (!soi_number_flag)
            pp.getDebug_info().getHealth_check().add("soi_number error " + soi_number);
        if (!yaek_flag)
            pp.getDebug_info().getHealth_check().add("yaek error " + yaek);
        if (!trok_flag)
            pp.getDebug_info().getHealth_check().add("trok error " + trok);
        if (!village_flag)
            pp.getDebug_info().getHealth_check().add("village_name  error " + village);
        if (!village_number_flag)
            pp.getDebug_info().getHealth_check().add("village_number  error " + village_number);

        return fmt_flag && road_flag && road_number_flag && village_flag && village_number_flag  && soi_flag && soi_number_flag && yaek_flag && trok_flag && partial_fmt_flag;
    }

    private static boolean is_location_info_valid(PPSchema pp, TraceMsg traceMsg){
        Set<String> error_code_set = traceMsg.error_code_set;
        boolean location_flag = !error_code_set.contains("LATITUDE OR LONGITUDE IS NULL") && !error_code_set.contains("No Division Found") && !error_code_set.contains("CALL RGC ERROR");
        if (error_code_set.contains("LATITUDE OR LONGITUDE IS NULL"))
            pp.getDebug_info().getHealth_check().add("coordinate_null error");
        if (error_code_set.contains("No Division Found") || error_code_set.contains("CALL RGC ERROR"))
            pp.getDebug_info().getHealth_check().add("coordinate_out_of_bound error");
        return location_flag;}

    private static boolean is_raw_address_valid(PPSchema pp, TraceMsg traceMsg){
        String raw_address = pp.getRawAddress();
        String source = pp.getCommon_info().getSource_name();
        if(dont_check_raw.contains(source)){
            return true;
        }
        boolean numcheck_flag = true;
        boolean engcheck_flag = true;
        boolean plus_sign_flag = false;

        Pattern thaiPattern = Pattern.compile(".*[\u0E00-\u0E7F].*");
        if (thaiPattern.matcher(raw_address).find()) {
            engcheck_flag = false;
        }

        Pattern numPattern = Pattern.compile(".*[a-zA-Z].*");
        if (numPattern.matcher(raw_address).find()) {
            numcheck_flag = false;
        }

        Pattern plusPattern = Pattern.compile(".*\\+.*");
        if (plusPattern.matcher(raw_address).find()) {
            plus_sign_flag = true;
        }
        //去除全英文数据中带有google plus code的全部数据（就是全英文带+的数据，共5w条）
        if (engcheck_flag == true && plus_sign_flag == true) {
            pp.getDebug_info().getHealth_check().add("ENG WITH PLUS SIGN ERROR");
            return false;
        }
        //去除全英文数据中纯数字的全部数据
        if (numcheck_flag == true && engcheck_flag == true) {
            pp.getDebug_info().getHealth_check().add("ONLY NUM ERROR");
            return false;
        }
        //去除全英文数据中foody_no_aggregate来源的全部数据
        if (engcheck_flag == true && source.equals("foody_no_aggregate")) {
            pp.getDebug_info().getHealth_check().add("ENG WITH foody_no_aggregate ERROR");
            return false;
        }
        return true;
    }

    private static boolean check_test(String raw_address, String  source){
        boolean numcheck_flag = true;
        boolean engcheck_flag = true;
        boolean plus_sign_flag = false;
        if(dont_check_raw.contains(source)){
            return true;
        }
        // 判断raw_address中是否有泰文
        Pattern thaiPattern = Pattern.compile(".*[\u0E00-\u0E7F].*");
        if (thaiPattern.matcher(raw_address).find()) {
            engcheck_flag = false;
        }
        // 判断raw_address中是否有英文
        Pattern numPattern = Pattern.compile(".*[a-zA-Z].*");
        if (numPattern.matcher(raw_address).find()) {
            numcheck_flag = false;
        }
        // 判断raw_address中是否有+号
        Pattern plusPattern = Pattern.compile(".*\\+.*");
        if (plusPattern.matcher(raw_address).find()) {
            plus_sign_flag = true;
        }
        //去除全英文数据中带有google plus code的全部数据（就是全英文带+的数据，共5w条）
        if (engcheck_flag == true && plus_sign_flag == true) {
            return false;
        }
        //去除全英文数据中纯数字的全部数据
        if (numcheck_flag == true && engcheck_flag == true) {
            return false;
        }
        //去除全英文数据中foody_no_aggregate来源的全部数据
        if (engcheck_flag == true && source.equals("foody_no_aggregate")) {
            return false;
        }
        return true;
    }
    @Test
    public void test(){
        String raw_address = "";
        String source = "here";
        boolean result = check_test(raw_address, source);
        System.out.println("检查结果: " + result);
    }
}
