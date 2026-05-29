package com.shopee.map.filter;

import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.shopee.map.filter.filterUtils.*;

public class filterMY {

    private static final String lang_code = "ms";

    private static final Map<String,String> area_tag = new HashMap<String,String>(){{
        put("area_1","block");
    }};

    private static final Map<String,String> street_tag = new HashMap<String,String>(){{
        put("street_1","jalan");
        put("street_2","lorong");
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
        boolean mtime_flag = mtime >=0 && mtime <= System.currentTimeMillis();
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
        String ad3 = pp.GetAdmin3();

        boolean ad1_flag = isNotNull(ad1) && my_official_ad1.containsValue(ad1);
        boolean ad2_flag = isNotNull(ad2) && my_official_ad2.containsValue(ad2);
        boolean ad3_flag = isNull(ad3) || my_official_ad3.containsValue(ad3);


        boolean admin_hierarchy_flag = my_admin_hierarchy.containsKey(ad1) && my_admin_hierarchy.get(ad1).containsKey(ad2) && (isNull(ad3) || my_admin_hierarchy.get(ad1).get(ad2).contains(ad3));

        boolean zipcode_flag = isNull(pp.getZipcode()) || (pp.getZipcode().length() == 5 && StringUtils.isNumeric(pp.getZipcode()));

        if (!ad1_flag)
            pp.getDebug_info().getHealth_check().add("ad1 error "+ ad1);
        if (!ad2_flag)
            pp.getDebug_info().getHealth_check().add("ad2 error "+ ad2);
        if (!ad3_flag)
            pp.getDebug_info().getHealth_check().add("ad3 error "+ ad3);
        if (!admin_hierarchy_flag)
            pp.getDebug_info().getHealth_check().add("admin_hierarchy error");
        if (!zipcode_flag)
            pp.getDebug_info().getHealth_check().add("zipcode error "+pp.getZipcode());

        return  ad1_flag && ad2_flag && ad3_flag  && admin_hierarchy_flag && zipcode_flag;
    }

    private static boolean is_poi_info_valid(PPSchema pp){
        String poi_name = pp.getPoi_info().getName_info().getName().getOrDefault(lang_code, null);
        int place_type = pp.getPlace_type();
        boolean poi_flag = (isNull(poi_name) && place_type == 1) || (place_type == 0 && hasNoSpecialChar(poi_name) && poi_name.length() <= 300);
        if (!poi_flag)
            pp.getDebug_info().getHealth_check().add("poi error " + poi_name);
        return poi_flag;
    }

    private static boolean is_address_info_valid(PPSchema pp){
        String fmt_address = pp.getPartialFormattedAddress(lang_code);

        String area_1 = pp.getArea("area_1",lang_code);

        String street_1 = pp.getStreetValue("street_1",lang_code);
        String street_1_name= pp.getStreetName("street_1",lang_code);
        String street_1_number = pp.getStreetNumber("street_1",lang_code);


        String street_2 = pp.getStreetValue("street_2",lang_code);
        String street_2_name= pp.getStreetName("street_2",lang_code);
        String street_2_number = pp.getStreetNumber("street_2",lang_code);


        boolean fmt_flag = isNotNull(fmt_address) && fmt_address.length() <= 1000 && hasNoSpecialChar(fmt_address);

        boolean area_1_flag = isNull(area_1) || (Objects.equals(pp.getAreaTag("area_1", lang_code), area_tag.get("area_1")) && hasNoSpecialChar(area_1) && area_1.length() <= 300);

        boolean street_1_flag = isNull(street_1) ||(Objects.equals(pp.getStreetTag("street_1",lang_code),street_tag.get("street_1")) && hasNoSpecialChar(street_1) && street_1.length() <= 500);
        boolean street_1_name_flag = isNull(street_1_name) || ( street_1_name.length() <= 300 && hasNoSpecialChar(street_1_name));
        boolean street_1_number_flag = isNull(street_1_number) || (street_1_number.length() <= 30 && hasNoSpecialChar(street_1_number));


        boolean street_2_flag = isNull(street_2) ||(Objects.equals(pp.getStreetTag("street_2",lang_code),street_tag.get("street_2")) && hasNoSpecialChar(street_2) && street_2.length() <= 500);
        boolean street_2_name_flag = isNull(street_2_name) || ( street_2_name.length() <= 300 && hasNoSpecialChar(street_2_name));
        boolean street_2_number_flag = isNull(street_2_number) || (street_2_number.length() <= 30 && hasNoSpecialChar(street_2_number));

        if (!fmt_flag)
            pp.getDebug_info().getHealth_check().add("fmt error " + fmt_address);
        if (!area_1_flag)
            pp.getDebug_info().getHealth_check().add("area_1 error " + area_1);
        if (!street_1_flag)
            pp.getDebug_info().getHealth_check().add("street_1 error " + street_1);
        if (!street_1_name_flag)
            pp.getDebug_info().getHealth_check().add("street_1_name error " + street_1_name);
        if (!street_1_number_flag)
            pp.getDebug_info().getHealth_check().add("street_1_number error " + street_1_number);
        if (!street_2_flag)
            pp.getDebug_info().getHealth_check().add("street_2 error " + street_2);
        if (!street_2_name_flag)
            pp.getDebug_info().getHealth_check().add("street_2_name error " + street_2_name);
        if (!street_2_number_flag)
            pp.getDebug_info().getHealth_check().add("street_2_number error " + street_2_number);
        return fmt_flag && street_1_flag && street_1_name_flag && street_1_number_flag && street_2_flag && street_2_name_flag && street_2_number_flag;
    }

    private static boolean is_location_info_valid(PPSchema pp, TraceMsg traceMsg){
        Set<String> error_code_set = traceMsg.error_code_set;
        boolean location_flag = !error_code_set.contains("LATITUDE OR LONGITUDE IS NULL") && !error_code_set.contains("No Division Found") && !error_code_set.contains("CALL RGC ERROR");
        if (error_code_set.contains("LATITUDE OR LONGITUDE IS NULL"))
            pp.getDebug_info().getHealth_check().add("coordinate_null error");
        if (error_code_set.contains("No Division Found") || error_code_set.contains("CALL RGC ERROR"))
            pp.getDebug_info().getHealth_check().add("coordinate_out_of_bound error");
        return location_flag;}
}
