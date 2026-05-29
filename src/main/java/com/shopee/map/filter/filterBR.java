package com.shopee.map.filter;

import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.RgcUtil;
import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static com.shopee.map.filter.filterUtils.*;
import static com.shopee.map.utils.AccessUtil.Here;
import static com.shopee.map.utils.AccessUtil.TomTom;

public class filterBR {

    private static final String lang_code = "pt";


    private static final Map<String,String> street_tag = new HashMap<String,String>(){{
        put("street_1","street");
    }};

    protected static boolean filter (PPSchema pp, TraceMsg traceMsg){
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
        boolean ad1_flag = isNotNull(ad1) && br_admin_hierarchy.containsKey(ad1);
        boolean ad2_flag = isNotNull(ad2) && ad1_flag && br_admin_hierarchy.get(ad1).contains(ad2);
        String zipcode = pp.getZipcode();
        zipcode = zipcode.replace("-","");

        boolean admin_hierarchy_flag = br_admin_hierarchy.containsKey(ad1) && br_admin_hierarchy.get(ad1).contains(ad2);

        boolean zipcode_flag = isNull(zipcode) || ((zipcode.length() == 7 || zipcode.length() == 8) && StringUtils.isNumeric(zipcode));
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
        String street = pp.getStreetName("street_1", lang_code);
        String street_number = pp.getStreetNumber("street_1", lang_code);
        String raw_address = pp.getRawAddress();
        String source_name = pp.getCommon_info().getSource_name();
        boolean fmt_flag = isNotNull(fmt_address) && fmt_address.length() <= 1000 && hasNoSpecialChar(fmt_address);

        boolean street_flag = isNull(street) || (street.length() <= 300 && hasNoSpecialChar(street) && street_tag.get("street_1").equals(pp.getStreetTag("street_1",lang_code)));
        boolean street_number_flag = isNull(street_number) || (street_number.length() <= 300 && hasNoSpecialChar(street_number) && street_tag.get("street_1").equals(pp.getStreetTag("street_1",lang_code)));
        boolean raw_address_flag = (isNull(raw_address) && (Here.equals(source_name) || TomTom.equals(source_name))) || raw_address.length() < 1000;

        if (!fmt_flag)
            pp.getDebug_info().getHealth_check().add("fmt error " + fmt_address);
        if (!street_flag)
            pp.getDebug_info().getHealth_check().add("street name error " + street);
        if (!street_number_flag)
            pp.getDebug_info().getHealth_check().add("street number error " + street_number);
        if (!raw_address_flag)
            pp.getDebug_info().getHealth_check().add("raw address error " + raw_address);
        return fmt_flag && street_flag && street_number_flag && raw_address_flag;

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

}
