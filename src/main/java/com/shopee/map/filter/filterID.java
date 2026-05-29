package com.shopee.map.filter;

import com.google.common.reflect.TypeToken;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.directory.api.util.Strings;

import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static com.shopee.map.filter.filterUtils.*;
import static com.shopee.map.utils.AccessUtil.Here;
import static com.shopee.map.utils.AccessUtil.TomTom;

public class filterID {

    private static final String lang_code = "id";

    private static final Map<String,String> area_tag = new HashMap<String,String>(){{
        put("area_1","rw");
        put("area_2","rt");
        put("area_3","block");
    }};
    private static final Map<String,String> street_tag = new HashMap<String,String>(){{
        put("street_1","jalan");
        put("street_2","gang");
    }};

    protected static boolean filter (PPSchema pp, TraceMsg traceMsg){
        boolean common_value_check = common_value_check(pp);

        // 父子点数据仅做common_value_check
        String source_name = pp.getCommon_info().getSource_name();
        if (source_name.equals(AccessUtil.ParentChild)){return common_value_check;}

        boolean admin_division_valid = is_admin_division_valid(pp);
        boolean poi_info_valid = is_poi_info_valid(pp);
        boolean address_info_valid = is_address_info_valid(pp);
        boolean location_info_valid = is_location_info_valid(pp,traceMsg);
        boolean poi_filter_valid = is_poi_filter_valid(pp,traceMsg);
        return common_value_check && address_info_valid && admin_division_valid && poi_info_valid && location_info_valid && poi_filter_valid;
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
        String ad3 = pp.GetAdmin3();


        boolean ad1_flag = isNotNull(ad1) && id_official_ad1.contains(ad1.toUpperCase());
        boolean ad2_flag = isNotNull(ad2) && id_official_ad2.contains(ad2.toUpperCase());
        boolean ad3_flag = isNotNull(ad3) && id_official_ad3.contains(ad3.toUpperCase());

        boolean admin_hierarchy_flag = id_admin_hierarchy.containsKey(ad1.toUpperCase())
                && id_admin_hierarchy.get(ad1.toUpperCase()).containsKey(ad2.toUpperCase())
                &&  id_admin_hierarchy.get(ad1.toUpperCase()).get(ad2.toUpperCase()).contains(ad3.toUpperCase());

        boolean zipcode_flag = isNull(pp.getZipcode()) || (pp.getZipcode().length() == 5 && StringUtils.isNumeric(pp.getZipcode()));
        if (!ad1_flag)
            pp.getDebug_info().getHealth_check().add("ad1 error "+pp.GetAdmin1());
        if (!ad2_flag)
            pp.getDebug_info().getHealth_check().add("ad2 error "+pp.GetAdmin2());
        if (!ad3_flag)
            pp.getDebug_info().getHealth_check().add("ad3 error "+pp.GetAdmin3());
        if (!zipcode_flag)
            pp.getDebug_info().getHealth_check().add("zipcode error "+pp.getZipcode());
        if (!admin_hierarchy_flag)
            pp.getDebug_info().getHealth_check().add("admin_hierarchy error");

        return  ad1_flag && ad2_flag && ad3_flag && admin_hierarchy_flag && zipcode_flag;
    }

    private static boolean is_poi_info_valid(PPSchema pp){
        String poi_name = pp.getPoi_info().getName_info().getName().getOrDefault(lang_code, null);
        int place_type = pp.getPlace_type();
        boolean poi_flag = (isNull(poi_name) && place_type == 1) || (place_type == 0 && isNotNull(poi_name) && hasNoSpecialChar(poi_name) && poi_name.length() <= 300);
        if (!poi_flag)
            pp.getDebug_info().getHealth_check().add("poi error " + poi_name);
        return poi_flag;
    }

    private static boolean is_poi_filter_valid(PPSchema pp, TraceMsg traceMsg){
        try {
            String poi_name = pp.getPoiName(lang_code);
            if (Strings.isEmpty(poi_name)) {
                traceMsg.addEvent("poi_name_empty_in_is_poi_filter_valid", "poi_name is empty, skip filter poi");
                return true;
            }
            String poi_filter_info = pp.getExtra_info().getOrDefault("poi_filter_info", "");
            if (isNull(poi_filter_info)) {
                traceMsg.addEvent("pp_not_filtered_by_poi_filter", "poi_filter_info is null");
                pp.getDebug_info().getHealth_check().add("poi_filter_info is null");
                return false;
            }
            Map<String, String> poi_filter_info_map = GsonUtil.GsonToBean(poi_filter_info, Map.class);
            int filter_code = Integer.parseInt(poi_filter_info_map.getOrDefault("filter_code", "0"));
            if (filter_code == 2 || filter_code > 90) {
                traceMsg.addEvent("pp_filtered_by_poi_filter", "filter_code is 2, http error: " + poi_filter_info_map.getOrDefault("filter_reason", ""));
                pp.getDebug_info().getHealth_check().add("pp filtered by poi_filter, code is 2, filter_code: " + filter_code + ", filter_reason: " + poi_filter_info_map.getOrDefault("filter_reason", ""));
                return false;
            }
            traceMsg.addEvent("pp_not_filtered_by_poi_filter", "filter_code is 0, filter_reason: " + poi_filter_info_map.getOrDefault("filter_reason", ""));
            return true;
        } catch (Exception e) {
            traceMsg.addEvent("is_poi_filter_valid_exception", CommonUtil.getStackTrace(e));
            return true;
        }
        
    }

    private static boolean is_address_info_valid(PPSchema pp){
        String fmt_address = pp.getPartialFormattedAddress(lang_code);
        String rw = pp.getArea("area_1",lang_code);
        String rt = pp.getArea("area_2",lang_code);
        String block = pp.getArea("area_3", lang_code);
        String jalan = pp.getStreetName("street_1", lang_code);
        String jalan_number = pp.getStreetNumber("street_1", lang_code);
        String gang = pp.getStreetName("street_2", lang_code);
        String gang_number = pp.getStreetNumber("street_2", lang_code);
        String house_number = pp.getHouseNumber();
        String raw_address = pp.getRawAddress();
        String source_name = pp.getCommon_info().getSource_name();
        boolean fmt_flag = isNotNull(fmt_address) && fmt_address.length() <= 1000 && hasNoSpecialChar(fmt_address);
        boolean rw_flag = isNull(rw) || (area_tag.get("area_1").equals(pp.getAreaTag("area_1",lang_code)) && StringUtils.isNumeric(rw) && rw.length() <= 2);
        boolean rt_flag = isNull(rt) || (area_tag.get("area_2").equals(pp.getAreaTag("area_2",lang_code)) && StringUtils.isNumeric(rt) && rt.length() <= 2);
        boolean block_flag = isNull(block) || (area_tag.get("area_3").equals(pp.getAreaTag("area_3",lang_code)) && block.length() <= 10 && hasNoSpecialChar(block));
        boolean jalan_flag = isNull(jalan) || (jalan.length() <= 300 && hasNoSpecialChar(jalan) && street_tag.get("street_1").equals(pp.getStreetTag("street_1",lang_code)));
        boolean jalan_number_flag = isNull(jalan_number) || (jalan_flag && jalan_number.length() <=30 && hasNoSpecialChar(jalan_number));

        boolean gang_flag = isNull(gang) || (gang.length() <= 300 && hasNoSpecialChar(gang) && street_tag.get("street_2").equals(pp.getStreetTag("street_2",lang_code)));
        boolean gang_number_flag = isNull(gang_number) || (gang_flag && gang_number.length() <= 30 && hasNoSpecialChar(gang_number));
        boolean raw_address_flag = (isNull(raw_address) && (Here.equals(source_name) || TomTom.equals(source_name))) || raw_address.length() < 1000;

        if (!fmt_flag)
            pp.getDebug_info().getHealth_check().add("fmt error " + fmt_address);
        if (!rw_flag)
            pp.getDebug_info().getHealth_check().add("rw error " + rw);
        if (!rt_flag)
            pp.getDebug_info().getHealth_check().add("rt error " + rt);
        if (!block_flag)
            pp.getDebug_info().getHealth_check().add("block error " + block);
        if (!jalan_flag)
            pp.getDebug_info().getHealth_check().add("jalan name error " + jalan);
        if (!jalan_number_flag)
            pp.getDebug_info().getHealth_check().add("jalan number error " + jalan_number);
        if (!gang_flag)
            pp.getDebug_info().getHealth_check().add("gang error " + gang);
        if (!gang_number_flag)
            pp.getDebug_info().getHealth_check().add("gang number error " + gang_number);
        if (!raw_address_flag)
            pp.getDebug_info().getHealth_check().add("raw address error " + raw_address);
        return fmt_flag && rw_flag && rt_flag && block_flag && jalan_flag && jalan_number_flag && gang_flag && gang_number_flag && raw_address_flag;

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
