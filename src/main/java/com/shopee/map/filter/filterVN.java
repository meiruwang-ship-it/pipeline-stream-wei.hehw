package com.shopee.map.filter;

import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.shopee.map.filter.filterUtils.*;
import static org.junit.jupiter.api.Assertions.fail;

public class filterVN {

    private static final String lang_code = "vi";

    private static final Map<String,String> area_tag = new HashMap<String,String>(){{
        put("area_1","neighborhood");
        put("area_2","group");
        put("area_3","lot");
        put("area_4","block");
    }};
    private static final Map<String,String> street_tag = new HashMap<String,String>(){{
        put("street_1","street");
        put("street_2","alley");
    }};

    protected static boolean filter (PPSchema pp, TraceMsg traceMsg){
        boolean common_value_check = common_value_check(pp);

        // 父子点数据仅做common_value_check
        String source_name = pp.getCommon_info().getSource_name();
        if (source_name.equals(AccessUtil.ParentChild)){
            return common_value_check;
        }
        boolean admin_division_valid = is_admin_division_valid(pp, traceMsg);
        boolean poi_info_valid = is_poi_info_valid(pp);
        boolean address_info_valid = is_address_info_valid(pp);
        boolean location_info_valid = is_location_info_valid(pp,traceMsg);
        boolean is_need_to_filter = is_pp_need_to_filter(pp, traceMsg);
        boolean is_contains_deleted_reason = is_contains_deleted_reason(pp, traceMsg);
        //todo 加入admin校验 生产环境！
        return common_value_check && address_info_valid && admin_division_valid && poi_info_valid && location_info_valid
                && !is_need_to_filter && is_contains_deleted_reason;
    }
    private static boolean common_value_check(PPSchema pp){
        String pp_id = pp.getPp_id();
        int place_type = pp.getPlace_type();

        long ctime = pp.getDebug_info().getCtime();
        long mtime = pp.getDebug_info().getMtime();
        String source_name = pp.getCommon_info().getSource_name();
        int confidence = pp.getCommon_info().getConfidence();
        boolean pp_id_flag = isNotNull(pp_id);


        boolean grab_gc_flag = !(pp.getCommon_info().getSource_name().equals(AccessUtil.GrabCrawler) && pp.getExtra_info().get("ods_id").substring(6).startsWith("RG."));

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
        if (!grab_gc_flag)
            pp.getDebug_info().getHealth_check().add("grab_gc error "+ confidence);
        return pp_id_flag && place_type_flag && ctime_flag && mtime_flag && source_flag && confidence_flag && grab_gc_flag;
    }

    private static boolean is_admin_division_valid(PPSchema pp, TraceMsg traceMsg){
        String admin1 = pp.GetAdmin1();
        String admin2 = pp.GetAdmin2();
        String admin3 = pp.GetAdmin3();
        
        // 检查zipcode是否有效
        boolean zipcode_flag = isNull(pp.getZipcode()) || ((pp.getZipcode().length() == 5 || pp.getZipcode().length() == 6) && StringUtils.isNumeric(pp.getZipcode()));
        boolean ad1_flag = isNotNull(admin1);
        boolean ad2_flag = isNotNull(admin2);
        boolean ad3_flag = isNull(admin3); // admin3应该为空
        boolean admin_hierarchy_flag = ad1_flag && ad2_flag ? vn_admin_hierarchy_new.containsKey(admin1) && vn_admin_hierarchy_new.get(admin1).contains(admin2) : false;
        
        if (!ad1_flag) {
            pp.getDebug_info().getHealth_check().add("ad1 null error "+ admin1);
            traceMsg.addEvent("ad1_check_failed", "ad1: " + admin1);
        }
        if (!ad2_flag) {
            pp.getDebug_info().getHealth_check().add("ad2 null error "+ admin2);
            traceMsg.addEvent("ad2_check_failed", "ad2: " + admin2);
        }
        if (!ad3_flag) {
            pp.getDebug_info().getHealth_check().add("ad3 not null error " + admin3);
            traceMsg.addEvent("ad3_check_failed", "ad3: " + admin3);
        }
        if (!admin_hierarchy_flag) {
            pp.getDebug_info().getHealth_check().add("admin_hierarchy error");
            traceMsg.addEvent("admin_hierarchy_check_failed", "admin_hierarchy: " + admin_hierarchy_flag);
        }
        if (!zipcode_flag) {
            pp.getDebug_info().getHealth_check().add("zipcode error "+ pp.getZipcode());
            traceMsg.addEvent("zipcode_check_failed", "zipcode: " + pp.getZipcode());
        }
        
        return ad1_flag && ad2_flag && ad3_flag && admin_hierarchy_flag && zipcode_flag;

    }

    private static boolean is_poi_info_valid(PPSchema pp){
        String poi_name = pp.getPoiName(lang_code);
        int place_type = pp.getPlace_type();
        boolean poi_flag = (isNull(poi_name) && place_type == 1) || (place_type == 0 && isNotNull(poi_name) && hasNoSpecialChar(poi_name) && poi_name.length() <= 300);
        if (!poi_flag)
            pp.getDebug_info().getHealth_check().add("poi error " + poi_name);
        return poi_flag;
    }

    private static boolean is_address_info_valid(PPSchema pp){
        String fmt_address = pp.getFormattedAddress(lang_code);
        String partial_fmt_address = pp.getPartialFormattedAddress(lang_code);


        String street_name = pp.getStreetName("street_1",lang_code);
        String street_number = pp.getStreetNumber("street_1",lang_code);

        String alley  = pp.getStreetValue("street_2", lang_code);

        String neighborhood = pp.getArea("area_1", lang_code);
        String group = pp.getArea("area_2", lang_code);
        String lot = pp.getArea("area_3", lang_code);
        String block = pp.getArea("area_4", lang_code);

        boolean fmt_flag = isNotNull(fmt_address) && fmt_address.length() <= 1000 && hasNoSpecialChar(fmt_address);
        boolean partial_fmt_flag = isNotNull(partial_fmt_address) && partial_fmt_address.length() <= 1000 && hasNoSpecialChar(partial_fmt_address);

        boolean neighborhood_flag = isNull(neighborhood) ||
                (Objects.equals(pp.getAreaTag("area_1", lang_code), area_tag.get("area_1")) &&
                        neighborhood.length() <= 300 &&
                        hasNoSpecialChar(neighborhood));

        boolean group_flag = isNull(group) ||
                (Objects.equals(pp.getAreaTag("area_2", lang_code), area_tag.get("area_2")) &&
                        group.length() <= 300 &&
                        hasNoSpecialChar(group));

        boolean lot_flag = isNull(lot) ||
                (Objects.equals(pp.getAreaTag("area_3", lang_code), area_tag.get("area_3")) &&
                        lot.length() <= 300 &&
                        hasNoSpecialChar(lot));

        boolean block_flag = isNull(block) ||
                (Objects.equals(pp.getAreaTag("area_3", lang_code), area_tag.get("area_3")) &&
                        block.length() <= 300 &&
                        hasNoSpecialChar(block));

        boolean street_name_flag = isNull(street_name) || (
                Objects.equals(pp.getStreetTag("street_1", lang_code), street_tag.get("street_1"))
                        && street_name.length() <= 300
                        && hasNoSpecialChar(street_name));
        boolean street_number_flag = isNull(street_number) || (street_number.length() <= 30 && hasNoSpecialChar(street_number));

        boolean alley_flag = isNull(alley) || (
                Objects.equals(pp.getStreetTag("street_2", lang_code), street_tag.get("street_2"))
                        && alley.length() <= 300
                        && hasNoSpecialChar(alley));

        if (!fmt_flag)
            pp.getDebug_info().getHealth_check().add("fmt error " + fmt_address);
        if (!partial_fmt_flag)
            pp.getDebug_info().getHealth_check().add("partial_fmt error " + partial_fmt_address);
        if (!street_name_flag)
            pp.getDebug_info().getHealth_check().add("street_name error " + street_name);
        if (!street_number_flag)
            pp.getDebug_info().getHealth_check().add("street_number error " + street_number);
        if (!alley_flag)
            pp.getDebug_info().getHealth_check().add("alley error " + alley);
        if (!neighborhood_flag)
            pp.getDebug_info().getHealth_check().add("neighborhood error " + neighborhood);
        if (!group_flag)
            pp.getDebug_info().getHealth_check().add("group error " + group);
        if (!lot_flag)
            pp.getDebug_info().getHealth_check().add("lot error " + lot);
        if (!block_flag)
            pp.getDebug_info().getHealth_check().add("block error " + block);

        return fmt_flag && partial_fmt_flag && street_name_flag && street_number_flag && alley_flag && neighborhood_flag && group_flag && lot_flag && block_flag;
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

    //     检查pp是否在hbase黑名单中，如果存在于黑名单中，则需要过滤掉该pp，并在extra中记录过滤的原因
    private static boolean is_pp_need_to_filter(PPSchema pp, TraceMsg traceMsg){
        String filter_reason = PPHbase.readFromVNPPToFilterTable(pp.getId(), traceMsg);
        if (filter_reason != null && !"".equals(filter_reason)) {
            traceMsg.addEvent("pp_need_to_filter_by_hbase_list", "reason: " + filter_reason);
            pp.getExtra_info().put("filtered_by_black_list", "filter reason: " + filter_reason);
            pp.getDebug_info().getHealth_check().add("filtered_by_black_list");
            return true;
        }
        traceMsg.addEvent("pp_not_need_to_filter_by_hbase_list", "reason: " + filter_reason);
        return false;

    }
    // pipeline 3.0-VN内部源增量数据修改坐标 https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
    // 检查pp是否包含该键名，如若包含则为hengmiao哥判断为需要删除的数据
    private static boolean is_contains_deleted_reason(PPSchema pp, TraceMsg traceMsg){
        Boolean deleted_reason_flag = true;
        if (pp.getExtra_info().containsKey("deleted_reason")) {
            deleted_reason_flag = false;
            // 将删除原因写入日志
            traceMsg.addEvent("deleted_reason", pp.getExtra_info().get("deleted_reason"));
        }
        
        return deleted_reason_flag;
    }


    public static void main(String[] args) {
        String s1 = "{\"pp_id\":\"66VN4rjLNJc6q7wBle\",\"is_deleted\":false,\"place_type\":0,\"extra_info\":{\"completeness_type\":\"5\",\"ods_id\":\"f9VNzk7JGET0Alwxyx_vip\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"ok\\\",\\\"host\\\":\\\"address-ner-vn-3914900007-5bf6f4f746-7m48q\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"tp. Hồ Chí Minh\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"quận 4\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"phường 15\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"nguyễn Tất Thành\\\",\\\"original_value\\\":\\\"nguyễn Tất Thành\\\",\\\"confidence\\\":0.86,\\\"start\\\":7,\\\"end\\\":10,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"nguyễn Tất Thành\\\",\\\"original_value\\\":\\\"nguyễn Tất Thành\\\",\\\"confidence\\\":0.86,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"place_name\\\",\\\"target_value\\\":\\\"đại Học Nguyễn Tất Thành\\\",\\\"original_value\\\":\\\"đại Học Nguyễn Tất Thành\\\",\\\"confidence\\\":0.86,\\\"start\\\":0,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"số 300a\\\",\\\"original_value\\\":\\\"300a\\\",\\\"confidence\\\":0.5,\\\"start\\\":6,\\\"end\\\":7,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"\\\"}}\"},\"common_info\":{\"confidence\":99,\"copyright\":true,\"source_name\":\"vip_mining\",\"source_version\":\"20230707-1442\"},\"poi_info\":{\"name_info\":{\"name\":{\"vi\":\"Đại Học Nguyễn Tất Thành\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"vi\":\"Đại Học Nguyễn Tất Thành, Số 300a, Nguyễn Tất Thành, Phường 15, Quận 4, TP. Hồ Chí Minh, Việt Nam\"},\"partial_formatted_address\":{\"vi\":\"Đại Học Nguyễn Tất Thành, Số 300a, Nguyễn Tất Thành\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_4\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"block\"}},\"area_3\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"lot\"}},\"area_2\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"group\"}},\"area_1\":{\"vi\":{\"value\":\"\",\"lang_code\":\"vi\",\"area_number\":\"\",\"tag\":\"neighborhood\"}}},\"street_info\":{\"street_1\":{\"vi\":{\"street_name\":\"Nguyễn Tất Thành\",\"lang_code\":\"vi\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"Nguyễn Tất Thành\"}},\"street_2\":{\"vi\":{\"street_name\":\"\",\"lang_code\":\"vi\",\"street_number\":\"\",\"tag\":\"alley\",\"value\":\"\"}}},\"building_number\":\"\",\"house_number\":\"Số 300a\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"đại học nguyễn tất thành, 300a nguyễn tất thành\",\"lang_code\":\"vi\"}]},\"admin_info\":{\"zipcode\":[\"\"],\"admin_division\":{\"region\":\"VN\",\"admin_division_1\":{\"value\":\"TP. Hồ Chí Minh\"},\"admin_division_2\":{\"value\":\"Quận 4\"},\"admin_division_3\":{\"value\":\"Phường 15\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":99,\"lat\":10.761099815368652,\"lon\":106.70970153808594},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"4008c041-2288-452a-a8f7-6344f5ac8eef\",\"14689b73-976d-44fb-8cc0-1f9021ccf520\",\"a13a8ce1-163e-488d-a71d-3c95b5737884\"],\"health_check\":[\"ad1 error TP. Hồ Chí Minh\",\"ad2 error Quận 4\",\"ad3 error Phường 15\"],\"ctime\":1688744045385,\"mtime\":1721186207569,\"message_type\":\"refresh\",\"version\":\"20230707-1442\"}}";

        String s = "    \"{\\\"pp_id\\\":\\\"66VN4rjLNJc6q7wBle\\\",\\\"is_deleted\\\":false,\\\"place_type\\\":0,\\\"extra_info\\\":{\\\"completeness_type\\\":\\\"5\\\",\\\"ods_id\\\":\\\"f9VNzk7JGET0Alwxyx_vip\\\",\\\"ner_result_json\\\":\\\"{\\\\\\\"err_num\\\\\\\":0,\\\\\\\"err_msg\\\\\\\":\\\\\\\"ok\\\\\\\",\\\\\\\"host\\\\\\\":\\\\\\\"address-ner-vn-3914900007-5bf6f4f746-7m48q\\\\\\\",\\\\\\\"result\\\\\\\":{\\\\\\\"entities\\\\\\\":[{\\\\\\\"type\\\\\\\":\\\\\\\"admin_division_1\\\\\\\",\\\\\\\"target_value\\\\\\\":\\\\\\\"tp. Hồ Chí Minh\\\\\\\",\\\\\\\"confidence\\\\\\\":1.0,\\\\\\\"start\\\\\\\":-1,\\\\\\\"end\\\\\\\":-1,\\\\\\\"source\\\\\\\":\\\\\\\"input\\\\\\\"},{\\\\\\\"type\\\\\\\":\\\\\\\"admin_division_2\\\\\\\",\\\\\\\"target_value\\\\\\\":\\\\\\\"quận 4\\\\\\\",\\\\\\\"confidence\\\\\\\":1.0,\\\\\\\"start\\\\\\\":-1,\\\\\\\"end\\\\\\\":-1,\\\\\\\"source\\\\\\\":\\\\\\\"input\\\\\\\"},{\\\\\\\"type\\\\\\\":\\\\\\\"admin_division_3\\\\\\\",\\\\\\\"target_value\\\\\\\":\\\\\\\"phường 15\\\\\\\",\\\\\\\"confidence\\\\\\\":1.0,\\\\\\\"start\\\\\\\":-1,\\\\\\\"end\\\\\\\":-1,\\\\\\\"source\\\\\\\":\\\\\\\"input\\\\\\\"},{\\\\\\\"type\\\\\\\":\\\\\\\"street\\\\\\\",\\\\\\\"target_value\\\\\\\":\\\\\\\"nguyễn Tất Thành\\\\\\\",\\\\\\\"original_value\\\\\\\":\\\\\\\"nguyễn Tất Thành\\\\\\\",\\\\\\\"confidence\\\\\\\":0.86,\\\\\\\"start\\\\\\\":7,\\\\\\\"end\\\\\\\":10,\\\\\\\"source\\\\\\\":\\\\\\\"model\\\\\\\"},{\\\\\\\"type\\\\\\\":\\\\\\\"street_name\\\\\\\",\\\\\\\"target_value\\\\\\\":\\\\\\\"nguyễn Tất Thành\\\\\\\",\\\\\\\"original_value\\\\\\\":\\\\\\\"nguyễn Tất Thành\\\\\\\",\\\\\\\"confidence\\\\\\\":0.86,\\\\\\\"start\\\\\\\":-1,\\\\\\\"end\\\\\\\":-1,\\\\\\\"source\\\\\\\":\\\\\\\"model\\\\\\\"},{\\\\\\\"type\\\\\\\":\\\\\\\"place_name\\\\\\\",\\\\\\\"target_value\\\\\\\":\\\\\\\"đại Học Nguyễn Tất Thành\\\\\\\",\\\\\\\"original_value\\\\\\\":\\\\\\\"đại Học Nguyễn Tất Thành\\\\\\\",\\\\\\\"confidence\\\\\\\":0.86,\\\\\\\"start\\\\\\\":0,\\\\\\\"end\\\\\\\":5,\\\\\\\"source\\\\\\\":\\\\\\\"model\\\\\\\"},{\\\\\\\"type\\\\\\\":\\\\\\\"house_number\\\\\\\",\\\\\\\"target_value\\\\\\\":\\\\\\\"số 300a\\\\\\\",\\\\\\\"original_value\\\\\\\":\\\\\\\"300a\\\\\\\",\\\\\\\"confidence\\\\\\\":0.5,\\\\\\\"start\\\\\\\":6,\\\\\\\"end\\\\\\\":7,\\\\\\\"source\\\\\\\":\\\\\\\"regex\\\\\\\"}],\\\\\\\"formatted_address\\\\\\\":\\\\\\\"\\\\\\\"}}\\\"},\\\"common_info\\\":{\\\"confidence\\\":99,\\\"copyright\\\":true,\\\"source_name\\\":\\\"vip_mining\\\",\\\"source_version\\\":\\\"20230707-1442\\\"},\\\"poi_info\\\":{\\\"name_info\\\":{\\\"name\\\":{\\\"vi\\\":\\\"Đại Học Nguyễn Tất Thành\\\"},\\\"alias_name\\\":[]},\\\"category\\\":{\\\"value\\\":\\\"\\\",\\\"code\\\":\\\"\\\"}},\\\"address_info\\\":{\\\"formatted_address\\\":{\\\"vi\\\":\\\"Đại Học Nguyễn Tất Thành, Số 300a, Nguyễn Tất Thành, Phường 15, Quận 4, TP. Hồ Chí Minh, Việt Nam\\\"},\\\"partial_formatted_address\\\":{\\\"vi\\\":\\\"Đại Học Nguyễn Tất Thành, Số 300a, Nguyễn Tất Thành\\\"},\\\"alias_formatted_address\\\":[],\\\"address_component\\\":{\\\"area_info\\\":{\\\"area_4\\\":{\\\"vi\\\":{\\\"value\\\":\\\"\\\",\\\"lang_code\\\":\\\"vi\\\",\\\"area_number\\\":\\\"\\\",\\\"tag\\\":\\\"block\\\"}},\\\"area_3\\\":{\\\"vi\\\":{\\\"value\\\":\\\"\\\",\\\"lang_code\\\":\\\"vi\\\",\\\"area_number\\\":\\\"\\\",\\\"tag\\\":\\\"lot\\\"}},\\\"area_2\\\":{\\\"vi\\\":{\\\"value\\\":\\\"\\\",\\\"lang_code\\\":\\\"vi\\\",\\\"area_number\\\":\\\"\\\",\\\"tag\\\":\\\"group\\\"}},\\\"area_1\\\":{\\\"vi\\\":{\\\"value\\\":\\\"\\\",\\\"lang_code\\\":\\\"vi\\\",\\\"area_number\\\":\\\"\\\",\\\"tag\\\":\\\"neighborhood\\\"}}},\\\"street_info\\\":{\\\"street_1\\\":{\\\"vi\\\":{\\\"street_name\\\":\\\"Nguyễn Tất Thành\\\",\\\"lang_code\\\":\\\"vi\\\",\\\"street_number\\\":\\\"\\\",\\\"tag\\\":\\\"street\\\",\\\"value\\\":\\\"Nguyễn Tất Thành\\\"}},\\\"street_2\\\":{\\\"vi\\\":{\\\"street_name\\\":\\\"\\\",\\\"lang_code\\\":\\\"vi\\\",\\\"street_number\\\":\\\"\\\",\\\"tag\\\":\\\"alley\\\",\\\"value\\\":\\\"\\\"}}},\\\"building_number\\\":\\\"\\\",\\\"house_number\\\":\\\"Số 300a\\\",\\\"floor_number\\\":\\\"\\\",\\\"room_number\\\":\\\"\\\",\\\"others\\\":{}},\\\"raw_address\\\":[{\\\"value\\\":\\\"đại học nguyễn tất thành, 300a nguyễn tất thành\\\",\\\"lang_code\\\":\\\"vi\\\"}]},\\\"admin_info\\\":{\\\"zipcode\\\":[\\\"\\\"],\\\"admin_division\\\":{\\\"region\\\":\\\"VN\\\",\\\"admin_division_1\\\":{\\\"value\\\":\\\"TP. Hồ Chí Minh\\\"},\\\"admin_division_2\\\":{\\\"value\\\":\\\"Quận 4\\\"},\\\"admin_division_3\\\":{\\\"value\\\":\\\"Phường 15\\\"},\\\"admin_division_4\\\":{\\\"value\\\":\\\"\\\"},\\\"admin_division_5\\\":{\\\"value\\\":\\\"\\\"},\\\"admin_division_6\\\":{\\\"value\\\":\\\"\\\"},\\\"admin_division_7\\\":{\\\"value\\\":\\\"\\\"},\\\"admin_division_8\\\":{\\\"value\\\":\\\"\\\"}}},\\\"location_info\\\":{\\\"center\\\":{\\\"confidence\\\":99,\\\"lat\\\":10.761099815368652,\\\"lon\\\":106.70970153808594},\\\"geometry\\\":\\\"\\\"},\\\"debug_info\\\":{\\\"trace_id\\\":[\\\"4008c041-2288-452a-a8f7-6344f5ac8eef\\\",\\\"14689b73-976d-44fb-8cc0-1f9021ccf520\\\",\\\"a13a8ce1-163e-488d-a71d-3c95b5737884\\\"],\\\"health_check\\\":[\\\"ad1 error TP. Hồ Chí Minh\\\",\\\"ad2 error Quận 4\\\",\\\"ad3 error Phường 15\\\"],\\\"ctime\\\":1688744045385,\\\"mtime\\\":1721186207569,\\\"message_type\\\":\\\"refresh\\\",\\\"version\\\":\\\"20230707-1442\\\"}}\"\n";
        PPSchema ppSchema = GsonUtil.GsonToBean(s1, PPSchema.class);
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        filterVN.is_admin_division_valid(ppSchema, traceMsg);

        System.out.println(vn_official_ad1);
    }
}

