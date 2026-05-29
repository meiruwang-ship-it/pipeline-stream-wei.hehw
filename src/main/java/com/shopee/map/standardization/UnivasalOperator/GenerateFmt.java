package com.shopee.map.standardization.UnivasalOperator;

import com.shopee.map.aggregate.RecallPPProcessFunction;
import com.shopee.map.filter.filterUtils;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.java.tuple.Tuple2;

import java.util.*;
import java.util.stream.Collectors;

import static com.shopee.map.filter.filterUtils.isNotNull;
import static com.shopee.map.utils.CommonUtil.*;

public class GenerateFmt {

    public static Tuple2<String, String> generateFmt(PPSchema pp) {
        String region = pp.getAdmin_info().getAdmin_division().getRegion();
        if (region.equals(Region.TH) || region.equals(Region.TH_RISK))
            return generateFmtTH(pp);
        else if (region.equals(Region.VN) || region.equals(Region.VN_RISK))
            return generateFmtVN(pp);
        else if (region.equals(Region.PH))
            return generateFmtPH(pp);
        else if (region.equals(Region.MY))
            return generateFmtMY(pp);
        else if (region.equals(Region.ID) || region.equals(Region.ID_RISK))
            return generateFmtID(pp);
        else if (region.equals(Region.BR))
            return generateFmtBR(pp);
        else if (region.equals(Region.TW))
            return generateFmtTW(pp);
        else if (region.equals(Region.SG))
            return generateFmtSG(pp);

        return null;
    }

    // 更新pp的pfmt和fmt, 如果use_addresss_as_fmt为yes, 则更新pp的pfmt和fmt
    // 支持编辑平台
    public static void updatePpAddress(PPSchema pp, Map<String, String> address_component, String lang_code, TraceMsg traceMsg) {
        if (address_component.getOrDefault("use_address_as_fmt", "no").toLowerCase(Locale.ROOT).equals("yes")) {
            traceMsg.addEvent("update_pp_pfmt_and_fmt", "use_address_as_fmt: yes");
            String ad2 = pp.GetAdmin2();
            String ad3 = pp.GetAdmin3();
            String ad4 = pp.GetAdmin4();
            String zipcode = pp.getZipcode();
            String adminToFind = ad3;

            String region = pp.getAdmin_info().getAdmin_division().getRegion();
            if (region.equals(Region.TH))
            {
                adminToFind = ad2;
            }    
            else if (region.equals(Region.VN))
            {
                adminToFind = ad3;
                if (StringUtils.isBlank(adminToFind)) {
                    adminToFind = ad2;
                }
            }   
            else if (region.equals(Region.PH))
            {
                adminToFind = ad4;
                if (StringUtils.isBlank(adminToFind)) {
                    adminToFind = ad3;
                }
                if (StringUtils.isBlank(adminToFind)) {
                    adminToFind = ad2;
                }
            }   
            else if (region.equals(Region.MY))
            {
                adminToFind = ad4;
                if (StringUtils.isBlank(adminToFind)) {
                    adminToFind = ad3;
                }
                if (StringUtils.isBlank(adminToFind)) {
                    adminToFind = zipcode;
                }
                if (StringUtils.isBlank(adminToFind)) {
                    adminToFind = ad2;
                }
            } 
            else if (region.equals(Region.ID))
            {
                adminToFind = ad3;
                if (StringUtils.isBlank(adminToFind)) {
                    adminToFind = ad2;
                }
            }   
            else if (region.equals(Region.BR))
            {
                adminToFind = ad2;
            }   
            else if (region.equals(Region.SG))
            {
                adminToFind = "Singapore";
            }   
            
            String raw_address = address_component.get("raw_address");
            String pfmt = "";
            // 从raw_address中找到adminToFind, 返回adminToFind之前的部分
            // 目前编辑平台页面支持
            if (StringUtils.isNotBlank(raw_address) && StringUtils.isNotBlank(adminToFind)) {
                String raw_address_1 = raw_address.toLowerCase(Locale.ROOT);
                String adminToFind_1 = adminToFind.toLowerCase(Locale.ROOT).trim();
                int idx = raw_address_1.indexOf(adminToFind_1);
                if (idx > 0) {
                    pfmt = raw_address.substring(0, idx).trim();
                    // 删掉pfmt最后面的逗号
                    if (pfmt.endsWith(",")) {
                        pfmt = pfmt.substring(0, pfmt.length() - 1).trim();
                    }
                }
            }

            String old_pfmt = pp.getAddress_info().getPartial_formatted_address().get(lang_code);
            String old_fmt = pp.getAddress_info().getFormatted_address().get(lang_code);


            traceMsg.addEvent("update_pp_pfmt_and_fmt", "old_pfmt: " + old_pfmt + ", old_fmt: " + old_fmt + ", new_pfmt: " + pfmt);
            pp.getExtra_info().put("update_pp_pfmt_and_fmt", "old_pfmt: " + old_pfmt + ", old_fmt: " + old_fmt + ", new_pfmt: " + pfmt);
            
            pp.getAddress_info().getFormatted_address().put(lang_code, raw_address);
            pp.getAddress_info().getPartial_formatted_address().put(lang_code, pfmt);
            pp.getExtra_info().put("use_addresss_as_fmt", "yes");
        } else {
            pp.getExtra_info().put("use_addresss_as_fmt", "no");
        }
        return;
    }

    private static Tuple2<String, String> generateFmtSG(PPSchema pp) {
        final String lang_code = "en";
        String zipcode = pp.getZipcode();
        String street_1 = pp.getStreetValue("street_1", lang_code);

        String building_number = pp.getAddress_info().getAddress_component().getBuilding_number();
        String room_number = pp.getAddress_info().getAddress_component().getRoom_number();
        String floor_number = pp.getAddress_info().getAddress_component().getFloor_number();
        String poi_name = pp.getPoiName(lang_code);

        // 处理 partial_formatted_address（不包含 Singapore 和 zipcode）
        StringBuilder partial_address = new StringBuilder();

        if (StringUtils.isNotBlank(poi_name)) {
            partial_address.append(poi_name).append(", ");
        }
        if (StringUtils.isNotBlank(building_number)) {
            partial_address.append(building_number).append(" ");
        }
        if (StringUtils.isNotBlank(street_1)) {
            partial_address.append(street_1).append(", ");
        }
        if (StringUtils.isNotBlank(floor_number)) {
            partial_address.append("#").append(floor_number);
            if (StringUtils.isNotBlank(room_number)) {
                partial_address.append("-").append(room_number);
            }
        } else if (StringUtils.isNotBlank(room_number)) {
            // 如果 floor_number 为空但 room_number 不为空
            partial_address.append(room_number).append(" ");
        }

        String partial_formatted_address = partial_address.toString().trim();

        // 处理完整的 formatted_address（包含 Singapore 和 zipcode）
        StringBuilder full_address = new StringBuilder(partial_formatted_address);
        full_address.append(" ").append("Singapore");
        if (StringUtils.isNotBlank(zipcode)) {
            full_address.append(" ").append(zipcode);
        }

        String formatted_address = full_address.toString().trim();

        // 如果partial_address以逗号结尾，去掉partial_address最后面的逗号
        if (partial_formatted_address.endsWith(",")) {
            partial_formatted_address = partial_formatted_address.substring(0, partial_formatted_address.length() - 1).trim();
        }



        return Tuple2.of(formatted_address, partial_formatted_address);
    }

    private static Tuple2<String, String> generateFmtBR(PPSchema pp) {
        final String lang_code = "pt";
        String ad1 = pp.GetAdmin1();
        String ad2 = pp.GetAdmin2();
        String ad3 = pp.GetAdmin3();

        String street = pp.getStreetValue("street_1",lang_code);
        String poi_name = pp.getPoiName(lang_code);

        String building_number = pp.getBuildingNumber();
        String floor_number = pp.getFloorNumber();
        String house_number = pp.getHouseNumber();
        String zipcode = pp.getZipcode();

        String poi_street = (poi_name + " " + street).trim();

        String[] building_floor_ad3_list = {building_number,floor_number,ad3};
        building_floor_ad3_list = Arrays.stream(building_floor_ad3_list).filter(StringUtils::isNotBlank).toArray(String[]::new);
        String building_floor_ad3 = String.join("-",building_floor_ad3_list);

        String ad2_ad1 = ad2 + "-" + ad1;

        String[] formatted_address_components = {poi_name,street, house_number, building_floor_ad3, ad2_ad1, zipcode,"Brasil"};
        String[] partial_formatted_address_components = {poi_name,street, house_number, building_floor_ad3};

        formatted_address_components = Arrays.stream(formatted_address_components).filter(StringUtils::isNotBlank).toArray(String[]::new);
        partial_formatted_address_components = Arrays.stream(partial_formatted_address_components).filter(StringUtils::isNotBlank).toArray(String[]::new);

        String formatted_address = String.join(", ", formatted_address_components);
        String partial_formatted_address = String.join(", ", partial_formatted_address_components);
        return Tuple2.of(formatted_address, partial_formatted_address);
    }

    private static Tuple2<String, String> generateFmtTW(PPSchema pp) {
        String formatted_address = "";
        String partial_formatted_address = "";
        final String lang_code = Region.getLangCode(Region.TW);
        String zipcode = pp.getZipcode();
        String ad1 = pp.GetAdmin1();
        String ad2 = pp.GetAdmin2();
        String area_1 = pp.getArea("area_1", lang_code);
        String area_2 = pp.getArea("area_2", lang_code);
        String area_3 = pp.getArea("area_3", lang_code);
        String street_1_value = pp.getStreetValue("street_1",lang_code);
        String street_2_value = pp.getStreetValue("street_2",lang_code);
        String street_3_value = pp.getStreetValue("street_3",lang_code);
        String street_4_value = pp.getStreetValue("street_4",lang_code);

        String poi_name = pp.getPoiName(lang_code);

        String building_number = pp.getBuildingNumber();
        String floor_number = pp.getFloorNumber();
        String house_number = pp.getHouseNumber();
        String room_number = pp.getRoomNumber();

        String room_num_view = "";
        if ("".equals(room_number)) {
            room_num_view = "";
        }else {
            room_num_view = "之" + room_number;
        }

        String poi_name_view = "";
        if ("".equals(poi_name)) {
            poi_name_view = "";
        }else {
            poi_name_view = "(" + poi_name + ")";
        }

        if (CommonUtil.IsNumericForTW(room_number)) {
            // 情况1 当room_number识别为纯数字（阿拉伯或中文数字）
            partial_formatted_address = area_1 + area_2 + street_1_value + area_3 + street_2_value + street_3_value + street_4_value + house_number + building_number + floor_number + room_num_view + poi_name_view;
            formatted_address = zipcode + " " + ad1 + ad2 + partial_formatted_address.trim();
        } else {
            // 情况2 当room_number识别为非纯数字（阿拉伯或中文数字）
            partial_formatted_address = area_1 + area_2 + street_1_value + area_3 + street_2_value + street_3_value + street_4_value + house_number + building_number + floor_number + room_number + poi_name_view;
            formatted_address = zipcode + " " + ad1 + ad2 + partial_formatted_address.trim();
        }
        return Tuple2.of(formatted_address.trim(), partial_formatted_address.trim());
    }

    public static Tuple2<String, String> generateFmtID (PPSchema pp) {
        final String lang_code = "id";
        String poi_name = pp.getPoiName(lang_code);
        String jalan_name = pp.getStreetName("street_1",lang_code);
        String jalan_number = pp.getStreetNumber("street_1",lang_code);
        String jalan = ((StringUtils.isNotBlank(jalan_name) ? jalan_name : "") + " " + (StringUtils.isNotBlank(jalan_number)? jalan_number:"")).trim();

        String gang_name = pp.getStreetName("street_2",lang_code);
        String gang_number = pp.getStreetNumber("street_2",lang_code);

        String gang = ((isNotNull(gang_name) ? gang_name : "") + " " + (isNotNull(gang_number)? gang_number:"")).trim();

        String block = pp.getArea("area_3",lang_code);
        String house_number = pp.getHouseNumber();
        String rt = pp.getArea("area_2",lang_code);
        String rw = pp.getArea("area_1",lang_code);

        String street_part = ((StringUtils.isNotBlank(jalan)?jalan:"") + " " + (StringUtils.isNotBlank(gang)?gang:"")).trim();
        String block_part = isNotNull(block)? "Blok " +  block : "";
        String house_number_part = isNotNull(house_number) ? "No. " + house_number : "" ;

        String street_block_house_com = street_part;
        if (isNotNull(block_part))
            street_block_house_com += " " + block_part;
        if (isNotNull(house_number_part))
            street_block_house_com += " " + house_number_part;
        street_block_house_com = street_block_house_com.trim();

        String rt_rw = "";

        if (StringUtils.isNotBlank(rt)) {
            rt_rw = "RT." + rt;
            if (StringUtils.isNotBlank(rw))
                rt_rw += "/RW." + rw;
        } else if (StringUtils.isNotBlank(rw)) {
            rt_rw += "/RW." + rw;
        }

        String admin_division_1 = pp.GetAdmin1();
        String zipcode = pp.getZipcode();

        if (StringUtils.isNotBlank(zipcode))
            admin_division_1 += " " + zipcode;
        String admin_division_2 = pp.GetAdmin2();
        String admin_division_3 = pp.GetAdmin3();
        String admin_division_4 = pp.GetAdmin4();
        String admin_division_5 = pp.GetAdmin5();
        String country = "Indonesia";
        String[] partial_fmt_components = {poi_name,street_block_house_com,rt_rw,admin_division_5,admin_division_4};
        String[] fmt_components = {poi_name,street_block_house_com,rt_rw,admin_division_5,admin_division_4,admin_division_3,admin_division_2,admin_division_1,country};
        partial_fmt_components = Arrays.stream(partial_fmt_components).filter(StringUtils::isNotBlank).toArray(String[]::new);
        fmt_components = Arrays.stream(fmt_components).filter(StringUtils::isNotBlank).toArray(String[]::new);
        String partial_fmt = String.join(", ", partial_fmt_components).trim();
        String fmt = String.join(", ", fmt_components).trim();
        return  Tuple2.of(fmt, partial_fmt);
    }

    private static Tuple2<String, String> generateFmtMY(PPSchema pp) {
        final String lang_code = "ms";
        String zipcode = pp.getZipcode();
        String ad1 = pp.GetAdmin1();
        String ad2 = pp.GetAdmin2();
        String ad3 = pp.GetAdmin3();
        String ad4 = pp.GetAdmin4();
        String ad5 = pp.GetAdmin5();

        String area_1 = pp.getArea("area_1", lang_code);

        String street_1 = pp.getStreetValue("street_1", lang_code);
        String street_2 = pp.getStreetValue("street_2", lang_code);

        String building_number = pp.getAddress_info().getAddress_component().getBuilding_number();
        String room_number = pp.getAddress_info().getAddress_component().getRoom_number();
        String house_number = pp.getAddress_info().getAddress_component().getHouse_number();
        String floor_number = pp.getAddress_info().getAddress_component().getFloor_number();

        String poi = pp.getPoiName(lang_code);

        String area_1_floor_number_room_number = String.join("-", Arrays.stream(new String[]{area_1, floor_number, room_number}).filter(StringUtils::isNotBlank).toArray(String[]::new));

        String[] formatted_address_components = {poi, area_1_floor_number_room_number, house_number, street_2, street_1, ad5, ad4, zipcode, ad3, ad2, ad1,"Malaysia"};
        String[] partial_formatted_address_components = {poi, area_1_floor_number_room_number, house_number, street_2, street_1, ad5};

        formatted_address_components = Arrays.stream(formatted_address_components).filter(StringUtils::isNotBlank).toArray(String[]::new);
        partial_formatted_address_components = Arrays.stream(partial_formatted_address_components).filter(StringUtils::isNotBlank).toArray(String[]::new);

        String formatted_address = String.join(", ", formatted_address_components);
        String partial_formatted_address = String.join(", ", partial_formatted_address_components);
        return Tuple2.of(formatted_address, partial_formatted_address);
    }


    private static Tuple2<String, String> generateFmtTH(PPSchema pp) {
        final String lang_code = "th";
        String zipcode = pp.getZipcode();
        String ad1 = pp.GetAdmin1();
        String ad2 = pp.GetAdmin2();
        String ad3 = pp.GetAdmin3();

        String village = (pp.getAreaNumber("area_1", lang_code) + " " + pp.getArea("area_1", lang_code)).trim();

        String road = pp.getStreetValue("street_1", lang_code);
        String yaek = pp.getStreetValue("street_3", lang_code);
        String soi = pp.getStreetValue("street_2", lang_code);
        String trok = pp.getStreetValue("street_4", lang_code);

        String building_number = pp.getAddress_info().getAddress_component().getBuilding_number();
        String room_number = pp.getAddress_info().getAddress_component().getRoom_number();
        String house_number = pp.getAddress_info().getAddress_component().getHouse_number();
        String floor_number = pp.getAddress_info().getAddress_component().getFloor_number();
        String poi = pp.getPoiName(lang_code);
        String[] formatted_address_components = {poi, house_number, room_number, floor_number, building_number, village, trok, soi, yaek, road, ad3, ad2, ad1, zipcode, "ประเทศไทย"};
        String[] partial_formatted_address_components = {poi, house_number, room_number, floor_number, building_number, village, trok, soi, yaek, road, ad3};

        formatted_address_components = Arrays.stream(formatted_address_components).filter(StringUtils::isNotBlank).toArray(String[]::new);
        partial_formatted_address_components = Arrays.stream(partial_formatted_address_components).filter(StringUtils::isNotBlank).toArray(String[]::new);

        String formatted_address = String.join(" ", formatted_address_components);
        String partial_formatted_address = String.join(" ", partial_formatted_address_components);
        return Tuple2.of(formatted_address, partial_formatted_address);
    }

    private static Tuple2<String, String> generateFmtVN(PPSchema pp) {
        final String lang_code = "vi";
        String zipcode = pp.getZipcode();
        String ad1 = pp.GetAdmin1();
        String ad2 = pp.GetAdmin2();
        String ad3 = pp.GetAdmin3();
        String street = pp.getStreetValue("street_1", lang_code);
        String alley = pp.getStreetValue("street_2", lang_code);
        String stree_1_name = pp.getStreetName("street_1", lang_code);
        String stree_1_number = pp.getStreetNumber("street_1", lang_code);
        String source = pp.getCommon_info().getSource_name();
        Map<String, String> extra_info = pp.getExtra_info();

        String neighborhood = pp.getArea("area_1", lang_code);
        String group = pp.getArea("area_2", lang_code);
        String lot = pp.getArea("area_3", lang_code);
        String block = pp.getArea("area_4", lang_code);
        String poi = pp.getPoiName(lang_code);
        String building_number = pp.getAddress_info().getAddress_component().getBuilding_number();
        String room_number = pp.getAddress_info().getAddress_component().getRoom_number();
        String house_number = pp.getAddress_info().getAddress_component().getHouse_number();
        String floor_number = pp.getAddress_info().getAddress_component().getFloor_number();
        String zipcode_ad1 = (zipcode + " " + ad1).trim();
        String group_neighborhood = (group + " " + neighborhood).trim();
        String alley_street;
        // vn here源存在house_number被误切位street_number的情况，若两者一致，fmt使用street_name拼接,避免重复
        if (source.equals(AccessUtil.Here) && extra_info.containsKey("is_here_streetnumber_repeat")){
            alley_street = (alley + " " + stree_1_name).trim();
        }
        else alley_street = (alley + " " + street).trim();

        String house_block_lot = StringUtils.isNotBlank(block) ? (house_number + " " + block + " " + lot).trim() : (house_number + " " + lot).trim();

        String room_floor = (room_number + " " + floor_number).trim();
        String[] formatted_address_components = {room_floor, building_number, poi, house_block_lot, alley_street, group_neighborhood, ad3, ad2, zipcode_ad1, "Việt Nam"};
        String[] partial_formatted_address_components = {room_floor, building_number, poi, house_block_lot, alley_street, group_neighborhood};
        formatted_address_components = Arrays.stream(formatted_address_components).filter(StringUtils::isNotBlank).toArray(String[]::new);
        partial_formatted_address_components = Arrays.stream(partial_formatted_address_components).filter(StringUtils::isNotBlank).toArray(String[]::new);
        String formatted_address = String.join(", ", formatted_address_components);
        String partial_formatted_address = String.join(", ", partial_formatted_address_components);
        if (StringUtils.isBlank(partial_formatted_address) && StringUtils.isNotBlank(pp.getExtra_info().get("describe"))){
            partial_formatted_address = pp.getExtra_info().get("describe");
            formatted_address = partial_formatted_address + ", " + formatted_address;
        }

        return Tuple2.of(formatted_address, partial_formatted_address);
    }

    private static Tuple2<String, String> generateFmtPH(PPSchema pp) {
//        if (pp.getCommon_info().getSource_name().equals(AccessUtil.GoogleCrawler)){
//            return generateFmtPHgoogleCrawler(pp);
//        }

        final String lang_code = "ph";
        String poiName = pp.getPoiName(lang_code);
        String zipcode = pp.getZipcode();
        String ad1 = pp.GetAdmin1();
        String ad2 = pp.GetAdmin2();
        String ad3 = pp.GetAdmin3();
        String ad4 = pp.GetAdmin4();

        String area_1 = pp.getArea("area_1", lang_code);
        String area_2 = pp.getArea("area_2", lang_code);
        String area_3 = pp.getArea("area_3", lang_code);
        String area_4 = pp.getArea("area_4", lang_code);
        String houseNumber = pp.getHouseNumber();
        String roomNumber = pp.getRoomNumber();
        String floorNumber = pp.getFloorNumber();

        String street_1 = pp.getStreetValue("street_1", lang_code);
        // region写死，和老pipeline对齐
        String region = "Philippines";



        String num_info = (roomNumber + " " + floorNumber).trim();
        String[] house_ele = {area_4, houseNumber, street_1};
        List<String> house_ele_list = Arrays.stream(house_ele).filter(StringUtils::isNotBlank).collect(Collectors.toList());
        String house_info = String.join(" ", house_ele_list);
//        String house_info = (area_4+" "+houseNumber+" "+street_1).trim();
        String[] area_ele = {area_3, area_2, area_1};
        List<String> area_ele_list = Arrays.stream(area_ele).filter(StringUtils::isNotBlank).collect(Collectors.toList());
        String area_info = String.join(" ", area_ele_list);
//        String area_info = (area_3+" "+area_2+" "+area_1).trim();
        String ad1_info = (zipcode + " " + ad1).trim();

        String[] fmt_ele = {num_info, poiName, house_info, area_info, ad4, ad3, ad2, ad1_info, region};
        List<String> fmt_ele_list = Arrays.stream(fmt_ele).filter(StringUtils::isNotBlank).collect(Collectors.toList());
//        String[] pfmt_ele = {num_info,poiName,house_info,area_info,ad4};  // 对比版本
        String[] pfmt_ele = {num_info, poiName, house_info, area_info};  // 正式版本
        List<String> pfmt_ele_list = Arrays.stream(pfmt_ele).filter(StringUtils::isNotBlank).collect(Collectors.toList());

        String fmt = String.join(", ", fmt_ele_list);
        String pfmt = String.join(", ", pfmt_ele_list);

        if (StringUtils.isNotBlank(pfmt)) {
            String is_desc = pp.getExtra_info().getOrDefault("is_desc", "");
            String describe = pp.getExtra_info().getOrDefault("desc_detail", "");
            if ((is_desc.equals("" + true)) && describe.length() > 0) {
                describe = describe.replace("(", "");
                describe = describe.replace(")", "");
                describe = describe.trim();
                describe = "(" + describe + ")";
                String new_pfmt = pfmt + " " + describe;
                String new_fmt = fmt.replace(pfmt, new_pfmt.trim());
                return new Tuple2<>(new_fmt, new_pfmt);
            }
        }
        return new Tuple2<>(fmt, pfmt);
    }

    private static Tuple2<String, String> generateFmtPHgoogleCrawler(PPSchema pp) {
        final String lang_code = "ph";
        String zipcode = pp.getZipcode();
        String ad1 = pp.GetAdmin1();
        String ad2 = pp.GetAdmin2();
        String ad3 = pp.GetAdmin3();
        String ad4 = pp.GetAdmin4();

        // region写死，和老pipeline对齐
        String region = "Philippines";

        String rawAddress = pp.getRawAddress();

        ArrayList<String> rawAddressEles = Arrays.stream(rawAddress.split(", ")).collect(Collectors.toCollection(ArrayList::new));
        List<String> userawAddressEles = rawAddressEles.subList(0, rawAddressEles.size() - 3);

        ArrayList<String> removeEles = new ArrayList<>();
        for (int i = 0; i < userawAddressEles.size(); i++) {
            if (ad1.toLowerCase(Locale.ROOT).contains(userawAddressEles.get(i).toLowerCase()) ||
                    ad2.toLowerCase(Locale.ROOT).contains(userawAddressEles.get(i).toLowerCase()) ||
                    ad3.toLowerCase(Locale.ROOT).contains(userawAddressEles.get(i).toLowerCase()) ||
                    ad4.toLowerCase(Locale.ROOT).contains(userawAddressEles.get(i).toLowerCase())){
                removeEles.add(userawAddressEles.get(i));
            }
        }
        for (String removeEle : removeEles) {
            userawAddressEles.remove(removeEle);
        }
        
        String usefulAddress = String.join(", ", userawAddressEles);
        String ad1_info = (zipcode + " " + ad1).trim();

        String[] fmt_ele = {usefulAddress, ad4, ad3, ad2, ad1_info, region};
        List<String> fmt_ele_list = Arrays.stream(fmt_ele).filter(StringUtils::isNotBlank).collect(Collectors.toList());
        String fmt = String.join(", ", fmt_ele_list);

        return Tuple2.of(fmt,usefulAddress);
    }

    public static void main(String[] args) {
//        String jsonstr = "{\"pp_id\":\"5eMYoDGAwzI6DZKOWK\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"ok\\\",\\\"host\\\":\\\"address-ner-my-6025100002-576b594fbc-qcqth\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"selangor\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"ulu Langat\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"ampang\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"block\\\",\\\"target_value\\\":\\\"block G\\\",\\\"original_value\\\":\\\"blok G\\\",\\\"confidence\\\":0.99,\\\"start\\\":0,\\\"end\\\":2,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"jalan\\\",\\\"target_value\\\":\\\"jalan Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"original_value\\\":\\\"jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"confidence\\\":0.93,\\\"start\\\":6,\\\"end\\\":16,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"jalan_name\\\",\\\"target_value\\\":\\\"jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"original_value\\\":\\\"jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\\\",\\\"confidence\\\":0.93,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"\\\"}}\",\"ods_id\":\"ba7bb_0c96968f1429e0f94dc2dcf4cbf97b8b4455b6658e3fd104f03fdd056dc8384e\"},\"common_info\":{\"confidence\":18,\"copyright\":true,\"source_name\":\"user\",\"source_version\":\"20230720-1431\"},\"poi_info\":{\"name_info\":{\"name\":{\"ms\":\"poi\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"ms\":\"Block G, Jalan Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di, Pandan Indah, 55100, Ampang, Ulu Langat, Selangor, Malaysia\"},\"partial_formatted_address\":{\"ms\":\"Block G, Jalan Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"ms\":{\"value\":\"area1\",\"lang_code\":\"ms\",\"area_number\":\"\",\"tag\":\"block\"}}},\"street_info\":{\"street_1\":{\"ms\":{\"street_name\":\"Jln Pandan Indah 6/1 ( Tangga Kedua. Tolong Sangkut Di\",\"lang_code\":\"ms\",\"street_number\":\"\",\"tag\":\"jalan\",\"value\":\"street1\"}},\"street_2\":{\"ms\":{\"street_name\":\"\",\"lang_code\":\"ms\",\"street_number\":\"\",\"tag\":\"lorong\",\"value\":\"street2\"}}},\"building_number\":\"building_number\",\"house_number\":\"house_number\",\"floor_number\":\"\",\"room_number\":\"room_number\",\"others\":{}},\"raw_address\":[{\"value\":\"Blok G Indah Cempaka Apartment, Jln Pandan Indah 6/1 (Tangga kedua. Tolong sangkut di grill saje TQ)\",\"lang_code\":\"ms\"}]},\"admin_info\":{\"zipcode\":[\"zipcode\"],\"admin_division\":{\"region\":\"MY\",\"admin_division_1\":{\"value\":\"ad1\"},\"admin_division_2\":{\"value\":\"ad2\"},\"admin_division_3\":{\"value\":\"ad3\"},\"admin_division_4\":{\"value\":\"ad4\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":18,\"lat\":3.1354310999999546,\"lon\":101.74847120000001},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"d84039f9-f659-48c6-b278-4ec1261a319a\"],\"health_check\":[],\"ctime\":1689835729311,\"mtime\":1689835729311,\"message_type\":\"new_poi\",\"version\":\"20230720-1431\"}}";
//        String jsonstr = "{\"pp_id\":\"48TWLXVgvDc5GM0lZq\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"admin_division_1\":\"\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-tw-15602300002-f6b65d9bb-fjtst\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"新北市\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"淡水區\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"新北市\\\",\\\"original_value\\\":\\\"新北市\\\",\\\"confidence\\\":0.8,\\\"start\\\":5,\\\"end\\\":8,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"淡水區\\\",\\\"original_value\\\":\\\"淡水區\\\",\\\"confidence\\\":0.8,\\\"start\\\":8,\\\"end\\\":11,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"21號\\\",\\\"original_value\\\":\\\"21號\\\",\\\"confidence\\\":0.98,\\\"start\\\":18,\\\"end\\\":21,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"floor\\\",\\\"target_value\\\":\\\"21f\\\",\\\"original_value\\\":\\\"21f\\\",\\\"confidence\\\":0.99,\\\"start\\\":21,\\\"end\\\":24,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"room\\\",\\\"target_value\\\":\\\"1\\\",\\\"original_value\\\":\\\"1\\\",\\\"confidence\\\":0.99,\\\"start\\\":25,\\\"end\\\":26,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"lane\\\",\\\"target_value\\\":\\\"113巷\\\",\\\"original_value\\\":\\\"113巷\\\",\\\"confidence\\\":0.95,\\\"start\\\":14,\\\"end\\\":18,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"road\\\",\\\"target_value\\\":\\\"大忠街\\\",\\\"original_value\\\":\\\"大忠街\\\",\\\"confidence\\\":0.9,\\\"start\\\":11,\\\"end\\\":14,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"road_name\\\",\\\"target_value\\\":\\\"大忠街\\\",\\\"original_value\\\":\\\"大忠街\\\",\\\"confidence\\\":0.9,\\\"start\\\":11,\\\"end\\\":14,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"新北市淡水區大忠街113巷21號21F之1\\\",\\\"rest_info\\\":[[\\\"2\\\",0.0],[\\\"5\\\",1.0],[\\\"1\\\",2.0],[\\\"台\\\",3.0],[\\\"灣\\\",4.0],[\\\"之\\\",24.0]]}}\",\"ods_id\":\"2d706_google_d888a0ea0a71372ac3c12f94c361733e8242e02a500adc56a6da1a8e5c0fc0d3\",\"admin_division_4\":\"\",\"completeness_type\":\"4\",\"admin_division_2\":\"\",\"admin_division_3\":\"\",\"raw_address\":\"251台灣新北市淡水區大忠街113巷21號21f 之 1\"},\"common_info\":{\"confidence\":60,\"copyright\":true,\"source_name\":\"google\",\"source_version\":\"tw_google_testv11\"},\"poi_info\":{\"name_info\":{\"name\":{\"tw\":\"poi_name\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"tw\":\"251 新北市淡水區大忠街113巷21號21f1\"},\"partial_formatted_address\":{\"tw\":\"大忠街113巷21號21f1\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"tw\":{\"value\":\"area_1\",\"lang_code\":\"tw\",\"area_number\":\"\",\"tag\":\"village\"}},\"area_3\":{\"tw\":{\"value\":\"area_3\",\"lang_code\":\"tw\",\"area_number\":\"\",\"tag\":\"area\"}},\"area_2\":{\"tw\":{\"value\":\"area_2\",\"lang_code\":\"tw\",\"area_number\":\"\",\"tag\":\"neighborhood\"}}},\"street_info\":{\"street_1\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"1\",\"tag\":\"street\",\"value\":\"street_1\"}},\"street_3\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"\",\"tag\":\"alley\",\"value\":\"street_3\"}},\"street_2\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"\",\"tag\":\"lane\",\"value\":\"street_2\"}},\"street_4\":{\"tw\":{\"street_name\":\"\",\"lang_code\":\"tw\",\"street_number\":\"\",\"tag\":\"sub_alley\",\"value\":\"street_4\"}}},\"building_number\":\"building_number\",\"house_number\":\"house_number\",\"floor_number\":\"floor_number\",\"room_number\":\"room_number\",\"others\":{}},\"raw_address\":[{\"value\":\"251台灣新北市淡水區大忠街113巷21號21f 之 1\",\"lang_code\":\"tw\"}]},\"admin_info\":{\"zipcode\":[\"zipcode\"],\"admin_division\":{\"region\":\"TW\",\"admin_division_1\":{\"value\":\"admin_division_1\"},\"admin_division_2\":{\"value\":\"admin_division_2\"},\"admin_division_3\":{\"value\":\"\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":60,\"lat\":25.1779214,\"lon\":121.4473829},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"1ecbce7c-5cdc-4e56-a90f-6a2aa555e8c5\"],\"health_check\":[],\"ctime\":1727256648521,\"mtime\":1727256648521,\"message_type\":\"new_poi\",\"version\":\"tw_google_testv11\"}}";
//        PPSchema ppSchema = GsonUtil.GsonToBean(jsonstr, PPSchema.class);
//        System.out.println("fmt = " + generateFmtTW(ppSchema).f0);
//        System.out.println("pfmt = " + generateFmtTW(ppSchema).f1);
        String j = "{\"pp_id\":\"98PHXA1OyBsV5kkRPD\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"admin_division_1\":\"\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-un-20660800005-676cb986f9-g4dm6\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"south luzon\\\",\\\"original_value\\\":\\\"South Luzon\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"albay\\\",\\\"original_value\\\":\\\"Albay\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"daraga\\\",\\\"original_value\\\":\\\"Daraga\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"anislag\\\",\\\"original_value\\\":\\\"Anislag\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"describe\\\",\\\"target_value\\\":\\\"3pf3 cqv\\\",\\\"original_value\\\":\\\"3pf3 cqv\\\",\\\"confidence\\\":0.59221,\\\"start\\\":0,\\\"end\\\":2,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"ah26\\\",\\\"original_value\\\":\\\"ah26\\\",\\\"confidence\\\":0.38927,\\\"start\\\":3,\\\"end\\\":4,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"ah\\\",\\\"original_value\\\":\\\"ah26\\\",\\\"confidence\\\":0.38927,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_number\\\",\\\"target_value\\\":\\\"26\\\",\\\"original_value\\\":\\\"ah26\\\",\\\"confidence\\\":0.38927,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"albay\\\",\\\"original_value\\\":\\\"albay\\\",\\\"confidence\\\":0.75,\\\"start\\\":7,\\\"end\\\":8,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"daraga\\\",\\\"original_value\\\":\\\"daraga\\\",\\\"confidence\\\":0.9,\\\"start\\\":5,\\\"end\\\":6,\\\"source\\\":\\\"regex\\\"}],\\\"formatted_address\\\":\\\"Ah26, Anislag, Daraga, Albay, South Luzon Philippines\\\",\\\"rest_info\\\":[[\\\"philippines\\\",9.0]]}}\",\"desc_detail\":\"3pf3 cqv\",\"raw_addr_admin\":\"3PF3+CQV, AH26, Daraga, Albay, Philippines Albay South Luzon\",\"is_desc\":\"true\",\"zipcode_updated\":\"old zipcode: , new zipcode: 4501\",\"ods_id\":\"32c39_474ab145c581eb390333534d90f158ccf7dac43e002701562642eb3af3d48e64\",\"parsed_ner_result\":\"\",\"admin_division_4\":\"\",\"completeness_type\":\"1\",\"admin_division_2\":\"\",\"raw_address\":\"3PF3+CQV, AH26, Daraga, Albay, Philippines\",\"admin_division_3\":\"\"},\"common_info\":{\"confidence\":60,\"copyright\":true,\"source_name\":\"google\",\"source_version\":\"20250116-2017google\"},\"poi_info\":{\"name_info\":{\"name\":{\"ph\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"ph\":\"Ah26 (3pf3 cqv), Anislag, Daraga, Albay, 4501 South Luzon, Philippines\"},\"partial_formatted_address\":{\"ph\":\"Ah26 (3pf3 cqv)\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"subdivision\"}},\"area_4\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"block\"}},\"area_3\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"zone\"}},\"area_2\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"purok\"}}},\"street_info\":{\"street_1\":{\"ph\":{\"street_name\":\"\",\"lang_code\":\"ph\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"Ah26\"}}},\"building_number\":\"\",\"house_number\":\"\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"3PF3+CQV, AH26, Daraga, Albay, Philippines\",\"lang_code\":\"ph\"}]},\"admin_info\":{\"zipcode\":[\"4501\"],\"admin_division\":{\"region\":\"PH\",\"admin_division_1\":{\"value\":\"South Luzon\"},\"admin_division_2\":{\"value\":\"Albay\"},\"admin_division_3\":{\"value\":\"Daraga\"},\"admin_division_4\":{\"value\":\"Anislag\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":60,\"lat\":13.0736082,\"lon\":123.7044242},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"1fb63c30-488f-4395-89d2-ef7a12be2066\"],\"health_check\":[],\"ctime\":1737029910886,\"mtime\":1737029910886,\"message_type\":\"new_poi\",\"version\":\"20250116-2017google\"}}";
        j = "{\"pp_id\":\"e7PHL4rKBliXR4ooV8\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"raw_addr_admin\":\"no. 132-d otero avenue mabayuan olongapo city Zambales North Luzon\",\"admin_division_1\":\"North Luzon\",\"ner_result_json\":\"{\\\"err_num\\\":0,\\\"err_msg\\\":\\\"OK\\\",\\\"host\\\":\\\"address-ner-un-20660800005-676cb986f9-ltd9b\\\",\\\"result\\\":{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"north luzon\\\",\\\"original_value\\\":\\\"North Luzon\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"zambales\\\",\\\"original_value\\\":\\\"Zambales\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"olongapo city\\\",\\\"original_value\\\":\\\"Olongapo City\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"mabayuan\\\",\\\"original_value\\\":\\\"Mabayuan\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"zipcode\\\",\\\"target_value\\\":\\\"2200\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"building\\\",\\\"target_value\\\":\\\"No. 132-d\\\",\\\"original_value\\\":\\\"no. 132-d\\\",\\\"confidence\\\":0.99115,\\\"start\\\":0,\\\"end\\\":2,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street\\\",\\\"target_value\\\":\\\"otero Avenue\\\",\\\"original_value\\\":\\\"otero avenue\\\",\\\"confidence\\\":0.96832,\\\"start\\\":2,\\\"end\\\":4,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"street_name\\\",\\\"target_value\\\":\\\"otero Avenue\\\",\\\"original_value\\\":\\\"otero avenue\\\",\\\"confidence\\\":0.96832,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"olongapo city\\\",\\\"original_value\\\":\\\"olongapo city\\\",\\\"confidence\\\":0.9,\\\"start\\\":5,\\\"end\\\":7,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"Barangay mabayuan\\\",\\\"original_value\\\":\\\"mabayuan\\\",\\\"confidence\\\":0.98567,\\\"start\\\":4,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"No. 132-D Otero Avenue, Mabayuan, Olongapo City, Zambales, 2200 North Luzon Philippines\\\",\\\"rest_info\\\":[]}}\",\"ods_id\":\"fe77c_1673938134_2022-10-22105678333\",\"parsed_ner_result\":\"\",\"admin_division_4\":\"Mabayuan\",\"completeness_type\":\"4\",\"admin_division_2\":\"Zambales\",\"raw_address\":\"no. 132-d otero avenue mabayuan olongapo city\",\"admin_division_3\":\"Olongapo City\"},\"common_info\":{\"confidence\":18,\"copyright\":true,\"source_name\":\"user\",\"source_version\":\"20250117-1443user\"},\"poi_info\":{\"name_info\":{\"name\":{\"ph\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"ph\":\"No. 132-D Otero Avenue , Mabayuan, Olongapo City, Zambales, 2200 North Luzon, Philippines\"},\"partial_formatted_address\":{\"ph\":\"No. 132-D Otero Avenue \"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"subdivision\"}},\"area_4\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"block\"}},\"area_3\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"zone\"}},\"area_2\":{\"ph\":{\"value\":\"\",\"lang_code\":\"ph\",\"area_number\":\"\",\"tag\":\"purok\"}}},\"street_info\":{\"street_1\":{\"ph\":{\"street_name\":\"\",\"lang_code\":\"ph\",\"street_number\":\"\",\"tag\":\"street\",\"value\":\"Otero Avenue\"}}},\"building_number\":\"\",\"house_number\":\"No. 132-D\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{}},\"raw_address\":[{\"value\":\"no. 132-d otero avenue mabayuan olongapo city\",\"lang_code\":\"ph\"}]},\"admin_info\":{\"zipcode\":[\"2200\"],\"admin_division\":{\"region\":\"PH\",\"admin_division_1\":{\"value\":\"North Luzon\"},\"admin_division_2\":{\"value\":\"Zambales\"},\"admin_division_3\":{\"value\":\"Olongapo City\"},\"admin_division_4\":{\"value\":\"Mabayuan\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":18,\"lat\":14.850361824035645,\"lon\":120.28730773925781}},\"debug_info\":{\"trace_id\":[\"e7266157-abde-4140-b7e5-b5209d6b547d\"],\"health_check\":[],\"ctime\":1737131202947,\"mtime\":1737131202947,\"message_type\":\"update_aggregate\",\"version\":\"20250117-1443user\"}}";
        PPSchema ppSchema = GsonUtil.GsonToBean(j, PPSchema.class);
        Tuple2<String, String> stringStringTuple2 = generateFmt(ppSchema);
        System.out.println("" + stringStringTuple2);
        System.out.println("" + false);
    }
}