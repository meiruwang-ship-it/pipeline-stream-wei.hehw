package com.shopee.map.fusion;

import com.shopee.map.schema.*;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;

import static com.shopee.map.filter.filterUtils.isNotNull;

public class LabelCompletenessType {
    public static String label(InfoSchema index){
        String region = index.getAdmin_info().getAdmin_division().getRegion();
        String completeness_type = "0";
        if (Region.ID.equals(region))
            completeness_type = labelCompletenessTypeIDNew(index);
        else if (Region.TH.equals(region))
            completeness_type = labelCompletenessTypeTH(index);
        else if (Region.VN.equals(region))
            completeness_type = labelCompletenessTypeVN(index);
        else if (Region.PH.equals(region))
            completeness_type = labelCompletenessTypePH(index);
        else if (Region.MY.equals(region))
            completeness_type = labelCompletenessTypeMY(index);
        else if (Region.BR.equals(region)){
            completeness_type = labelCompletenessTypeBR(index);
        }else if (Region.TW.equals(region)){
            completeness_type = labelCompletenessTypeTW(index, TraceMsg.newStandardizationTraceMsg());
        }else if(Region.SG.equals(region)){
            completeness_type = labelCompletenessTypeSG(index, TraceMsg.newStandardizationTraceMsg());
        }
        return completeness_type;
    }

    public static String label(InfoSchema index, TraceMsg traceMsg){
        String region = index.getAdmin_info().getAdmin_division().getRegion();
        String completeness_type = "0";
        if (Region.ID.equals(region))
            completeness_type = labelCompletenessTypeIDNew(index);
        else if (Region.TH.equals(region))
            completeness_type = labelCompletenessTypeTH(index);
        else if (Region.VN.equals(region))
            completeness_type = labelCompletenessTypeVN(index);
        else if (Region.PH.equals(region))
            completeness_type = labelCompletenessTypePH(index);
        else if (Region.MY.equals(region))
            completeness_type = labelCompletenessTypeMY(index);
        else if (Region.BR.equals(region)){
            completeness_type = labelCompletenessTypeBR(index);
        }else if (Region.TW.equals(region)){
            completeness_type = labelCompletenessTypeTW(index, traceMsg);
        }else if (Region.SG.equals(region)){
            completeness_type = labelCompletenessTypeSG(index, traceMsg);
        }
        return completeness_type;
    }

    private static String labelCompletenessTypeSG(InfoSchema index, TraceMsg traceMsg) {
        final String lang_code = Region.getLangCode(Region.SG);
        String completeness_type = "0";
        boolean ad1_flag = StringUtils.isBlank(index.getAdmin1());
        boolean ad2_flag = StringUtils.isBlank(index.getAdmin2());
        if (!ad1_flag || !ad2_flag) {
            return completeness_type;
        }

        boolean poi_name_flag = StringUtils.isNotBlank(index.getPoiName(lang_code));
        boolean building_number_flag = StringUtils.isNotBlank(index.getBuildingNumber());
        boolean street_1_flag = StringUtils.isNotBlank(index.getStreetValue("street_1",lang_code));
        boolean floor_number_flag = StringUtils.isNotBlank(index.getFloorNumber());
        boolean room_number_flag = StringUtils.isNotBlank(index.getRoomNumber());

        boolean c5_1 = poi_name_flag && building_number_flag && street_1_flag && floor_number_flag && room_number_flag;
        boolean c5_2 = poi_name_flag && building_number_flag && street_1_flag && floor_number_flag;
        boolean c5_3 = poi_name_flag && building_number_flag && street_1_flag && room_number_flag;
        boolean c5_4 = poi_name_flag && building_number_flag && street_1_flag;
        if(c5_1) traceMsg.addEvent("ctype_5_1", "poi_name_flag && building_number_flag && street_1_flag && floor_number_flag && room_number_flag");
        if(c5_2) traceMsg.addEvent("ctype_5_2", "poi_name_flag && building_number_flag && street_1_flag && floor_number_flag");
        if(c5_3) traceMsg.addEvent("ctype_5_3", "poi_name_flag && building_number_flag && street_1_flag && room_number_flag");
        if(c5_4) traceMsg.addEvent("ctype_5_4", "poi_name_flag && building_number_flag && street_1_flag");

        boolean c4_1 = building_number_flag && street_1_flag && floor_number_flag && room_number_flag;
        boolean c4_2 = building_number_flag && street_1_flag && room_number_flag;
        boolean c4_3 = building_number_flag && street_1_flag && floor_number_flag;
        boolean c4_4 = building_number_flag && street_1_flag;
        boolean c4_5 = poi_name_flag && street_1_flag && floor_number_flag && room_number_flag;
        boolean c4_6 = poi_name_flag && street_1_flag && floor_number_flag;
        boolean c4_7 = poi_name_flag && street_1_flag && room_number_flag;
        boolean c4_8 = poi_name_flag && street_1_flag;
        if(c4_1) traceMsg.addEvent("ctype_4_1", "building_number_flag && street_1_flag && floor_number_flag && room_number_flag");
        if(c4_2) traceMsg.addEvent("ctype_4_2", "building_number_flag && street_1_flag && room_number_flag");
        if(c4_3) traceMsg.addEvent("ctype_4_3", "building_number_flag && street_1_flag && floor_number_flag");
        if(c4_4) traceMsg.addEvent("ctype_4_4", "building_number_flag && street_1_flag");
        if(c4_5) traceMsg.addEvent("ctype_4_5", "poi_name_flag && street_1_flag && floor_number_flag && room_number_flag");
        if(c4_6) traceMsg.addEvent("ctype_4_6", "poi_name_flag && street_1_flag && floor_number_flag");
        if(c4_7) traceMsg.addEvent("ctype_4_7", "poi_name_flag && street_1_flag && room_number_flag");
        if(c4_8) traceMsg.addEvent("ctype_4_8", "poi_name_flag && street_1_flag");

        boolean c3_1 = poi_name_flag && floor_number_flag && room_number_flag;
        boolean c3_2 = poi_name_flag && floor_number_flag;
        boolean c3_3 = poi_name_flag &&  room_number_flag;
        boolean c3_4 = poi_name_flag;
        boolean c3_5 = poi_name_flag && building_number_flag && floor_number_flag && room_number_flag;
        boolean c3_6 = poi_name_flag && building_number_flag && floor_number_flag;
        boolean c3_7 = poi_name_flag && building_number_flag && room_number_flag;
        boolean c3_8 = poi_name_flag && building_number_flag;
        if(c3_1) traceMsg.addEvent("ctype_3_1", "poi_name_flag && floor_number_flag && room_number_flag");
        if(c3_2) traceMsg.addEvent("ctype_3_2", "poi_name_flag && floor_number_flag");
        if(c3_3) traceMsg.addEvent("ctype_3_3", "poi_name_flag &&  room_number_flag");
        if(c3_4) traceMsg.addEvent("ctype_3_4", "poi_name_flag");
        if(c3_5) traceMsg.addEvent("ctype_3_5", "poi_name_flag && building_number_flag && floor_number_flag && room_number_fla");
        if(c3_6) traceMsg.addEvent("ctype_3_6", "poi_name_flag && building_number_flag && floor_number_flag");
        if(c3_7) traceMsg.addEvent("ctype_3_7", "building_number_flag && room_number_flag");
        if(c3_8) traceMsg.addEvent("ctype_3_8", "poi_name_flag && building_number_flag");

        boolean c2_1 = street_1_flag && floor_number_flag && room_number_flag;
        boolean c2_2 = street_1_flag && floor_number_flag;
        boolean c2_3 = street_1_flag && room_number_flag;
        if(c2_1) traceMsg.addEvent("ctype_2_1", "street_1_flag && floor_number_flag && room_number_flag");
        if(c2_2) traceMsg.addEvent("ctype_2_2", "street_1_flag && floor_number_flag");
        if(c2_3) traceMsg.addEvent("ctype_2_3", "c2_3 = street_1_flag && room_number_flag");

        boolean c1_1 = street_1_flag;
        if(c1_1) traceMsg.addEvent("ctype_1_1", "street_1_flag");

        if (c5_1 || c5_2 || c5_3 || c5_4) {
            completeness_type = "5";
        } else if (c4_1 || c4_2 || c4_3 || c4_4 || c4_5 || c4_6 || c4_7 || c4_8) {
            completeness_type = "4";
        } else if (c3_1 || c3_2 || c3_3 || c3_4 || c3_5 || c3_6 || c3_7 || c3_8) {
            completeness_type = "3";
        } else if (c2_1 || c2_2 || c2_3) {
            completeness_type = "2";
        } else if (c1_1) {
            completeness_type = "1";
        }

        return completeness_type;

    }

    private static String labelCompletenessTypeBR(InfoSchema index) {
        final String lang_code = "pt";
        String completeness_type = "0";
        String ad3 = index.getAdmin3();
        String poi = index.getPoiName(lang_code);
        String house_number = index.getHouseNumber();
        String street = index.getStreetValue("street_1",lang_code);

        if (StringUtils.isNotBlank(ad3) || StringUtils.isNotBlank(street))
            completeness_type = "3";
        if (StringUtils.isNotBlank(poi))
            completeness_type = "4";
        if (StringUtils.isNotBlank(street) && (StringUtils.isNotBlank(poi) || StringUtils.isNotBlank(house_number)))
            completeness_type = "5";
        return completeness_type;
    }

    private static String labelCompletenessTypeTW(InfoSchema index, TraceMsg traceMsg) {
        final String lang_code = Region.getLangCode(Region.TW);
        String completeness_type = "0";
        boolean ad1_flag = StringUtils.isNotBlank(index.getAdmin1());
        boolean ad2_flag = StringUtils.isNotBlank(index.getAdmin2());
        if (!ad1_flag || !ad2_flag) {
            return completeness_type;
        }

        boolean house_number_flag = StringUtils.isNotBlank(index.getHouseNumber());
        boolean poi_name_flag = StringUtils.isNotBlank(index.getPoiName(lang_code));
        boolean street_1_flag = StringUtils.isNotBlank(index.getStreetValue("street_1",lang_code));
        boolean street_2_flag = StringUtils.isNotBlank(index.getStreetValue("street_2",lang_code));
        boolean street_3_flag = StringUtils.isNotBlank(index.getStreetValue("street_3",lang_code));
        boolean street_4_flag = StringUtils.isNotBlank(index.getStreetValue("street_4",lang_code));
        boolean area_1_flag = StringUtils.isNotBlank(index.getArea("area_1", lang_code));
        boolean area_2_flag = StringUtils.isNotBlank(index.getArea("area_2", lang_code));
        boolean area_3_flag = StringUtils.isNotBlank(index.getArea("area_3", lang_code));
        boolean building_number_flag = StringUtils.isNotBlank(index.getBuildingNumber());

        boolean c5_1 = house_number_flag && (street_1_flag || street_2_flag) && (area_1_flag || area_2_flag);
        boolean c5_2 = poi_name_flag && house_number_flag && (street_1_flag||street_2_flag) && (area_1_flag || area_2_flag);
        boolean c5_3 = poi_name_flag && house_number_flag &&  (street_1_flag || street_2_flag);
        boolean c5_4 = poi_name_flag && house_number_flag && (area_1_flag || area_2_flag);
        boolean c5_5 = poi_name_flag && (street_1_flag || street_2_flag) && (area_1_flag || area_2_flag);
        if(c5_1) traceMsg.addEvent("ctype_5_1", "house_number_flag && (street_1_flag || street_2_flag) && (area_1_flag || area_2_flag)");
        if(c5_2) traceMsg.addEvent("ctype_5_2", "poi_name_flag && house_number_flag && (street_1_flag||street_2_flag) && (area_1_flag || area_2_flag)");
        if(c5_3) traceMsg.addEvent("ctype_5_3", "poi_name_flag && house_number_flag &&  (street_1_flag || street_2_flag)");
        if(c5_4) traceMsg.addEvent("ctype_5_4", "poi_name_flag && house_number_flag && (area_1_flag || area_2_flag)");
        if(c5_5) traceMsg.addEvent("ctype_5_5", "poi_name_flag && (street_1_flag || street_2_flag) && (area_1_flag || area_2_flag)");

        boolean c4_1 = house_number_flag && (street_1_flag || street_2_flag);
        boolean c4_2 = poi_name_flag && (street_1_flag || street_2_flag);
        if(c4_1) traceMsg.addEvent("ctype_4_1", "house_number_flag && (street_1_flag || street_2_flag)");
        if(c4_2) traceMsg.addEvent("ctype_4_2", "poi_name_flag && (street_1_flag || street_2_flag)");

        boolean c3_1 = house_number_flag && (area_1_flag || area_2_flag || area_3_flag);
        boolean c3_2 = poi_name_flag && (area_1_flag || area_2_flag || area_3_flag);
        if(c3_1) traceMsg.addEvent("ctype_3_1", "house_number_flag && (area_1_flag || area_2_flag || area_3_flag)");
        if(c3_2) traceMsg.addEvent("ctype_3_2", "poi_name_flag && (area_1_flag || area_2_flag || area_3_flag)");

        boolean c2_1 = poi_name_flag;
        boolean c2_2 = building_number_flag && (area_1_flag || area_2_flag || area_3_flag);
        if(c2_1) traceMsg.addEvent("ctype_2_1", "poi_name_flag");
        if(c2_2) traceMsg.addEvent("ctype_2_2", "building_number_flag && (area_1_flag || area_2_flag || area_3_flag)");

        boolean c1_1 = area_1_flag || area_2_flag || area_3_flag;
        boolean c1_2 = (street_3_flag || street_4_flag) && (street_1_flag || street_2_flag);
        boolean c1_3 = street_1_flag || street_2_flag;
        if(c1_1) traceMsg.addEvent("ctype_1_1", "area_1_flag || area_2_flag || area_3_flag");
        if(c1_2) traceMsg.addEvent("ctype_1_2", "(street_3_flag || street_4_flag) && (street_1_flag || street_2_flag)");
        if(c1_3) traceMsg.addEvent("ctype_1_3", "street_1_flag || street_2_flag");

        if (c5_1 || c5_2 || c5_3 || c5_4 || c5_5) {
            completeness_type = "5";
        } else if (c4_1 || c4_2) {
            completeness_type = "4";
        } else if (c3_1 || c3_2) {
            completeness_type = "3";
        } else if (c2_1 || c2_2) {
            completeness_type = "2";
        } else if (c1_1 || c1_2 || c1_3) {
            completeness_type = "1";
        }

        return completeness_type;

    }

    private static String labelCompletenessTypeMY(InfoSchema index) {
        final String lang_code = "ms";
        String completeness_type = "0";
        boolean poi_name_flag = StringUtils.isNotBlank(index.getPoiName(lang_code));
        boolean jalan_flag = StringUtils.isNotBlank(index.getStreetValue("street_1",lang_code));
        boolean lorong_flag = StringUtils.isNotBlank(index.getStreetValue("street_2",lang_code));
        boolean ad3_flag = StringUtils.isNotBlank(index.getAdmin3());
        boolean block_flag = StringUtils.isNotBlank(index.getArea("area_1", lang_code));
        boolean house_number_flag = StringUtils.isNotBlank(index.getHouseNumber());
        boolean floor_number_flag = StringUtils.isNotBlank(index.getFloorNumber());
        boolean room_number_flag = StringUtils.isNotBlank(index.getRoomNumber());
        boolean jalan_lorong = jalan_flag || lorong_flag;
        boolean jalan_lorong_ad3 = jalan_lorong||ad3_flag;
        boolean floor_room_block = block_flag || room_number_flag || floor_number_flag;
        if(jalan_lorong_ad3)
            completeness_type = "1";
        if(poi_name_flag || (floor_room_block && jalan_lorong_ad3) || (jalan_lorong && ad3_flag))
            completeness_type = "2";
        if((poi_name_flag && floor_room_block) || ((poi_name_flag || house_number_flag) && jalan_lorong_ad3))
            completeness_type = "3";
        if((poi_name_flag || house_number_flag) && floor_room_block && jalan_lorong_ad3 )
            completeness_type = "4";
        if((poi_name_flag || house_number_flag) && jalan_lorong && ad3_flag)
            completeness_type = "5";
        return completeness_type;
    }

    private static String labelCompletenessTypeVN(InfoSchema index) {
        final String lang_code = "vi";
        String completeness_type = "0";
        String poi_name = index.getPoiName(lang_code);
        String street = index.getStreetValue("street_1",lang_code);
        String alley = index.getStreetValue("street_2",lang_code);

        String neighborhood = index.getArea("area_1", lang_code);
        String group = index.getArea("area_2", lang_code);
        String lot = index.getArea("area_3", lang_code);
        String block = index.getArea("area_4", lang_code);

        String describe = index.getExtra_info().getOrDefault("describe","");

        String house_number = index.getHouseNumber();
        boolean neighborhood_group = StringUtils.isNotBlank(neighborhood) || StringUtils.isNotBlank(group);
        boolean lot_block = StringUtils.isNotBlank(lot) || StringUtils.isNotBlank(block);
        boolean street_alley = StringUtils.isNotBlank(street) || StringUtils.isNotBlank(alley);
        boolean area_flag = neighborhood_group || lot_block;
        boolean house_number_flag = StringUtils.isNotBlank(house_number);
        boolean poi_flag = StringUtils.isNotBlank(poi_name);
        if (neighborhood_group || street_alley || StringUtils.isNotBlank(describe))
            completeness_type = "1";
        if (poi_flag || (neighborhood_group && lot_block && street_alley))
            completeness_type = "2";
        if ((poi_flag && area_flag) || (house_number_flag && neighborhood_group))
            completeness_type = "3";
        if (street_alley && (poi_flag || house_number_flag))
            completeness_type = "4";
        if ((poi_flag && street_alley && area_flag) || (poi_flag && house_number_flag && street_alley) ||(house_number_flag && street_alley && area_flag) )
            completeness_type = "5";
        return completeness_type;
    }
    private static String labelCompletenessTypeID(InfoSchema index){
        final String lang_code = "id";
        boolean jalan_flag = isNotNull(index.getStreetName("street_1",lang_code));
        boolean gang_flag = isNotNull(index.getStreetName("street_2",lang_code));
        boolean poi_name_flag = isNotNull(index.getPoiName(lang_code));
        boolean rw_flag = isNotNull(index.getArea("area_1",lang_code));
        boolean rt_flag = isNotNull(index.getArea("area_2",lang_code));
        boolean ad4_flag = isNotNull(index.getAdmin4());
        boolean house_number_flag = isNotNull(index.getHouseNumber());
        String completeness = "0";
        if ((jalan_flag || gang_flag) && house_number_flag)
            completeness = "1";
        if ((jalan_flag || gang_flag) && rw_flag && rt_flag)
            completeness = "2";
        if (ad4_flag && rw_flag && rt_flag)
            completeness = "3";
        if ((jalan_flag || gang_flag) && poi_name_flag)
            completeness = "4";
        return completeness;
    }

    private static String labelCompletenessTypeIDNew(InfoSchema index){
        final String lang_code = "id";
        boolean ad1_flag = isNotNull(index.getAdmin1());
        boolean ad2_flag = isNotNull(index.getAdmin2());
        boolean ad3_flag = isNotNull(index.getAdmin3());
        boolean ad4_flag = isNotNull(index.getAdmin4());
        boolean ad5_flag = isNotNull(index.getAdmin5());
        boolean jalan_flag = isNotNull(index.getStreetName("street_1",lang_code));
        boolean gang_flag = isNotNull(index.getStreetName("street_2",lang_code));
        boolean rw_flag = isNotNull(index.getArea("area_1",lang_code));
        boolean rt_flag = isNotNull(index.getArea("area_2",lang_code));
        boolean block_flag = isNotNull(index.getArea("area_3",lang_code));
        boolean house_number_flag = isNotNull(index.getHouseNumber());
        boolean poi_name_flag = isNotNull(index.getPoiName(lang_code));

        String completeness = "0";
        if (ad1_flag && ad2_flag && ad3_flag){
            if (jalan_flag || gang_flag || ad5_flag || ad4_flag){
                completeness = "1";
            }
            if (poi_name_flag || ((jalan_flag || gang_flag) && (ad4_flag || ad5_flag))){
                completeness = "2";
            }
            if ((poi_name_flag && (block_flag || rw_flag || rt_flag || ad5_flag || ad4_flag))
             || ((poi_name_flag || house_number_flag) && (jalan_flag || gang_flag))){
                completeness = "3";
            }
            if (
                    ((poi_name_flag || house_number_flag) && (jalan_flag || gang_flag) && (ad4_flag || ad5_flag))
                || ((poi_name_flag || house_number_flag) && (block_flag || rt_flag || rw_flag) && (jalan_flag || gang_flag))
                || ((block_flag || rt_flag || rw_flag) && (jalan_flag || gang_flag) && (ad4_flag || ad5_flag))
            ){
                completeness = "4";
            }
            if ((poi_name_flag || house_number_flag) && (block_flag || rt_flag || rw_flag) && (jalan_flag || gang_flag) && (ad4_flag || ad5_flag)){
                completeness = "5";
            }
        }

        return completeness;
    }
    private static String labelCompletenessTypeTH(InfoSchema index){
        final String lang_code = "th";
        String ad3 = index.getAdmin3();
        String village = (index.getArea("area_1",lang_code) + " " + index.getAreaNumber("area_1",lang_code)).trim();
        String completeness_type = "0";
        String street_1 = index.getStreetValue("street_1",lang_code);
        String street_2 = index.getStreetValue("street_2",lang_code);
        String street_3 = index.getStreetValue("street_3",lang_code);
        String street_4 = index.getStreetValue("street_4",lang_code);
        String poi = index.getPoiName(lang_code);
        String house_num = index.getHouseNumber();
        boolean street_flag = StringUtils.isNotBlank(street_1) || StringUtils.isNotBlank(street_2) || StringUtils.isNotBlank(street_3) ||StringUtils.isNotBlank(street_4);
        if (StringUtils.isNotBlank(village) ||
                (StringUtils.isNotBlank(ad3) && StringUtils.isNotBlank(village)) ||
                street_flag){
            completeness_type = "1";
        }
        if (StringUtils.isNotBlank(poi))
            completeness_type = "2";
        if ((StringUtils.isNotBlank(house_num) && street_flag)
                || (StringUtils.isNotBlank(house_num) && StringUtils.isNotBlank(village))
                || (street_flag && StringUtils.isNotBlank(village)))
            completeness_type = "3";
        if ((StringUtils.isNotBlank(poi) && StringUtils.isNotBlank(ad3) && StringUtils.isNotBlank(village))
                || (StringUtils.isNotBlank(ad3) && StringUtils.isNotBlank(village) && StringUtils.isNotBlank(house_num))
                || (street_flag && StringUtils.isNotBlank(ad3) && StringUtils.isNotBlank(poi))
                || (StringUtils.isNotBlank(house_num) && street_flag && StringUtils.isNotBlank(ad3)))
            completeness_type = "5";
        return completeness_type;
    }
    private static String labelCompletenessTypePH(InfoSchema index) {
        final String lang_code = "ph";
        String completeness_type = "0";
        boolean ad4 = StringUtils.isBlank(index.getAdmin4());

        boolean poi_name = StringUtils.isNotBlank(index.getPoiName(lang_code));
        boolean street = StringUtils.isNotBlank(index.getStreetValue("street_1",lang_code));
        boolean area_1 = StringUtils.isNotBlank(index.getArea("area_1",lang_code));
        boolean area_2 = StringUtils.isNotBlank(index.getArea("area_2",lang_code));
        boolean area_3 = StringUtils.isNotBlank(index.getArea("area_3",lang_code));
        boolean area_4 = StringUtils.isNotBlank(index.getArea("area_4",lang_code));
        boolean house_number = StringUtils.isNotBlank(index.getHouseNumber());
        boolean area_flag = area_1 || area_2 || area_3;

//        if(street || poi_name || (area_flag && house_number) || (area_flag && area_4))
//            completeness_type = "5";
        if (house_number || area_flag || street)
            completeness_type = "1";
        if (poi_name)
            completeness_type = "2";
        if (area_flag && (poi_name || house_number))
            completeness_type = "3";
        if (street && (poi_name || house_number))
            completeness_type = "4";
        if ((street && poi_name && house_number) ||
                (area_flag & street && (poi_name || house_number)) )
            completeness_type = "5";
        if (ad4)
            completeness_type = "0";
        return completeness_type;
    }
}
