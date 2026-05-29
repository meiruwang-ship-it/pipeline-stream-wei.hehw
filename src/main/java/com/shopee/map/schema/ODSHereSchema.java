package com.shopee.map.schema;

import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import lombok.*;

import java.util.HashMap;
import java.util.Map;
import static com.shopee.map.utils.CommonUtil.capitalizeWord;

/**
 * @Description Here源ods对象
 * @Author wei.hehw
 * @Date 2022/11/15 15:41
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSHereSchema extends ODSAbstractSource {
    /**
    {'source': 'here',
     'content_str':'
        {
            "place_id": "0241e570-7f0f-4ecf-bcd4-25aac46a8bb9",
            "street_name": "",
            "longitude": 105.186293,
            "latitude": -5.6376913,
            "house_number": "",
            "zipcode": "35351",
            "admin1": "Lampung",
            "admin2": "Pesawaran",
            "admin3": "Padang Cermin",
            "admin4": NaN,
            "rw": NaN,
            "rt": NaN,
            "block": NaN,
            "address": ",,,",
            "place_name": "Dela Cell",
            "country": "ID"
        }'
    }
     */
     private String place_id;
     private String street_name;
     private Double longitude;
     private Double latitude;
     private String house_number;
     private String zipcode;
     private String admin1;
     private String admin2;
     private String admin3;
     private String admin4;
     private String rw;
     private String rt;
     private String block;
     private String address;
     private String place_name;
     private String country;
    //ID离线反填admin
    private String admin_division_1_filled = "";
    private String admin_division_2_filled = "";
    private String admin_division_3_filled = "";
    private String admin_division_4_filled = "";

    @Override
    public String provideRawId() {
        return place_id;
    }

    @Override
    public PPSchema transPP() {
        PPSchema pp = new PPSchema();

        //pp.setPp_id(getPlace_id());
        // is_deleted
        //place_type
        //extra_info
        //common_info
        pp.setCommon_info(getHereCommonInfo());
        //location_info
        pp.setLocation_info(getHereLocationInfo());
        return pp;
    }

    @Override
    public Map<String, String> buildStandardParam() {
        Map<String, String> param = new HashMap<>();
        if (null != getAdmin1()) {
            param.put("admin_division_1", capitalizeWord(getAdmin1()));
        }
        if (null != getAdmin2()) {
            param.put("admin_division_2", capitalizeWord(getAdmin2()));
        }
        if (null != getAdmin3()) {
            param.put("admin_division_3", capitalizeWord(getAdmin3()));
        }
        if (null != getAdmin4()) {
            param.put("admin_division_4", capitalizeWord(getAdmin4()));
        }
        if (null != getBlock()) {
            param.put("block", getBlock());
        }
        if (null != getZipcode()) {
            param.put("zipcode", getZipcode());
        }
        if (null != getPlace_name()) {
            param.put("place_name", getPlace_name());
        }
        if (null != getHouse_number()) {
            param.put("house_number", getHouse_number());
        }
        if (null != getRt()) {
            param.put("rt", getRt());
        }
        if (null != getRw()) {
            param.put("rw", getRw());
        }
        if (null != getStreet_name()) {
            param.put("jalan", capitalizeWord(getStreet_name()));
        }
        return param;
    }

    @Override
    public Double getLat() {
        return latitude;
    }

    @Override
    public Double getLon() {
        return longitude;
    }

    @Override
    public String getPlaceName() {
        return place_name;
    }

    private InfoSchema.LocationInfo getHereLocationInfo() {
        InfoSchema.LocationInfo locationInfo = new InfoSchema.LocationInfo();
        locationInfo.setCenter(getHereCenter());
        return locationInfo;
    }

    private InfoSchema.LocationInfo.Center getHereCenter() {
        InfoSchema.LocationInfo.Center center = new InfoSchema.LocationInfo.Center();
        center.setLon(getLongitude());
        center.setLat(getLatitude());
        center.setConfidence(CommonUtil.getLocationConfidence(ODSSourceEnum.HERE.getDesc(), null, null, null));
        return center;
    }

    private InfoSchema.CommonInfo getHereCommonInfo() {
        InfoSchema.CommonInfo commonInfo = new InfoSchema.CommonInfo();
        // 数据源名称
        commonInfo.setSource_name(AccessUtil.Here);
        commonInfo.setConfidence(CommonUtil.getLocationConfidence(ODSSourceEnum.HERE.getDesc(), null, null, null));
        return commonInfo;
    }
}
