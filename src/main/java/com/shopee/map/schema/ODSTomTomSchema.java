package com.shopee.map.schema;

import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import lombok.*;

import java.util.*;
import static com.shopee.map.utils.CommonUtil.capitalizeWord;

/**
 * @Description Tomtom源ODs对象
 * @Author wei.hehw
 * @Date 2022/11/15 17:32
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSTomTomSchema extends ODSAbstractSource {
    /**
     * {'source': 'tomtom',
     * 'content_str': '
     * {
     * "id": "00004944-3100-2800-0000-00000002d455",
     * "street_name": "Jalan B",
     * "longitude": "106.855444",
     * "latitude": "-6.162963",
     * "house_number": "160",
     * "zipcode": "10650",
     * "admin_division_1": "DKI Jakarta",
     * "admin_division_2": "Jakarta Pusat",
     * "admin_division_3": "Kemayoran",
     * "admin_division_4": "Utan Panjang",
     * "rw": null,
     * "rt": null,
     * "block": null,
     * "address": "Jalan B, 160, , /",
     * "place_name": null
     * }'
     * }
     */
    private String id;
    private String street_name;
    private Double longitude;
    private Double latitude;
    private String house_number;
    private String zipcode;
    private String admin_division_1;
    private String admin_division_2;
    private String admin_division_3;
    private String admin_division_4;
    private String rw;
    private String rt;
    private String block;
    private String address;
    private String place_name;
    private String unique_id;
    //ID离线反填admin
    private String admin_division_1_filled = "";
    private String admin_division_2_filled = "";
    private String admin_division_3_filled = "";
    private String admin_division_4_filled = "";

    @Override
    public String provideRawId() {
        return unique_id;
    }

    @Override
    public PPSchema transPP() {
        PPSchema pp = new PPSchema();

        //pp.setPp_id(getId());
        // is_deleted
        //place_type
        //extra_info
        //common_info
        pp.setCommon_info(getTomTomCommonInfo());
        //poi_info
        //location_info
        pp.setLocation_info(getTomTomLocationInfo());

        return pp;
    }

    @Override
    public Map<String, String> buildStandardParam() {
        Map<String, String> param = new HashMap<>();
        if (null != getAdmin_division_1()) {
            param.put("admin_division_1", capitalizeWord(getAdmin_division_1()));
        }
        if (null != getAdmin_division_2()) {
            param.put("admin_division_2", capitalizeWord(getAdmin_division_2()));
        }
        if (null != getAdmin_division_3()) {
            param.put("admin_division_3", capitalizeWord(getAdmin_division_3()));
        }
        if (null != getAdmin_division_4()) {
            param.put("admin_division_4", capitalizeWord(getAdmin_division_4()));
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

    /**
     * @return CommonInfo
     * @Author wei.hehw
     * @Description 获取tomtom源的 common info
     * @Date 2022/11/17 17:08
     **/
    private InfoSchema.CommonInfo getTomTomCommonInfo() {
        InfoSchema.CommonInfo commonInfo = new InfoSchema.CommonInfo();
        // 数据源名称
        commonInfo.setSource_name(AccessUtil.TomTom);
        commonInfo.setConfidence(CommonUtil.getTomTomLocationConfidence(null == getPlace_name()));
        return commonInfo;
    }

    private InfoSchema.LocationInfo getTomTomLocationInfo() {
        InfoSchema.LocationInfo locationInfo = new InfoSchema.LocationInfo();
        locationInfo.setCenter(getTomTomCenter());
        return locationInfo;
    }

    private InfoSchema.LocationInfo.Center getTomTomCenter() {
        InfoSchema.LocationInfo.Center center = new InfoSchema.LocationInfo.Center();
        center.setLon(getLongitude());
        center.setLat(getLatitude());
        center.setConfidence(CommonUtil.getTomTomLocationConfidence(null == getPlace_name()));
        return center;
    }
}
