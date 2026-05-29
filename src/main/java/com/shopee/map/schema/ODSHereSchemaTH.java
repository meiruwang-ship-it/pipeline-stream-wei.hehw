package com.shopee.map.schema;

import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import lombok.*;

import java.util.HashMap;
import java.util.Map;


/**
 * @Description TH Here源ods对象
 * @Author wei.hehw
 * @Date 2022/11/15 15:41
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSHereSchemaTH extends ODSAbstractSource {
    /**
    {'source': 'here',
     'content_str':'
        {
             place_id                      | 764jx7ps-825ba169ee9a05847da2a8d630cdd5b7
             official_poi_name             | บ้าน เพชรแท้
             geocoded_level_2              | ราชบุรี
             geocoded_level_3              | ราชบุรี
             geocoded_level_4              | หน้าเมือง
             geocoded_postal_code          | 70000
             geocoded_street_name          | ถนนประชาเศรษฐกิจ
             geocoded_street_type          | ถนน
             geocoded_street_type_before   | true
             geocoded_street_type_attached | true
             geocoded_house_number         | null
             geocoded_routing_latitude     | 13.5266
             geocoded_display_latitude     | null
             geocoded_routing_longitude    | 99.79357
             geocoded_display_longitude    | null
             country                       | thailand
             ods_id                        | 8589934592
             version
        }'
    }
     */
     private String place_id = "";
     private String official_poi_name = "";
     private String geocoded_level_2 = "";
     private String geocoded_level_3= "";
     private String geocoded_level_4 = "";
     private String geocoded_level_5 = "";//my新加
     private String geocoded_postal_code = "";
     private String geocoded_street_name = "";
     private String geocoded_street_type = "";
     private boolean geocoded_street_type_before;
     private boolean geocoded_street_type_attached;
     private String  geocoded_house_number = "";
     private double geocoded_routing_latitude = 0.0;
     private String full_raw_address = "";
     private double geocoded_display_latitude = 0.0;
     private double geocoded_routing_longitude = 0.0;
     private double geocoded_display_longitude = 0.0;
     private String country = "";
     private String ods_id = "";
     private String hash_key = "";//my新加
     private int version;

     @Override
    public String provideRawId() {
        return ods_id;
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
        return param;
    }

    @Override
    public Double getLat() {
        return geocoded_display_latitude;
    }

    @Override
    public Double getLon() {
        return geocoded_display_longitude;
    }

    @Override
    public String getPlaceName() {
        return official_poi_name;
    }

    private InfoSchema.LocationInfo getHereLocationInfo() {
        InfoSchema.LocationInfo locationInfo = new InfoSchema.LocationInfo();
        locationInfo.setCenter(getHereCenter());
        return locationInfo;
    }

    private InfoSchema.LocationInfo.Center getHereCenter() {
        InfoSchema.LocationInfo.Center center = new InfoSchema.LocationInfo.Center();
        center.setLon(getLat());
        center.setLat(getLon());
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
