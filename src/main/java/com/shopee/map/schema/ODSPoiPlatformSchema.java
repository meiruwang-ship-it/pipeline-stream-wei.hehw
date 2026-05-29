package com.shopee.map.schema;

import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import lombok.*;

import java.util.HashMap;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSPoiPlatformSchema extends ODSAbstractSource {
    String raw_id = "";
    String trace_id = "";
    String task_id = "";
    String type = "";
    String region = "";
    String index_id = "";
    String pp_id = "";
    String ods_id = "";

    double latitude = 0.0;
    double longitude = 0.0;
    String address = "";
    String admin_division_1 = "";
    String admin_division_2 = "";
    String admin_division_3 = "";
    String admin_division_4 = "";
    String polygon = "";
    String use_address_as_fmt = "no";

    // 支持修改子点数据的short_name
    String short_name = ""; 

    boolean batch_process = false; // 是否为批量处理的数据，算法人员提供，默认false。当为true时，说明是算法挖掘的需要批量更新的数据，才会被批量处理， 这种数据会离线发送给access，并会跳过poi_platform的审核，std消息会被运营平台直接发送给control

//    控制各种内外部依赖、处理流程，例如标准化流程（ner、rgc）， 聚合配置（召回数量、index、判重标准）等
    Map<String, String> config =   new HashMap<>();

    @Override
    public String provideRawId() {
//        基本不需要该函数，poi platform 按照规则生成ods id，pipeline 直接使用即可
//        目的：保证对一个index， 只有一个对应的pp，该pp的source 为poi_platform
        if ("".equals(index_id)) {
            return raw_id;
        } else {
//            有index_id, 需要对已有index 进行操作，直接使用index id, 对于一个poi，只允许一个属于poi platform的ods、pp
            return index_id;
        }
    }

    @Override
    public PPSchema transPP() {
        return null;
    }

    @Override
    public Map<String, String> buildStandardParam() {
        return null;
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
        return null;
    }

    public String getOdsOperation() {
        switch (this.type) {
            case AccessUtil.PoiPlatformOperationAdd:
                return AccessUtil.PoiPlatformNewPoi;
            case AccessUtil.PoiPlatformOperationUpdate:
                return AccessUtil.PoiPlatformUpdatePoi;
            case AccessUtil.PoiPlatformOperationDelete:
                return AccessUtil.PoiPlatformDeletePoi;
            case AccessUtil.PoiPlatformOperationUndelete:
                return AccessUtil.PoiPlatformUndeletePoi;
        }
        return "";
    }
}
