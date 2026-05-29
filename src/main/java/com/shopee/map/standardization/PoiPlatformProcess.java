package com.shopee.map.standardization;

import java.util.Map;

import com.shopee.map.schema.IndexSchema;
import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;

public class PoiPlatformProcess {

    public static boolean toUpdateParentChildData(String region, ODSPoiPlatformSchema odsPoiPlatformSchema, Map<String, String> address_component, TraceMsg traceMsg) {
        if (odsPoiPlatformSchema.getShort_name().length() > 0) {
            address_component.put("short_name", odsPoiPlatformSchema.getShort_name());
            return true;
        }
        return false;
    }

    //  运营平台更新pp数据，运行更新pp的任意字段
    // 从hbase读取index对应的pp数据，更新pp数据
    // 目前支持的是父子点类型数据
    public static PPSchema updatePPSchemaFromODSPoiPlatformSchema(String region, ODSPoiPlatformSchema odsPoiPlatformSchema, Map<String, String> address_component, TraceMsg traceMsg) {
        String index_id = odsPoiPlatformSchema.getIndex_id();
        IndexSchema index = PPHbase.getIndex(index_id, region, traceMsg);
        String masterAddressPpId = index.getExtra_info().getOrDefault("master_address_pp_id", "");
        String masterAddressPpSource = index.getExtra_info().getOrDefault("master_address_pp_source", "");
        if (!masterAddressPpSource.equals(AccessUtil.ParentChild)) {
            traceMsg.addEvent("master_address_pp_source_not_parentchild", "master_address_pp_source is not parentchild, index_id=" + index_id + ", master_address_pp_source=" + masterAddressPpSource);
            return null;
        }
        if (masterAddressPpId.equals("")) {
            traceMsg.addEvent("master_address_pp_id_not_found", "master_address_pp_id not found in index, index_id=" + index_id);
            return null;
        }
        PPSchema pp = PPHbase.getPP(masterAddressPpId, region, traceMsg);
        if (pp == null) {
            traceMsg.addEvent("master_address_pp_not_found", "master_address_pp not found in hbase, pp_id=" + masterAddressPpId);
            return null;
        }

        pp.getExtra_info().put("poi_platform_task_type", "update_existed_pp");

        if (odsPoiPlatformSchema.getShort_name().length() > 0) {
            pp.getExtra_info().put("short_name", odsPoiPlatformSchema.getShort_name());
        }
        String poiPlatformInfo = pp.getExtra_info().getOrDefault("poi_platform_info", "");
        poiPlatformInfo += "update_short_name, task_id=" + odsPoiPlatformSchema.getTask_id();
        pp.getExtra_info().put("poi_platform_info", poiPlatformInfo);
        traceMsg.source = AccessUtil.PoiPlatform;
        
        return pp;
    }

}