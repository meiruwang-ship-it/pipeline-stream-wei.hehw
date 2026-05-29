package com.shopee.map.schema;

import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.Map;
import java.util.PriorityQueue;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ParentChildSchema extends ODSAbstractSource{
    private String poiid;  // 唯一标识符
    private String name;  // poi_name

    private String child_name; // 仅子点有，同一簇下子点name剔除父点name后保留的信息，详情可见https://docs.google.com/document/d/1t7F_gdWfnb1z69fS-AjGpnoLZbaGLJZ58e2OPr14K24/edit?tab=t.0#heading=h.4cpcgcbgw2i7
    private String address;
    private double longitude;
    private double latitude;

    private String cls_id; //聚簇id,同一簇下只可以有一个parent

    private String node_tp; // 结点类型 （parent/child）

    private String data_tp; // 结点标签

    private String index_id; // 暂为配置平台保留
    private boolean is_from_poi_platform;


    @Override
    public String provideRawId() {
        return this.poiid+"_"+ AccessUtil.ParentChild;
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
        return name;
    }

    public boolean isFromPoiPlatform() {return is_from_poi_platform;}
}
