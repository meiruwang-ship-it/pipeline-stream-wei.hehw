package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

import java.util.HashMap;

@Data
@NoArgsConstructor
@AllArgsConstructor
@ToString(callSuper = true)
public class DistributeSchema extends IndexSchema{
    DistributionState distributionstate;
    Long processtime;

    // 将成品schema转换为分发schema
    public DistributeSchema(IndexSchema indexSchema) {
        this.index_id = indexSchema.index_id;
        this.is_deleted = indexSchema.is_deleted;
        this.place_type = indexSchema.place_type;
        this.address_info = indexSchema.address_info;
        this.admin_info = indexSchema.admin_info;
        this.location_info = indexSchema.location_info;
        this.common_info = indexSchema.common_info;
        this.poi_info = indexSchema.poi_info;
        this.debug_info = indexSchema.debug_info;
        this.extra_info = indexSchema.extra_info;
        this.processtime = System.currentTimeMillis()/1000;
    }

    // 仅在DistributionState.DELETE场景下使用
    public DistributeSchema(String indexSchemaIndexId) {
        this.index_id = indexSchemaIndexId;
        this.distributionstate = DistributionState.DELETE;
        this.address_info = new AddressInfo();
        this.admin_info = new AdminInfo();
        this.location_info = new LocationInfo();
        this.common_info = new CommonInfo();
        this.poi_info = new PoiInfo();
        this.debug_info = new DebugInfo();
        this.extra_info = new HashMap<>();
        this.processtime = System.currentTimeMillis()/1000;
    }

    public DistributeSchema(PPSchema ppSchema, DistributionState state) {
        this.index_id = ppSchema.pp_id;
        this.is_deleted = ppSchema.is_deleted;
        this.place_type = ppSchema.place_type;
        this.address_info = ppSchema.address_info;
        this.admin_info = ppSchema.admin_info;
        this.location_info = ppSchema.location_info;
        this.common_info = ppSchema.common_info;
        this.poi_info = ppSchema.poi_info;
        this.debug_info = ppSchema.debug_info;
        this.extra_info = ppSchema.extra_info;
        this.distributionstate = state;

    }


    public enum DistributionState{
        DELETE,
        UPDATE
    }

    public void setRegion(String region){
        AdminInfo adminInfo = this.getAdmin_info();
        AdminInfo.AdminDivision adminDivision = adminInfo.getAdmin_division();
        adminDivision.setRegion(region);
        adminInfo.setAdmin_division(adminDivision);
        this.setAdmin_info(adminInfo);
    }


}
