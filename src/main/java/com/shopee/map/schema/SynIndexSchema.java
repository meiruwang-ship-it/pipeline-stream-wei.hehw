package com.shopee.map.schema;

import com.fasterxml.jackson.annotation.JsonIgnore;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

import java.util.HashMap;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@ToString(callSuper = true)

public class SynIndexSchema implements SynchronousSchema<SynIndexSchema> {
    private String index_id;
    private String grass_date;
    private String admin_division_1;
    private String admin_division_2;
    private String admin_division_3;
    private String admin_division_4;
    private String completeness_type;
    private String formatted_address;
    private String partial_formatted_address;
    private Location location;
    private String pp_id_list;
    private String pp_ids;
    private Boolean is_deleted;
    private String master_address_pp_id;
    private String master_address_pp_source;
    private String master_location_pp_id;
    private String master_location_pp_source;
    private String raw_address;
    private String json_detail;
    private String modification_time;
    private Map<String, String> extra_info = new HashMap<>();
    
    @JsonIgnore
    private String region;// 业务字段，用来动态指定写入的索引
    @JsonIgnore
    private DistributionSchema.DistributionState distribution_state = DistributionSchema.DistributionState.UPDATE;// 业务字段，标记分发状态（DELETE=删除，UPDATE=写入/更新）

    @Override
    public String getUniqueId() {
        return index_id;
    }

    @Override
    public String getIndexName() {
        return "map_poi_platform" + "_" +region.toLowerCase() + "_index";
    }

    @Override
    public DistributionSchema.DistributionState getDistributionState() {
        return distribution_state;
    }

    public void setDistribution_state(DistributionSchema.DistributionState distribution_state) {
        this.distribution_state = distribution_state;
    }
    // Location 内部类
    public static class Location {
        private Float lat;
        private Float lon;
        private Integer location_confidence;

        public Float getLat() {
            return lat;
        }

        public void setLat(Float lat) {
            this.lat = lat;
        }

        public Float getLon() {
            return lon;
        }

        public void setLon(Float lon) {
            this.lon = lon;
        }

        public Integer getLocation_confidence() {
            return location_confidence;
        }

        public void setLocation_confidence(Integer location_confidence) {
            this.location_confidence = location_confidence;
        }
    }

    // Getter & Setter
    public String getIndex_id() {
        return index_id;
    }

    public void setIndex_id(String index_id) {
        this.index_id = index_id;
    }

    public String getGrass_date() {
        return grass_date;
    }

    public void setGrass_date(String grass_date) {
        this.grass_date = grass_date;
    }

    public String getAdmin_division_1() {
        return admin_division_1;
    }

    public void setAdmin_division_1(String admin_division_1) {
        this.admin_division_1 = admin_division_1;
    }

    public String getAdmin_division_2() {
        return admin_division_2;
    }

    public void setAdmin_division_2(String admin_division_2) {
        this.admin_division_2 = admin_division_2;
    }

    public String getAdmin_division_3() {
        return admin_division_3;
    }

    public void setAdmin_division_3(String admin_division_3) {
        this.admin_division_3 = admin_division_3;
    }

    public String getAdmin_division_4() {
        return admin_division_4;
    }

    public void setAdmin_division_4(String admin_division_4) {
        this.admin_division_4 = admin_division_4;
    }

    public String getCompleteness_type() {
        return completeness_type;
    }

    public void setCompleteness_type(String completeness_type) {
        this.completeness_type = completeness_type;
    }

    public String getFormatted_address() {
        return formatted_address;
    }

    public void setFormatted_address(String formatted_address) {
        this.formatted_address = formatted_address;
    }

    public String getPartial_formatted_address() {
        return partial_formatted_address;
    }

    public void setPartial_formatted_address(String partial_formatted_address) {
        this.partial_formatted_address = partial_formatted_address;
    }

    public Location getLocation() {
        return location;
    }

    public void setLocation(Location location) {
        this.location = location;
    }

    public String getPp_id_list() {
        return pp_id_list;
    }

    public void setPp_id_list(String pp_id_list) {
        this.pp_id_list = pp_id_list;
    }

    public String getPp_ids() {
        return pp_ids;
    }

    public void setPp_ids(String pp_ids) {
        this.pp_ids = pp_ids;
    }

    public Boolean getIs_deleted() {
        return is_deleted;
    }

    public void setIs_deleted(Boolean is_deleted) {
        this.is_deleted = is_deleted;
    }

    public String getMaster_address_pp_id() {
        return master_address_pp_id;
    }

    public void setMaster_address_pp_id(String master_address_pp_id) {
        this.master_address_pp_id = master_address_pp_id;
    }

    public String getMaster_address_pp_source() {
        return master_address_pp_source;
    }

    public void setMaster_address_pp_source(String master_address_pp_source) {
        this.master_address_pp_source = master_address_pp_source;
    }

    public String getMaster_location_pp_id() {
        return master_location_pp_id;
    }

    public void setMaster_location_pp_id(String master_location_pp_id) {
        this.master_location_pp_id = master_location_pp_id;
    }

    public String getMaster_location_pp_source() {
        return master_location_pp_source;
    }

    public void setMaster_location_pp_source(String master_location_pp_source) {
        this.master_location_pp_source = master_location_pp_source;
    }

    public String getRaw_address() {
        return raw_address;
    }

    public void setRaw_address(String raw_address) {
        this.raw_address = raw_address;
    }

    public String getJson_detail() {
        return json_detail;
    }

    public void setJson_detail(String json_detail) {
        this.json_detail = json_detail;
    }

    public String getModification_time() {
        return modification_time;
    }

    public void setModification_time(String modification_time) {
        this.modification_time = modification_time;
    }
}
