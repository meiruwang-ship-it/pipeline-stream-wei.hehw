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

public class SynPpSchema implements SynchronousSchema<SynPpSchema> {
    private String pp_id;
    private String grass_date;
    private String source;
    private String index_id;
    private String admin_division_1;
    private String admin_division_2;
    private String admin_division_3;
    private String admin_division_4;
    private String completeness_type;
    private String formatted_address;
    private String partial_formatted_address;
    private String raw_address;
    private String original_raw_address;
    private String ods_id;
    private String original_ad1;
    private String original_ad2;
    private String original_ad3;
    private String original_ad4;
    private Boolean is_deleted;
    private String health_check;
    private String ner_json;
    private Location location;
    private String place_type;
    private String modification_time;
    private Map<String, String> extra_info = new HashMap<>();

    @JsonIgnore
    private String region;// 业务字段，用来动态指定写入的索引
    @JsonIgnore
    private DistributionSchema.DistributionState distribution_state = DistributionSchema.DistributionState.UPDATE;// 业务字段，标记分发状态（DELETE=删除，UPDATE=写入/更新）

    @Override
    public String getUniqueId() {
        return pp_id;
    }

    @Override
    public String getIndexName() {
        return "map_poi_platform" + "_" + region.toLowerCase() + "_pp";
    }

    @Override
    public DistributionSchema.DistributionState getDistributionState() {
        return distribution_state;
    }

    public void setDistribution_state(DistributionSchema.DistributionState distribution_state) {
        this.distribution_state = distribution_state;
    }
    // 内部类，描述 location 字段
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

    // Getter & Setter methods

    public String getPp_id() {
        return pp_id;
    }

    public void setPp_id(String pp_id) {
        this.pp_id = pp_id;
    }

    public String getGrass_date() {
        return grass_date;
    }

    public void setGrass_date(String grass_date) {
        this.grass_date = grass_date;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getIndex_id() {
        return index_id;
    }

    public void setIndex_id(String index_id) {
        this.index_id = index_id;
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

    public String getRaw_address() {
        return raw_address;
    }

    public void setRaw_address(String raw_address) {
        this.raw_address = raw_address;
    }

    public String getOriginal_raw_address() {
        return original_raw_address;
    }

    public void setOriginal_raw_address(String original_raw_address) {
        this.original_raw_address = original_raw_address;
    }

    public Boolean getIs_deleted() {
        return is_deleted;
    }

    public void setIs_deleted(Boolean is_deleted) {
        this.is_deleted = is_deleted;
    }

    public String getOds_id() {
        return ods_id;
    }

    public void setOds_id(String ods_id) {
        this.ods_id = ods_id;
    }

    public String getOriginal_ad1() {
        return original_ad1;
    }

    public void setOriginal_ad1(String original_ad1) {
        this.original_ad1 = original_ad1;
    }

    public String getOriginal_ad2() {
        return original_ad2;
    }

    public void setOriginal_ad2(String original_ad2) {
        this.original_ad2 = original_ad2;
    }

    public String getOriginal_ad3() {
        return original_ad3;
    }

    public void setOriginal_ad3(String original_ad3) {
        this.original_ad3 = original_ad3;
    }

    public String getOriginal_ad4() {
        return original_ad4;
    }

    public void setOriginal_ad4(String original_ad4) {
        this.original_ad4 = original_ad4;
    }

    public String getHealth_check() {
        return health_check;
    }

    public void setHealth_check(String health_check) {
        this.health_check = health_check;
    }

    public String getNer_json() {
        return ner_json;
    }

    public void setNer_json(String ner_json) {
        this.ner_json = ner_json;
    }

    public Location getLocation() {
        return location;
    }

    public void setLocation(Location location) {
        this.location = location;
    }

    public String getPlace_type() {
        return place_type;
    }

    public void setPlace_type(String place_type) {
        this.place_type = place_type;
    }

    public String getModification_time() {
        return modification_time;
    }

    public void setModification_time(String modification_time) {
        this.modification_time = modification_time;
    }
}
