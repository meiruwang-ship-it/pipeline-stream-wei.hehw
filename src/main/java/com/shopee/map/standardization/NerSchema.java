package com.shopee.map.standardization;

import com.shopee.map.utils.GsonUtil;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

public class NerSchema {

    @Data
    public static class NerInputTemp {
        String data;
        ExistingEntities existing_entities;
        String appid;
    }

    @Data
    @NoArgsConstructor
    public static class NerInput {
        String region_id;
        String data;
        ExistingEntities existing_entities;
        String appid;
        String vn_data_version = "old";

        public NerInput(String data, ExistingEntities existing_entities) {
            this.data = data;
            this.existing_entities = existing_entities;
        }
        public NerInput(String region_id,String data, ExistingEntities existing_entities) {
            this.region_id = region_id;
            this.data = data;
            this.existing_entities = existing_entities;
        }

        public NerInput(String region_id,String data, ExistingEntities existing_entities, String vn_data_version) {
            this.region_id = region_id;
            this.data = data;
            this.existing_entities = existing_entities;
            this.vn_data_version = vn_data_version;
        }

    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class ExistingEntities {
        String admin_division_1;
        String admin_division_2;
        String admin_division_3;
        String admin_division_4;

        String zipcode;

        public ExistingEntities(String admin_division_1, String admin_division_2,String admin_division_3) {
            this.admin_division_1 = admin_division_1;
            this.admin_division_2 = admin_division_2;
            this.admin_division_3 = admin_division_3;
        }

        public ExistingEntities(String admin_division_1, String admin_division_2) {
            this.admin_division_1 = admin_division_1;
            this.admin_division_2 = admin_division_2;
        }

        public ExistingEntities(String admin_division_1, String admin_division_2,String admin_division_3,String admin_division_4){
            this.admin_division_1 = admin_division_1;
            this.admin_division_2 = admin_division_2;
            this.admin_division_3 = admin_division_3;
            this.admin_division_4 = admin_division_4;
        }
    }


    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class NerOutput {
        int err_num;
        String err_msg;
        String host;
        List<Entity> result;
    }
    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class NewNerOutput {
        int err_num;
        String err_msg;
        String host;
        Result result;
    }


    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class Result{
        List<Entity> entities;
        String formatted_address;
        List<List<Object>> rest_info;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class Entity {
        String type;
        String target_value;
        String original_value;
        float confidence;
        int start;
        int end;
        String source;
    }
}

