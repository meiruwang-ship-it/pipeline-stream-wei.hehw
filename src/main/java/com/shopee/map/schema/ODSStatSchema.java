package com.shopee.map.schema;

import lombok.*;

import java.util.HashMap;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSStatSchema extends ODSAbstractSource {
    String id = "";
    double latitude = 0.0;
    double longitude = 0.0;
    String raw_address = "";
    String admin_division_1= "";
    String admin_division_2 = "";
    String admin_division_3 = "";
    String admin_division_4 = "";
    String region = "";
    String zipcode = "";
    String source_id = "";

//    控制各种内外部依赖、处理流程，例如标准化流程（ner、rgc）， 聚合配置（召回数量、index、判重标准）等
    Map<String, String> config =   new HashMap<>();

    @Override
    public String provideRawId() {
        return source_id;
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
}
