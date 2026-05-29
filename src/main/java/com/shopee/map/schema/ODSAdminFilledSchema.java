package com.shopee.map.schema;

import com.shopee.map.access.ODSSource;
import lombok.*;

import java.util.Map;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/10/23 16:44
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSAdminFilledSchema extends ODSAbstractSource {
    private String address;
    private String ad1;
    private String ad2;
    private String ad3;
    private String ad4;
    private String zipcode;
    private double lon;
    private double lat;
    private String unique_id;

    @Override
    public String provideRawId() {
        return unique_id;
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
        return null;
    }

    @Override
    public Double getLon() {
        return null;
    }

    @Override
    public String getPlaceName() {
        return null;
    }
}
