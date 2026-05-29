package com.shopee.map.schema;

import lombok.*;

import java.util.Collections;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)

public class ODSRisk_SellerSchema extends ODSAbstractSource{
    private String order_id;
    // 订单编号
    private String seller_address;
    // 发货地址
    private String address_level1;
    // ad1
    private String address_level2;
    // ad2
    private String address_level3;
    // ad3
    private String address_level4;
    // ad4(暂时为空)
    private int status;
    // 1 对应（代表新增或修改），0对应（代表删除）
    private double update_timestamp;
    // 更新时间戳
    private String grass_date;
    @Override
    public String provideRawId() {
        return order_id;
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
