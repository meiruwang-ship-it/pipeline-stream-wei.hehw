package com.shopee.map.schema;

import lombok.*;

import java.util.Map;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/9/12 15:54
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class ODSRiskSchema extends ODSAbstractSource{
    private String order_id;
    // 订单编号
    private String receiver_address;
    // 收货地址
    private int status; //TH 反作弊：1 对应（代表新增或修改），0对应（代表删除）
    private double update_timestamp;
    // 更新时间戳
    private String grass_date;

    //PH risk使用
    public ODSRiskSchema(String order_id,String receiver_address){
        this.order_id = order_id;
        this.receiver_address = receiver_address;
    }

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
