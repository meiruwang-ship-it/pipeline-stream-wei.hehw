package com.shopee.map.schema;

import lombok.Getter;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/11/18 00:51
 */
public enum ODSSourceEnum {

    TOMTOM("tomtom", ODSTomTomSchema.class),
    HERE("here", ODSHereSchema.class),
    ;


    @Getter
    private String desc;
    @Getter
    private Class aClass;

    ODSSourceEnum(String desc, Class aClass) {
        this.desc = desc;
        this.aClass = aClass;
    }

    public static ODSSourceEnum getEnum(String  desc) {
        for (ODSSourceEnum value : ODSSourceEnum.values()) {
            if (value.getDesc().equals(desc)) {
                return value;
            }
        }
        return null;
    }

}
