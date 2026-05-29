package com.shopee.map.standardization;

import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNotNull;

public class StandardizationConfigTest {

    public static void main(String[] args) {
        StandardizationConfig accessConfig = StandardizationConfig.LoadConfigFile(true);
        System.out.println(accessConfig);
        System.out.println(GsonUtil.BeanToJson(accessConfig));
    }

    @Test
    void getInstance() {
        StandardizationConfig config = StandardizationConfig.getInstance(true);
        System.out.println(config);
        System.out.println(GsonUtil.BeanToJson(config));
        assertNotNull(config);
    }
}