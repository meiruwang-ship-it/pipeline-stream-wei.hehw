package com.shopee.map.access;

import com.shopee.map.utils.GsonUtil;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNotNull;

public class AccessConfigTest {

    public static void main(String[] args) {
        AccessConfig accessConfig = AccessConfig.LoadConfigFile(false);
        System.out.println(accessConfig);
    }

    @Test
    void getInstance() {
        AccessConfig config = AccessConfig.getInstance(true);
        System.out.println(config);
        System.out.println(GsonUtil.BeanToJson(config));
        assertNotNull(config);
    }
}