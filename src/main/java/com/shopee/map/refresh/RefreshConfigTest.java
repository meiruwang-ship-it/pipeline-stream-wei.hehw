package com.shopee.map.refresh;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNotNull;

public class RefreshConfigTest {

    public static void main(String[] args) {
        RefreshConfig refreshConfig = RefreshConfig.LoadConfigFile(false);
        System.out.println(refreshConfig);
    }

    @Test
    void getInstance() {
        RefreshConfig config = RefreshConfig.getInstance(true);
        System.out.println(config);
        assertNotNull(config);
    }
}