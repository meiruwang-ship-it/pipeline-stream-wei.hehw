package com.shopee.map.control;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ControlConfigTest {

//    @BeforeEach
//    void setUp() {
//        System.out.println(ControlConfig.INSTANCE);
//    }
//
//    @AfterEach
//    void tearDown() {
//        System.out.println(ControlConfig.INSTANCE);
//    }

    @Test
    void getInstance() {
        ControlConfig instance = ControlConfig.getInstance(true);
        System.out.println(instance);
        System.out.println("instance.getHbase_column() = " + instance.getHbase_column());

    }
}