package com.shopee.map.aggregate;

import com.shopee.map.utils.GsonUtil;
import org.junit.jupiter.api.Test;

import java.util.Date;

import static org.junit.jupiter.api.Assertions.*;

public class AggregateConfigTest {

    public static void main(String[] args) throws Exception {
        Init.initConfig("aggregateConfigTestEnv.json");
        AggregateConfig aggregateConfig = Init.config;
        System.out.println(GsonUtil.BeanToJson(aggregateConfig));
    }

    @Test
    void getInstance() throws Exception {
        Init.init("config.json", "");
        AggregateConfig config = Init.config;
        long timeMilli = (new Date()).getTime();
        long ret = timeMilli / 1000 ;
        long ret1 = ret % 2;
        System.out.println(config);
        assertNotNull(config);
    }
}