package com.shopee.map.aggregate;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class InitTest {

    @Test
    void loadConfigFile() throws Exception {
//        String configFile = "aggregateConfigTestEnv.json";
        String configFile = "traceConfigProdEnv.json";
//        AggregateConfig config = Init.LoadConfigFile(configFile);
        Init.initTraceConfig(configFile);
        AggregateConfig c = Init.traceConfig;
        System.out.println("ok");
    }
}