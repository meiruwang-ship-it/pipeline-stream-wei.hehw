package com.shopee.map.aggregate;

import com.google.gson.Gson;
import com.shopee.map.schema.TraceConfig;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;

public class Init {

    public static AggregateConfig config;
    public static AggregateConfig traceConfig;
    public static TraceConfig newTraceConfig;

    public static void init(String configFile, String traceConfigFile) throws Exception {
        initConfig(configFile);
        initTraceConfig(traceConfigFile);
        Init.config.traceConfig = newTraceConfig;
    }

    public static void initConfig(String configFile) throws Exception {
        config = LoadConfigFile(configFile);
    }


//   Prod env flink command line parameter:  --traceConfigFile "traceConfigProdEnv.json"
//   Test env flink command line parameter:  --traceConfigFile "traceConfigTestEnv.json"
    public static void initTraceConfig(String configFile) throws Exception {
        traceConfig = LoadConfigFile(configFile); // 后续可以去掉
        newTraceConfig = LoadTraceConfigFile(configFile);
    }

    public static AggregateConfig  LoadConfigFile(String configFile) throws Exception {
        InputStream is;
//        is = Thread.currentThread().getContextClassLoader().getResourceAsStream("aggregateConfigTestEnv.json");
        is = Thread.currentThread().getContextClassLoader().getResourceAsStream(configFile);
        try {
            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
            AggregateConfig configObj = new Gson().fromJson(br, AggregateConfig.class);
            return configObj;
        } catch (Exception e) {
            throw e;
        }
    }

    public static TraceConfig  LoadTraceConfigFile(String configFile) throws Exception {
        InputStream is;
//        is = Thread.currentThread().getContextClassLoader().getResourceAsStream("aggregateConfigTestEnv.json");
        is = Thread.currentThread().getContextClassLoader().getResourceAsStream(configFile);
        try {
            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
            TraceConfig configObj = new Gson().fromJson(br, TraceConfig.class);
            return configObj;
        } catch (Exception e) {
            throw e;
        }
    }
}
