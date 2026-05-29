package com.shopee.map.aggregate;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public class Main {
    public static void main(String[] args) throws IOException {
        AggregateConfig config;
        try {
//            String env = args[0];
//            if ("testEnv".equals(env)) {
//                config = AggregateConfig.getInstance(true);
//            } else {
//                config = AggregateConfig.getInstance(false);
//            }
//            System.out.println(config);
//            System.out.println("hello");
//            InputStream is = Thread.currentThread().getContextClassLoader().getResourceAsStream("aggregateConfig.properties");
//            Properties appProps = new Properties();
//            appProps.load(is);
//            String size = appProps.getProperty("sim_threshold");
//            System.out.println("get sim_threshold: " + size);
        } catch (Exception e) {
            e.printStackTrace(System.out);
        }

    }
}
