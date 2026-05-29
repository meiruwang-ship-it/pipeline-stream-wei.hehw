package com.shopee.map.fusion;

import java.io.*;
import java.util.Properties;

public class FusionConfig {
    //S3
    public Properties fusionConfig;
    public FusionConfig(boolean is_test_env){
        InputStream resourceAsStream;
        try {
            fusionConfig = new Properties();
            if (is_test_env)
                resourceAsStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("fusionConfig_test.properties");
            else
                resourceAsStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("fusionConfig.properties");
            fusionConfig.load(resourceAsStream);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
    public  String getConfig(String key){
        return fusionConfig.getProperty(key);
    }

}
