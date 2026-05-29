package com.shopee.map.refresh;

import com.google.gson.Gson;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;

@Data
@Getter
@Setter
public class RefreshConfigODS {

    private static RefreshConfigODS INSTANCE;

    // output kafka
    String kafka_output_cluster;
    String kafka_output_topic_low;
    String kafka_output_topic_sasl_jaas_config;

    // hbase
    String hbase_security_authentication;
    String hbase_security_passwd;
    String hbase_zookeeper_quorum;
    String hbase_zookeeper_znode_parent;
    String hbase_ods_table;
    String hbase_pp_table;


    private RefreshConfigODS() {}

    public static RefreshConfigODS getInstance(boolean isTestEnv) {
        if(INSTANCE == null) {
            INSTANCE = LoadConfigFile(isTestEnv);
        }

        return INSTANCE;
    }


    public static RefreshConfigODS LoadConfigFile(boolean isTestEnv) {
        InputStream is;
        try {
            if (isTestEnv) {
                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("refreshConfigOdsTestEnv.json");
            } else {
                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("refreshConfigOds.json");
            }
            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
            RefreshConfigODS configObj = new Gson().fromJson(br, RefreshConfigODS.class);
            return configObj;
        } catch (Exception e) {
            return null;
        }
    }

}


