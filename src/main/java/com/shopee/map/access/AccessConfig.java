package com.shopee.map.access;

import com.google.gson.Gson;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.HashMap;

@Data
@Getter
@Setter
public class AccessConfig {

    private static AccessConfig INSTANCE;

    // input kafka
    String kafka_input_cluster;
    String kafka_input_max_poll_records_low;
    String kafka_input_topic_low;
    String kafka_input_max_poll_records_mid;
    String kafka_input_topic_mid;
    String kafka_input_max_poll_records_high;
    String kafka_input_topic_high;
    String kafka_input_topic_group_id;
    String kafka_input_topic_sasl_jaas_config;


    // output kafka
    String kafka_output_cluster;
    String kafka_output_topic_low;
    String kafka_output_topic_mid;
    String kafka_output_topic_high;
    String kafka_output_topic_sasl_jaas_config;

    // hbase
    String hbase_security_authentication;
    String hbase_security_user;
    String hbase_security_passwd;
    String hbase_zookeeper_quorum;
    String hbase_zookeeper_znode_parent;
    String hbase_table_ods;
    HashMap<String, String> hbase_table_ods_for_region;
    boolean hbase_split_table_enable = false;


    private AccessConfig() {}

    public static AccessConfig getInstance(boolean isTestEnv) {
        if(INSTANCE == null) {
            INSTANCE = LoadConfigFile(isTestEnv);
        }

        return INSTANCE;
    }


    public static AccessConfig LoadConfigFile(boolean isTestEnv) {
        InputStream is;
        try {
            if (isTestEnv) {
                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("accessConfigTestEnv.json");
            } else {
                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("accessConfig.json");
            }
            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
            AccessConfig configObj = new Gson().fromJson(br, AccessConfig.class);
            return configObj;
        } catch (Exception e) {
            System.out.println(e);
            return null;
        }
    }
}


