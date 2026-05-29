package com.shopee.map.control;


import com.google.gson.Gson;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ControlConfigTmp{
    public static ControlConfigTmp INSTANCE;
    public static String tes;
    // flink config
    private String flink_checkpoint_intervel;
    // kafka config
    private String kafka_security_protocol;
    private String kafka_sasl_mechanism;
    private String kafka_sasl_jaas_config;
    private String kafka_input_standard_bootstrap_servers_high;
    private String kafka_input_standard_topic_high;
    private String kafka_input_standard_cg_high;
    private String kafka_input_standard_max_poll_records_high;
    private String kafka_input_standard_bootstrap_servers_mid;
    private String kafka_input_standard_topic_mid;
    private String kafka_input_standard_cg_mid;
    private String kafka_input_standard_max_poll_records_mid;
    private String kafka_input_standard_bootstrap_servers_low;
    private String kafka_input_standard_topic_low;
    private String kafka_input_standard_cg_low;
    private String kafka_input_standard_max_poll_records_low;

    private String kafka_input_aggregate_bootstrap_servers_high;
    private String kafka_input_aggregate_topic_high;
    private String kafka_input_aggregate_cg_high;
    private String kafka_input_aggregate_max_poll_records_high;
    private String kafka_input_aggregate_bootstrap_servers_mid;
    private String kafka_input_aggregate_topic_mid;
    private String kafka_input_aggregate_cg_mid;
    private String kafka_input_aggregate_max_poll_records_mid;
    private String kafka_input_aggregate_bootstrap_servers_low;
    private String kafka_input_aggregate_topic_low;
    private String kafka_input_aggregate_cg_low;
    private String kafka_input_aggregate_max_poll_records_low;
    private String kafka_output_bootstrap_servers_high;
    private String kafka_output_topic_high;
    private String kafka_output_bootstrap_servers_mid;
    private String kafka_output_topic_mid;
    private String kafka_output_bootstrap_servers_low;
    private String kafka_output_topic_low;
    //hbase config
    private String hbase_zookeeper_quorum;
    private String hbase_zookeeper_znode_parent;
    private String hbase_security_authentication;
    private String hbase_password;
    private String hbase_columnfamily;
    private String hbase_column;
    private String hbase_pp2index_table_name;
    private String hbase_pp2indexreverse_table_name;
    private String hbase_index2pp_table_name;
    private String hbase_index2index_table_name;

    public static ControlConfigTmp getInstance(boolean isTestEnv){
        if (INSTANCE == null){
            INSTANCE = readFromJson(isTestEnv);
        }
        return INSTANCE;
    }

    public static ControlConfigTmp readFromJson(boolean isTestEnv){
        InputStream is;
        try {
            if (isTestEnv) {
                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("");
            } else {
                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("controlConfigTestEnv.json");
            }
            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
            ControlConfigTmp controlConfig = new Gson().fromJson(br, ControlConfigTmp.class);
            return controlConfig;
        } catch (Exception e) {
            return null;
        }
    }

    @Override
    public String toString() {
        return "ControlConfig{" +
                "flink_checkpoint_intervel='" + flink_checkpoint_intervel + '\'' +
                ", kafka_security_protocol='" + kafka_security_protocol + '\'' +
                ", kafka_sasl_mechanism='" + kafka_sasl_mechanism + '\'' +
                ", kafka_sasl_jaas_config='" + kafka_sasl_jaas_config + '\'' +
                ", kafka_input_standard_bootstrap_servers_high='" + kafka_input_standard_bootstrap_servers_high + '\'' +
                ", kafka_input_standard_topic_high='" + kafka_input_standard_topic_high + '\'' +
                ", kafka_input_standard_cg_high='" + kafka_input_standard_cg_high + '\'' +
                ", kafka_input_standard_max_poll_records_high='" + kafka_input_standard_max_poll_records_high + '\'' +
                ", kafka_input_standard_bootstrap_servers_mid='" + kafka_input_standard_bootstrap_servers_mid + '\'' +
                ", kafka_input_standard_topic_mid='" + kafka_input_standard_topic_mid + '\'' +
                ", kafka_input_standard_cg_mid='" + kafka_input_standard_cg_mid + '\'' +
                ", kafka_input_standard_max_poll_records_mid='" + kafka_input_standard_max_poll_records_mid + '\'' +
                ", kafka_input_standard_bootstrap_servers_low='" + kafka_input_standard_bootstrap_servers_low + '\'' +
                ", kafka_input_standard_topic_low='" + kafka_input_standard_topic_low + '\'' +
                ", kafka_input_standard_cg_low='" + kafka_input_standard_cg_low + '\'' +
                ", kafka_input_standard_max_poll_records_low='" + kafka_input_standard_max_poll_records_low + '\'' +
                ", kafka_input_aggregate_bootstrap_servers_high='" + kafka_input_aggregate_bootstrap_servers_high + '\'' +
                ", kafka_input_aggregate_topic_high='" + kafka_input_aggregate_topic_high + '\'' +
                ", kafka_input_aggregate_cg_high='" + kafka_input_aggregate_cg_high + '\'' +
                ", kafka_input_aggregate_max_poll_records_high='" + kafka_input_aggregate_max_poll_records_high + '\'' +
                ", kafka_input_aggregate_bootstrap_servers_mid='" + kafka_input_aggregate_bootstrap_servers_mid + '\'' +
                ", kafka_input_aggregate_topic_mid='" + kafka_input_aggregate_topic_mid + '\'' +
                ", kafka_input_aggregate_cg_mid='" + kafka_input_aggregate_cg_mid + '\'' +
                ", kafka_input_aggregate_max_poll_records_mid='" + kafka_input_aggregate_max_poll_records_mid + '\'' +
                ", kafka_input_aggregate_bootstrap_servers_low='" + kafka_input_aggregate_bootstrap_servers_low + '\'' +
                ", kafka_input_aggregate_topic_low='" + kafka_input_aggregate_topic_low + '\'' +
                ", kafka_input_aggregate_cg_low='" + kafka_input_aggregate_cg_low + '\'' +
                ", kafka_input_aggregate_max_poll_records_low='" + kafka_input_aggregate_max_poll_records_low + '\'' +
                ", kafka_output_bootstrap_servers_high='" + kafka_output_bootstrap_servers_high + '\'' +
                ", kafka_output_topic_high='" + kafka_output_topic_high + '\'' +
                ", kafka_output_bootstrap_servers_mid='" + kafka_output_bootstrap_servers_mid + '\'' +
                ", kafka_output_topic_mid='" + kafka_output_topic_mid + '\'' +
                ", kafka_output_bootstrap_servers_low='" + kafka_output_bootstrap_servers_low + '\'' +
                ", kafka_output_topic_low='" + kafka_output_topic_low + '\'' +
                ", hbase_zookeeper_quorum='" + hbase_zookeeper_quorum + '\'' +
                ", hbase_zookeeper_znode_parent='" + hbase_zookeeper_znode_parent + '\'' +
                ", hbase_security_authentication='" + hbase_security_authentication + '\'' +
                ", hbase_password='" + hbase_password + '\'' +
                ", hbase_columnfamily='" + hbase_columnfamily + '\'' +
                ", hbase_column='" + hbase_column + '\'' +
                ", hbase_pp2index_table_name='" + hbase_pp2index_table_name + '\'' +
                ", hbase_pp2indexreverse_table_name='" + hbase_pp2indexreverse_table_name + '\'' +
                ", hbase_index2pp_table_name='" + hbase_index2pp_table_name + '\'' +
                ", hbase_index2index_table_name='" + hbase_index2index_table_name + '\'' +
                '}';
    }
}
