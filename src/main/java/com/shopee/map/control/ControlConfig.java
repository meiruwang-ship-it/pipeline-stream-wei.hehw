package com.shopee.map.control;


import com.google.gson.Gson;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.flink.api.common.ExecutionConfig;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ControlConfig extends ExecutionConfig.GlobalJobParameters {
    public static volatile ControlConfig INSTANCE;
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
    private Map<String,String> hbase_pp2index_table_name_for_region;
    private String hbase_pp2indexreverse_table_name;
    private Map<String,String> hbase_pp2indexreverse_table_name_for_region;
    private String hbase_index2pp_table_name;
    private Map<String,String> hbase_index2pp_table_name_for_region;
    private String hbase_index2index_table_name;
    private Map<String,String> hbase_index2index_table_name_for_region;
    private Boolean hbase_split_table_enable;
    private String hbase_index_columnfamily;
    private String hbase_index_column;
    private String hbase_index_table_name;
    private Map<String,String> hbase_index_table_name_for_region;

    // 增加分发模块配置：只区分两个优先级（低优先级：low+mid，高优先级：high）
    private String kafka_output_distribute_bootstrap_servers_low;

    private String kafka_output_distribute_topic_low;

    private String kafka_output_distribute_bootstrap_servers_high;
    private String kafka_output_distribute_topic_high;

    // data mining直传control 配置
    private String kafka_input_datamining_bootstrap_servers;
    private String kafka_input_datamining_topic;
    private String kafka_input_datamining_cg;
    private String kafka_input_datamining_max_poll_records;
    private ArrayList<String> dataming_labelmap_keys;

    public static ControlConfig getInstance(boolean isTestEnv){
        if (INSTANCE == null){
            synchronized (ControlConfig.class){
                if (INSTANCE == null){
                    INSTANCE = readFromJson(isTestEnv);
                }
            }
        }
        return INSTANCE;
    }

    private static ControlConfig readFromJson(boolean isTestEnv){
        InputStream is;
        try {
            if (isTestEnv) {
                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("controlConfigTestEnv.json");
            } else {
                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("controlConfig.json");
            }
            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
            ControlConfig controlConfig = new Gson().fromJson(br, ControlConfig.class);
            return controlConfig;
        } catch (Exception e) {
            return null;
        }
    }
}
