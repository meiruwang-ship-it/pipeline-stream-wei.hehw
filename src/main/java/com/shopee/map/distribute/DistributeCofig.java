package com.shopee.map.distribute;

import lombok.Data;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.ExecutionConfig;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.util.Map;

@Data
public class DistributeCofig extends ExecutionConfig.GlobalJobParameters {
    private static final ObjectMapper mapper = new ObjectMapper();
    public static DistributeCofig distributeCofig;

    public String kafka_security_protocol;
    public String kafka_sasl_mechanism;
    public String kafka_sasl_jaas_config;

    public String kafka_input_control_bootstrap_servers_high;
    public String kafka_input_control_topic_high;
    public String kafka_input_control_cg_high;

    public String kafka_input_control_bootstrap_servers_low;
    public String kafka_input_control_topic_low;
    public String kafka_input_control_cg_low;

    public String kafka_output_search_bootstrap_servers_high;
    public String kafka_output_search_topic_high;

    public String hbase_zookeeper_quorum;
    public String hbase_zookeeper_znode_parent;
    public String hbase_security_authentication;
    public String hbase_password;
    public  Boolean hbase_split_table_enable;
    public String hbase_columnfamily;
    public String hbase_column;
    public String hbase_index_table_name;
    private Map<String,String> hbase_index_table_name_for_region;

    public String hourly_distribute_hdfs_path;

    public static DistributeCofig init(boolean label) throws IOException {
        if (distributeCofig == null){
            distributeCofig = readFromjson(label);
        }
        return distributeCofig;
    }


    public static DistributeCofig readFromjson(boolean label) throws IOException {
        InputStream resourceAsStream;
        if (label){
            // 测试环境相关配置
            resourceAsStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("distributeConfigTestEnv.json");
        }
        else {
            // 生产环境相关配置
            resourceAsStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("distributeConfig.json");
        }
        return mapper.readValue(resourceAsStream, DistributeCofig.class);
    }
}
