package com.shopee.map.aggregate;

import com.shopee.map.schema.CommonConfig;

import java.util.HashMap;

public class AggregateConfig extends CommonConfig {

    public String kafka_input_control_bootstrap_servers_high;
    public String kafka_input_control_topic_high;
    public String kafka_input_control_cg_high;
    public String kafka_input_control_max_poll_records_high;

    public String kafka_input_control_bootstrap_servers_mid;
    public String kafka_input_control_topic_mid;
    public String kafka_input_control_cg_mid;
    public String kafka_input_control_max_poll_records_mid;

    public String kafka_input_control_bootstrap_servers_low;
    public String kafka_input_control_topic_low;
    public String kafka_input_control_cg_low;
    public String kafka_input_control_max_poll_records_low;

    public String kafka_input_extent_bootstrap_servers;
    public String kafka_input_extent_topic;
    public String kafka_input_extent_cg;
    public String kafka_input_extent_max_poll_records;

    public String kafka_sasl_jaas_config;
    public String kafka_sasl_mechanism;
    public String kafka_security_protocol;


//    input kafka
//    public String kafka_input_cluster;
//    public String kafka_input_topic_low;
//    public String kafka_input_topic_mid;
//    public String kafka_input_topic_high;
//    public String kafka_input_user;
//    public String kafka_input_passwd;

    public String kafka_output_bootstrap_servers;
    public String kafka_output_bootstrap_servers_high;
    public String kafka_output_bootstrap_servers_mid;
    public String kafka_output_bootstrap_servers_low;
    public String kafka_output_bootstrap_servers_extent;

    //    output kafka for control module
    public String kafka_output_topic_low;
    public String kafka_output_topic_mid;
    public String kafka_output_topic_high;
    public String kafka_output_topic_extent;

    //    output kafka to access module
    public String access_kafka_input_cluster;
    public String access_kafka_input_topic_low;
    public String access_kafka_input_topic_mid;
    public String access_kafka_input_topic_high;
    public String access_kafka_input_topic_sasl_jaas_config;


    public String kafka_trace_server;
    public String kafka_trace_topic_high;

    public String kafka_to_poi_platform_server;
    public String kafka_to_poi_platform;

//    hbase
    public String hbase_security_authentication;
    public String hbase_security_user;
    public String hbase_security_passwd;
    public String hbase_zookeeper_quorum;
    public String hbase_zookeeper_znode_parent;


//ES
    public String es_user;
    public String es_passwd;
    public String es_domain;
    int es_port;
    public String es_index_id;
    public String es_index_ph;
    public String es_index_ph_risk;
    public String es_index_th;
    public String es_index_my;
    public String es_index_vn;
    public String es_index_br;
    public String es_index_tw;
    public String es_index_sg;
    public String es_geo_distance;
    int es_recall_size;

//    milvus
    public String milvus_user;
    public String milvus_password;
    public String milvus_uri;
    public String milvus_db;
    public String milvus_collection_id;
    public String milvus_collection_my;
    public String milvus_collection_th;
    public String milvus_collection_ph;
    public String milvus_collection_vn;
    int milvus_recall_size;
    boolean enable_vector;
    public HashMap<String, Boolean> enable_vector_region = new HashMap<>();

//    similarity
    public String sim_domain;
    public double sim_threshold;
    public boolean enable_udf_trace;

    public boolean bypass_udf_model;


//    public static AggregateConfig  LoadConfigFile(boolean isTestEnv) {
//        InputStream is;
//        try {
//            if (isTestEnv) {
//                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("aggregateConfigTestEnv.json");
//            } else {
//                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("aggregateConfigProdEnv.json");
//            }
//            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
//            AggregateConfig configObj = new Gson().fromJson(br, AggregateConfig.class);
//            return configObj;
//        } catch (Exception e) {
//            return null;
//        }
//    }
}


