package com.shopee.map.standardization;

import com.google.gson.Gson;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.HashMap;

@Data
//@Data 注解综合了多个 Lombok 注解的功能，它相当于同时使用了 @Getter、@Setter、@ToString、@EqualsAndHashCode 和 @RequiredArgsConstructor 这几个注解。具体来说：
//
//@Getter：为类中的所有非静态字段自动生成 getter 方法，方便外部访问这些字段的值。
//@Setter：为类中的所有非静态字段自动生成 setter 方法，允许外部修改这些字段的值。
//@ToString：自动生成 toString 方法，用于将对象的信息以字符串形式输出，方便调试和日志记录。
//@EqualsAndHashCode：自动生成 equals 和 hashCode 方法，用于比较对象的内容是否相等以及在哈希集合（如 HashSet、HashMap）中使用。
//@RequiredArgsConstructor：为类中所有使用 final 修饰或者使用 @NonNull 注解的字段生成一个包含这些字段的构造函数。
public class StandardizationConfig {

    private static StandardizationConfig INSTANCE;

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
    String kafka_input_topic_std_extent;
    String kafka_input_topic_risk;
    String kafka_input_topic_risk_group_id;


    // output kafka
    String kafka_output_cluster;
    String kafka_output_topic_low;
    String kafka_output_topic_mid;
    String kafka_output_topic_high;
    String kafka_output_topic_sasl_jaas_config;
    String kafka_output_topic_std_extent;
    String kafka_output_topic_agg_extent;
    String kafka_output_topic_risk;

    // hbase
    String hbase_security_passwd;
    String hbase_zookeeper_quorum;
    String hbase_zookeeper_znode_parent;

    String pp_table;
    HashMap<String, String> pp_table_for_region;
    String ods_pp_mapping_hbase_table;
    HashMap<String, String> ods_pp_mapping_hbase_table_for_region;
    String ner_result_table;
    HashMap<String, String> ner_result_table_for_region;
    String index_table;
    HashMap<String, String> index_table_for_region;
    String ods_table;
    HashMap<String, String> ods_table_for_region;
    String index_pps_relation_table;
    HashMap<String, String> index_pps_relation_table_for_region;
    boolean hbase_split_table_enable = false;
    String vector_table_name;
    HashMap<String, String> vector_table_name_for_region;
    boolean enable_vector = false;
    HashMap<String, Boolean> enable_vector_region;
    String vector_api_uri;
    String vn_fmt_admin_mapping_table;
    String vn_pp_to_filter_table;
    String br_zipcode_latlng_mapping_table;
    String br_zipcode_street_mapping_table;
    String sg_zipcode_table;
    String id_llm_fmt_table;
    String br_std_address_mapping_table;
    String id_latlng_to_zipcode_mapping_table;
    String th_latlng_to_zipcode_mapping_table;
    String br_latlng_to_zipcode_mapping_table;
    String th_std_address_mapping_table;

    private StandardizationConfig() {}

    public static StandardizationConfig getInstance(boolean isTestEnv) {
        if(INSTANCE == null) {
            INSTANCE = LoadConfigFile(isTestEnv);
        }
        return INSTANCE;
    }


    public static StandardizationConfig LoadConfigFile(boolean isTestEnv) {
        InputStream is;
        try {
            if (isTestEnv) {
                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("standardizationConfigTestEnv.json");
            } else {
                is = Thread.currentThread().getContextClassLoader().getResourceAsStream("standardizationConfig.json");
            }
            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
            StandardizationConfig configObj = new Gson().fromJson(br, StandardizationConfig.class);
            // fromJson 方法用于将 JSON 数据解析为指定类型的 Java 对象。这里将 BufferedReader 中的 JSON 数据解析为 StandardizationConfig 类的对象。
            return configObj;
        } catch (Exception e) {
            return null;
        }
    }

}


