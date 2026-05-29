package com.shopee.map.synchronous;

import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;
import lombok.ToString;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.ExecutionConfig;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@ToString(callSuper = true)

public class SynchronousConfig extends ExecutionConfig.GlobalJobParameters {
    private static final ObjectMapper mapper = new ObjectMapper();
    // 在类中定义本类，就是在SynchronousConfig类内部定义一个SynchronousConfig类型的静态变量。
    // 作用是可以作为全局唯一的配置实例，即单例模式（Singleton Pattern），
    // 这样全局都可以通过 SynchronousConfig.synchronousConfig 访问和复用同一份配置信息，
    // 而不需要每次都新建对象或重复读取配置文件，提高了资源利用率和程序一致性。
    private static SynchronousConfig synchronousConfig;

    // Kafka 安全相关配置
    private String kafka_security_protocol;
    private String kafka_sasl_mechanism;
    private String kafka_sasl_jaas_config;

    // Kafka 相关配置
    private String kafka_need_update_to_es_bootstrap_servers;
    private String kafka_need_update_to_es_topic;
    private String kafka_need_update_to_es_cg;

    // ES 相关配置
    private String es_host;
    private int es_port;
    private String es_username;
    private String es_password;
    private Map<String, String> es_index_name_for_region;
    private Map<String, String> es_pp_name_for_region;
    private int bulk_flush_max_actions;
    private int bulk_flush_interval;
    private int bulk_flush_max_size_mb;
    private String default_prefix;
    // HBase相关配置
    private String hbase_zookeeper_quorum;
    public String hbase_zookeeper_znode_parent;
    private String hbase_security_authentication;
    private String hbase_password;
    private Boolean hbase_split_table_enable;
    private String hbase_columnfamily;
    private String hbase_column;
    private String hbase_index_table_name;
    // 这里用private修饰，是为了封装变量，不允许外部类直接访问（直接SynchronousConfig实例.hbase_index_table_name_for_region会报错）。
    // 但由于本类加了@Data注解，会自动生成public的getter和setter方法，所以本类的实例可以通过get/set方法访问和修改。
    // 也就是说：
    // 1. Synchronous等外部类无法直接访问变量（不能config.hbase_index_table_name_for_region），但可以通过config.getHbase_index_table_name_for_region()读取；
    // 2. 同样地，也可以通过config.setHbase_index_table_name_for_region(...)进行修改，即使它是private；
    // 3. 如果没有setter方法（比如只生成getter或自己删掉setter），那就只能读不能改。
    // 总结：private配合public getter/setter，外部类可通过方法读写，不能直接字段访问，实现了封装+安全+可控。
    private Map<String, String> hbase_index_table_name_for_region;
    private Map<String, String> hbase_pp_table_name_for_region;

    public static SynchronousConfig init(boolean label) throws IOException {
        if (synchronousConfig == null){
            synchronousConfig = readFromjson(label);
        }
        return synchronousConfig;
    }

    public static SynchronousConfig readFromjson(boolean label) throws IOException {
        InputStream resourceAsStream;
        if (label){
            // 测试环境相关配置
            resourceAsStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("synchronousConfigTestEnv.json");
        }
        else {
            // 生产环境相关配置
            resourceAsStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("synchronousConfigProdEnv.json");
        }
        return mapper.readValue(resourceAsStream, SynchronousConfig.class);
    }
}
