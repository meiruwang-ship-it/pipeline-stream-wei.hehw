package com.shopee.map.aggregate;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer011;

import java.util.Properties;

public class GetFlinkKafkaInteractor {
    private AggregateConfig config;
    public GetFlinkKafkaInteractor(AggregateConfig config){
        this.config = config;
    }
    public FlinkKafkaConsumer<String> getHighKafka(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(config, base);
        String kafka_input_bootstrap_servers_high = config.kafka_input_control_bootstrap_servers_high;
        String kafka_input_topic_high = config.kafka_input_control_topic_high;
        String kafka_input_cg_high = config.kafka_input_control_cg_high;
        String kafka_input_max_poll_records_high = config.kafka_input_control_max_poll_records_high;
        properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers_high);
        properties.setProperty("group.id",kafka_input_cg_high);
        properties.setProperty("max.poll.records",kafka_input_max_poll_records_high);
        return new FlinkKafkaConsumer<String>(kafka_input_topic_high,new SimpleStringSchema(),properties);
    }

    public FlinkKafkaConsumer<String> getMidKafka(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(config, base);
        String kafka_input_bootstrap_servers = config.kafka_input_control_bootstrap_servers_mid;
        String kafka_input_topic = config.kafka_input_control_topic_mid;
        String kafka_input_cg = config.kafka_input_control_cg_mid;
        String kafka_input_max_poll_records = config.kafka_input_control_max_poll_records_mid;
        properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers);
        properties.setProperty("group.id",kafka_input_cg);
        properties.setProperty("max.poll.records",kafka_input_max_poll_records);
        return new FlinkKafkaConsumer<String>(kafka_input_topic,new SimpleStringSchema(),properties);
    }

    public FlinkKafkaConsumer<String> getLowKafka(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(config, base);
        String kafka_input_bootstrap_servers = config.kafka_input_control_bootstrap_servers_low;
        String kafka_input_topic = config.kafka_input_control_topic_low;
        String kafka_input_cg = config.kafka_input_control_cg_low;
        String kafka_input_max_poll_records = config.kafka_input_control_max_poll_records_low;
        properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers);
        properties.setProperty("group.id",kafka_input_cg);
        properties.setProperty("max.poll.records",kafka_input_max_poll_records);
        return new FlinkKafkaConsumer<String>(kafka_input_topic,new SimpleStringSchema(),properties);
    }

    public FlinkKafkaProducer<String> getTraceKafka(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(config, base);
        String kafka_output_bootstrap_servers = config.kafka_trace_server;
        String kafka_output_topic = config.kafka_trace_topic_high;
        properties.setProperty("bootstrap.servers",kafka_output_bootstrap_servers);
        properties.setProperty("delivery.timeout.ms", "300000");
        return new FlinkKafkaProducer<String>(kafka_output_topic,new SimpleStringSchema(),properties);
    }

    public FlinkKafkaConsumer<String> getExtentKafkaInput(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(config, base);
        String kafka_input_bootstrap_servers = config.kafka_input_extent_bootstrap_servers;
        String kafka_input_topic = config.kafka_input_extent_topic;
        String kafka_input_cg = config.kafka_input_extent_cg;
        String kafka_input_max_poll_records = config.kafka_input_extent_max_poll_records;
        properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers);
        properties.setProperty("group.id",kafka_input_cg);
        properties.setProperty("max.poll.records",kafka_input_max_poll_records);
        return new FlinkKafkaConsumer<String>(kafka_input_topic,new SimpleStringSchema(),properties);
    }





    public static Properties kafkaSasl(AggregateConfig config,Properties properties){
        String kafka_sasl_jaas_config = config.kafka_sasl_jaas_config;
        String kafka_sasl_mechanism = config.kafka_sasl_mechanism;
        String kafka_security_protocol = config.kafka_security_protocol;
        properties.setProperty("security.protocol",kafka_security_protocol);
        properties.setProperty("sasl.mechanism",kafka_sasl_mechanism);
        properties.setProperty("sasl.jaas.config",kafka_sasl_jaas_config);
        return properties;

    }

    public FlinkKafkaProducer<String> getHighKafkaOut(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(config, base);
        String kafka_output_topic = config.kafka_output_topic_high;
        String kafka_output_bootstrap_servers = config.kafka_output_bootstrap_servers_high;
        properties.setProperty("bootstrap.servers",kafka_output_bootstrap_servers);
        return new FlinkKafkaProducer<String>(kafka_output_topic,new SimpleStringSchema(),properties);

    }

    public FlinkKafkaProducer<String> getMidKafkaOut(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(config, base);
        String kafka_output_topic = config.kafka_output_topic_mid;
        String kafka_output_bootstrap_servers = config.kafka_output_bootstrap_servers_mid;
        properties.setProperty("bootstrap.servers",kafka_output_bootstrap_servers);
        return new FlinkKafkaProducer<String>(kafka_output_topic,new SimpleStringSchema(),properties);
    }

    public FlinkKafkaProducer<String> getLowKafkaOut(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(config, base);
        String kafka_output_topic = config.kafka_output_topic_low;
        String kafka_output_bootstrap_servers = config.kafka_output_bootstrap_servers_low;
        properties.setProperty("bootstrap.servers",kafka_output_bootstrap_servers);
        return new FlinkKafkaProducer<String>(kafka_output_topic,new SimpleStringSchema(),properties);

    }

    public FlinkKafkaProducer<String> getExtentKafkaOut(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(config, base);
        String kafka_output_topic = config.kafka_output_topic_extent;
        String kafka_output_bootstrap_servers = config.kafka_output_bootstrap_servers_extent;
        properties.setProperty("bootstrap.servers",kafka_output_bootstrap_servers);
        return new FlinkKafkaProducer<String>(kafka_output_topic,new SimpleStringSchema(),properties);

    }




}
