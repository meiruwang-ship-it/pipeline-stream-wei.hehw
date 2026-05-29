package com.shopee.map.access;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;

import java.util.Properties;

public class GetFlinkKafkaInteractor {
    private AccessConfig accessConfig;
    public GetFlinkKafkaInteractor(AccessConfig accessConfig){
        this.accessConfig = accessConfig;
    }

    public Properties inputLowProperties() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", this.accessConfig.getKafka_input_cluster());
        properties.setProperty("group.id", this.accessConfig.getKafka_input_topic_group_id());
        properties.setProperty("max.poll.records",this.accessConfig.getKafka_input_max_poll_records_low());
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", this.accessConfig.getKafka_input_topic_sasl_jaas_config());

        return properties;
    }

    public Properties inputMidProperties() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", this.accessConfig.getKafka_input_cluster());
        properties.setProperty("group.id", this.accessConfig.getKafka_input_topic_group_id());
        properties.setProperty("max.poll.records",this.accessConfig.getKafka_input_max_poll_records_mid());
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", this.accessConfig.getKafka_input_topic_sasl_jaas_config());

        return properties;
    }

    public Properties inputHighProperties() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", this.accessConfig.getKafka_input_cluster());
        properties.setProperty("group.id", this.accessConfig.getKafka_input_topic_group_id());
        properties.setProperty("max.poll.records",this.accessConfig.getKafka_input_max_poll_records_high());
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", this.accessConfig.getKafka_input_topic_sasl_jaas_config());

        return properties;
    }

    public FlinkKafkaConsumer<String> getInputLowKafka() {
        final String kafka_input_topic_low = this.accessConfig.getKafka_input_topic_low();
        Properties properties = this.inputLowProperties();
        return new FlinkKafkaConsumer<>(kafka_input_topic_low, new SimpleStringSchema(), properties);
    }

    public FlinkKafkaConsumer<String> getInputMidKafka() {
        final String kafka_input_topic_low = this.accessConfig.getKafka_input_topic_mid();
        Properties properties = this.inputMidProperties();
        return new FlinkKafkaConsumer<>(kafka_input_topic_low, new SimpleStringSchema(), properties);
    }

    public FlinkKafkaConsumer<String> getInputHighKafka() {
        final String kafka_input_topic_low = this.accessConfig.getKafka_input_topic_high();
        Properties properties = this.inputHighProperties();
        return new FlinkKafkaConsumer<>(kafka_input_topic_low, new SimpleStringSchema(), properties);
    }

    public Properties outputLowProperties() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", this.accessConfig.getKafka_output_cluster());
        properties.setProperty("max.poll.records","20");
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", this.accessConfig.getKafka_output_topic_sasl_jaas_config());

        return properties;
    }

    public Properties outputMidProperties() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", this.accessConfig.getKafka_output_cluster());
        properties.setProperty("max.poll.records","20");
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", this.accessConfig.getKafka_output_topic_sasl_jaas_config());

        return properties;
    }

    public Properties outputHighProperties() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", this.accessConfig.getKafka_output_cluster());
        properties.setProperty("max.poll.records","20");
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", this.accessConfig.getKafka_output_topic_sasl_jaas_config());

        return properties;
    }

    public FlinkKafkaProducer<String> getOutputLowKafka() {
        final String topic = this.accessConfig.getKafka_output_topic_low();
        Properties properties = this.outputLowProperties();
        return new FlinkKafkaProducer<>(topic, new SimpleStringSchema(), properties);
    }

    public FlinkKafkaProducer<String> getOutputMidKafka() {
        final String topic = this.accessConfig.getKafka_output_topic_mid();
        Properties properties = this.outputMidProperties();
        return new FlinkKafkaProducer<>(topic, new SimpleStringSchema(), properties);
    }

    public FlinkKafkaProducer<String> getOutputHighKafka() {
        final String topic = this.accessConfig.getKafka_output_topic_high();
        Properties properties = this.outputHighProperties();
        return new FlinkKafkaProducer<>(topic, new SimpleStringSchema(), properties);
    }


}
