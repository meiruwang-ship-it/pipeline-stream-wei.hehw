package com.shopee.map.control;

import lombok.NoArgsConstructor;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.*;

@NoArgsConstructor
public class GetFlinkKafkaInteractor implements Serializable {
    private ControlConfig controlConfig;
    public GetFlinkKafkaInteractor(ControlConfig controlConfig){
        this.controlConfig = controlConfig;
    }
    public FlinkKafkaConsumer<String> getHighKafka(String label) throws Exception {
        if (Objects.equals(label, ControlConst.standardLabel)){
            Properties base = new Properties();
            Properties properties = kafkaSasl(controlConfig, base);
            String kafka_input_bootstrap_servers_high = controlConfig.getKafka_input_standard_bootstrap_servers_high();
            String kafka_input_topic_high = controlConfig.getKafka_input_standard_topic_high();
            String kafka_input_cg_high = controlConfig.getKafka_input_standard_cg_high();
            String kafka_input_max_poll_records_high = controlConfig.getKafka_input_standard_max_poll_records_high();
            properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers_high);
            properties.setProperty("group.id",kafka_input_cg_high);
            properties.setProperty("max.poll.records",kafka_input_max_poll_records_high);
            return new FlinkKafkaConsumer<String>(kafka_input_topic_high,new SimpleStringSchema(),properties);
        } else if (Objects.equals(label,ControlConst.aggregateLabel)) {
            Properties base = new Properties();
            Properties properties = kafkaSasl(controlConfig, base);
            String kafka_input_bootstrap_servers_high = controlConfig.getKafka_input_aggregate_bootstrap_servers_high();
            String kafka_input_topic_high = controlConfig.getKafka_input_aggregate_topic_high();
            String kafka_input_cg_high = controlConfig.getKafka_input_aggregate_cg_high();
            String kafka_input_max_poll_records_high = controlConfig.getKafka_input_aggregate_max_poll_records_high();
            properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers_high);
            properties.setProperty("group.id",kafka_input_cg_high);
            properties.setProperty("max.poll.records",kafka_input_max_poll_records_high);
            return new FlinkKafkaConsumer<String>(kafka_input_topic_high,new SimpleStringSchema(),properties);

        }
        else {
            Control.LOGGER.error("label error,must be standard or aggregate");
            throw new Exception("label error,must be standard or aggregate");
        }
    }

    public FlinkKafkaConsumer<String> getMidKafka(String label) throws Exception {
        if (Objects.equals(label,ControlConst.standardLabel)) {
            Properties base = new Properties();
            Properties properties = kafkaSasl(controlConfig, base);
            String kafka_input_bootstrap_servers_mid = controlConfig.getKafka_input_standard_bootstrap_servers_mid();
            String kafka_input_topic_mid = controlConfig.getKafka_input_standard_topic_mid();
            String kafka_input_cg_mid = controlConfig.getKafka_input_standard_cg_mid();
            String kafka_input_max_poll_records_mid = controlConfig.getKafka_input_standard_max_poll_records_mid();
            properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers_mid);
            properties.setProperty("group.id",kafka_input_cg_mid);
            properties.setProperty("max.poll.records",kafka_input_max_poll_records_mid);
            return new FlinkKafkaConsumer<String>(kafka_input_topic_mid,new SimpleStringSchema(),properties);
        } else if (Objects.equals(label,ControlConst.aggregateLabel)) {
            Properties base = new Properties();
            Properties properties = kafkaSasl(controlConfig, base);
            String kafka_input_bootstrap_servers_mid = controlConfig.getKafka_input_aggregate_bootstrap_servers_mid();
            String kafka_input_topic_mid = controlConfig.getKafka_input_aggregate_topic_mid();
            String kafka_input_cg_mid = controlConfig.getKafka_input_aggregate_cg_mid();
            String kafka_input_max_poll_records_mid = controlConfig.getKafka_input_aggregate_max_poll_records_mid();
            properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers_mid);
            properties.setProperty("group.id",kafka_input_cg_mid);
            properties.setProperty("max.poll.records",kafka_input_max_poll_records_mid);
            return new FlinkKafkaConsumer<String>(kafka_input_topic_mid,new SimpleStringSchema(),properties);
        }
        else {
            Control.LOGGER.error("label error,must be standard or aggregate");
            throw new Exception("label error,must be standard or aggregate");
        }

    }

    public FlinkKafkaConsumer<String> getLowKafka(String label) throws Exception {
        if (Objects.equals(label,ControlConst.standardLabel)){
            Properties base = new Properties();
            Properties properties = kafkaSasl(controlConfig, base);
            String kafka_input_bootstrap_servers_low = controlConfig.getKafka_input_standard_bootstrap_servers_low();
            String kafka_input_topic_low = controlConfig.getKafka_input_standard_topic_low();
            String kafka_input_cg_low = controlConfig.getKafka_input_standard_cg_low();
            String kafka_input_max_poll_records_low = controlConfig.getKafka_input_standard_max_poll_records_low();
            properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers_low);
            properties.setProperty("group.id",kafka_input_cg_low);
            properties.setProperty("max.poll.records",kafka_input_max_poll_records_low);
            return new FlinkKafkaConsumer<String>(kafka_input_topic_low,new SimpleStringSchema(),properties);
        } else if (Objects.equals(label,ControlConst.aggregateLabel)) {
            Properties base = new Properties();
            Properties properties = kafkaSasl(controlConfig, base);
            String kafka_input_bootstrap_servers_low = controlConfig.getKafka_input_aggregate_bootstrap_servers_low();
            String kafka_input_topic_low = controlConfig.getKafka_input_aggregate_topic_low();
            String kafka_input_cg_low = controlConfig.getKafka_input_aggregate_cg_low();
            String kafka_input_max_poll_records_low = controlConfig.getKafka_input_aggregate_max_poll_records_low();
            properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers_low);
            properties.setProperty("group.id",kafka_input_cg_low);
            properties.setProperty("max.poll.records",kafka_input_max_poll_records_low);
            return new FlinkKafkaConsumer<String>(kafka_input_topic_low,new SimpleStringSchema(),properties);
        }
        else {
            Control.LOGGER.error("label error,must be standard or aggregate");
            throw new Exception("label error,must be standard or aggregate");
        }

    }



    public static Properties kafkaSasl(ControlConfig controlConfig,Properties properties){
        String kafka_sasl_jaas_config = controlConfig.getKafka_sasl_jaas_config();
        String kafka_sasl_mechanism = controlConfig.getKafka_sasl_mechanism();
        String kafka_security_protocol = controlConfig.getKafka_security_protocol();
        properties.setProperty("security.protocol",kafka_security_protocol);
        properties.setProperty("sasl.mechanism",kafka_sasl_mechanism);
        properties.setProperty("sasl.jaas.config",kafka_sasl_jaas_config);
        return properties;

    }

    public FlinkKafkaProducer<String> getHighKafkaOut(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(controlConfig, base);
        String kafka_output_topic_high = controlConfig.getKafka_output_topic_high();
        String kafka_output_bootstrap_servers_high = controlConfig.getKafka_output_bootstrap_servers_high();
        properties.setProperty("bootstrap.servers",kafka_output_bootstrap_servers_high);
        properties.setProperty("max.request.size","10485760");
        return new FlinkKafkaProducer<String>(kafka_output_topic_high,new SimpleStringSchema(),properties);

    }

    public FlinkKafkaProducer<String> getMidKafkaOut(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(controlConfig, base);
        String kafka_output_topic_mid = controlConfig.getKafka_output_topic_mid();
        String kafka_output_bootstrap_servers_mid = controlConfig.getKafka_output_bootstrap_servers_mid();
        properties.setProperty("bootstrap.servers",kafka_output_bootstrap_servers_mid);
        properties.setProperty("max.request.size","10485760");
        return new FlinkKafkaProducer<String>(kafka_output_topic_mid,new SimpleStringSchema(),properties);
    }

    public FlinkKafkaProducer<String> getLowKafkaOut(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(controlConfig, base);
        String kafka_output_topic_low = controlConfig.getKafka_output_topic_low();
        String kafka_output_bootstrap_servers_low = controlConfig.getKafka_output_bootstrap_servers_low();
        properties.setProperty("bootstrap.servers",kafka_output_bootstrap_servers_low);
        properties.setProperty("max.request.size","10485760");
        return new FlinkKafkaProducer<String>(kafka_output_topic_low,new SimpleStringSchema(),properties);
    }


    public KafkaSource<String> getDataminingKafka(){
        Properties base = new Properties();
        Properties properties = kafkaSasl(controlConfig, base);
        String kafka_input_bootstrap_servers = controlConfig.getKafka_input_datamining_bootstrap_servers();
        String kafka_input_topic = controlConfig.getKafka_input_datamining_topic();
        String kafka_input_cg = controlConfig.getKafka_input_datamining_cg();
        String kafka_input_max_poll_records = controlConfig.getKafka_input_datamining_max_poll_records();
        properties.setProperty("bootstrap.servers",kafka_input_bootstrap_servers);
        properties.setProperty("group.id",kafka_input_cg);
        properties.setProperty("max.poll.records",kafka_input_max_poll_records);
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setTopics(kafka_input_topic)
                .setProperties(properties)
                .setDeserializer(new KafkaRecordDeserializationSchema<String>() {
                    @Override
                    public void deserialize(ConsumerRecord<byte[], byte[]> consumerRecord, Collector<String> collector) throws IOException {
                        collector.collect(new String(consumerRecord.value(), StandardCharsets.UTF_8));
                    }

                    @Override
                    public TypeInformation<String> getProducedType() {
                        return TypeInformation.of(String.class);
                    }
                })
                .setStartingOffsets(OffsetsInitializer.latest())
                .build();
        return kafkaSource;


    }


}
