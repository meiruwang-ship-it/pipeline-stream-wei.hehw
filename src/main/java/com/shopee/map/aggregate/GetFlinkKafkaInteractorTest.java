package com.shopee.map.aggregate;

import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.junit.jupiter.api.Test;


class GetFlinkKafkaInteractorTest {

    @Test
    void initTest() throws Exception {
        Init.init("config.json", "");
        AggregateConfig config = Init.config;

    }

    @Test
    void getHighKafka() throws Exception {
        Init.init("config.json", "");
        AggregateConfig config = Init.config;
        GetFlinkKafkaInteractor interactor = new GetFlinkKafkaInteractor(config);
        FlinkKafkaConsumer<String> consumer = interactor.getHighKafka();
        System.out.println("ok");
    }

    @Test
    void getMidKafka() {
    }

    @Test
    void getLowKafka() throws Exception {
        Init.init("config.json", "");
        AggregateConfig config = Init.config;
        GetFlinkKafkaInteractor interactor = new GetFlinkKafkaInteractor(config);
        FlinkKafkaConsumer<String> consumer = interactor.getLowKafka();
        System.out.println("ok");
    }

    @Test
    void kafkaSasl() {
    }
}