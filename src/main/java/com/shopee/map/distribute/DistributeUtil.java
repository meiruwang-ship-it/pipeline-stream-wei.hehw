package com.shopee.map.distribute;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

public class DistributeUtil {

    public static KafkaSource<Tuple3<MQSchema,String,TraceMsg>> getKfkSource(String topic, String cg, String label, String servers) {
        // TODO:增加配置化模块
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", servers);
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");

        return KafkaSource.<Tuple3<MQSchema,String,TraceMsg>>builder()
                .setStartingOffsets(OffsetsInitializer.latest())
                .setTopics(topic)
                .setDeserializer(new KafkaRecordDeserializationSchema<Tuple3<MQSchema, String,TraceMsg>>() {
                    @Override
                    public void deserialize(ConsumerRecord<byte[], byte[]> consumerRecord, Collector<Tuple3<MQSchema, String,TraceMsg>> collector) throws IOException {
                        // 初始化trace
                        TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_DISTRIBUTE);
                        traceMsg.priority = label;
                        String rawMsg = new String(consumerRecord.value());
                        traceMsg.addEvent("raw msg","raw msg:"+new String(consumerRecord.value()));
                        Distribute.LOGGER.info("rawMsg:"+rawMsg);
                        try {
                            MQSchema mqSchema = GsonUtil.GsonToBean(rawMsg, MQSchema.class);
                            String traceId = mqSchema.getDebug_info().getTrace_id();
                            String region = mqSchema.getRegion();
                            String version = mqSchema.getDebug_info().getVersion();
                            traceMsg.trace_id = traceId;
                            traceMsg.region = region;
                            traceMsg.version = version;
                            traceMsg.addEvent("data init success","mqSchema:"+GsonUtil.BeanToJson(mqSchema));
                            collector.collect(new Tuple3<>(mqSchema,label,traceMsg));
                        }
                        catch (Exception e){
                            DistributeConst.traceLog(traceMsg,"data init failed", CommonUtil.getStackTrace(e),DistributeConst.INVALID_MSG_ERROR);
                            Distribute.LOGGER.error("data init failed,stacktrace:"+CommonUtil.getStackTrace(e));
                        }


                    }

                    @Override
                    public TypeInformation<Tuple3<MQSchema, String,TraceMsg>> getProducedType() {
                        return TypeInformation.of(new TypeHint<Tuple3<MQSchema, String,TraceMsg>>() {});
                    }
                })
                .setGroupId(cg)
                .setProperties(properties)
                .build();
    }

    public static KafkaSink<Tuple2<String,String>> getKfkSink(String topic, String outputKfkServers){
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", outputKfkServers);
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");
        properties.setProperty("max.request.size","10485760");
//        properties.setProperty(ProducerConfig)

        return KafkaSink.<Tuple2<String,String>>builder().setKafkaProducerConfig(properties)
                .setDeliverGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new KafkaRecordSerializationSchema<Tuple2<String,String>>() {
                    @Override
                    public ProducerRecord<byte[], byte[]> serialize(Tuple2<String, String> stringStringTuple2, KafkaSinkContext kafkaSinkContext, Long aLong) {
                        String indexId = stringStringTuple2.f0;
                        String distributeInfo = stringStringTuple2.f1;
                        return new ProducerRecord<>(topic,indexId.getBytes(StandardCharsets.UTF_8),distributeInfo.getBytes(StandardCharsets.UTF_8));
                    }
                })
                .build();


    }
}
