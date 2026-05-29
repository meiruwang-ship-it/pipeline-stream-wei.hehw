package com.shopee.map.schema;


import com.google.gson.Gson;
import com.shopee.map.aggregate.AggregateConfig;
import com.shopee.map.aggregate.Init;
import com.shopee.map.aggregate.AggregateConst;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Serializable;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;

import java.util.concurrent.CopyOnWriteArrayList;


@Data
// @Data 注解包含了 @Getter、@Setter、@ToString、@EqualsAndHashCode 和 @RequiredArgsConstructor 的功能。如果同时需要所有字段的构造函数，可以再加上 @AllArgsConstructor 注解
@AllArgsConstructor
// @AllArgsConstructor 是 Lombok 库提供的一个注解，它的主要作用是自动为 Java 类生成一个包含所有字段的构造函数。
public class TraceMsg implements Cloneable, Serializable {

    public static String MODULE_FUSION = "fusion_module";
    public static String MODULE_AGGREGATE = "aggregate_module";
    public static String MODULE_CONTROL = "control_module";
    public static String MODULE_STANDARD = "standard_module";
    public static String MODULE_ACCESS = "access_module";
    public static String MODULE_REFRESH = "refresh_module";
    public static String MODULE_DASHBOARD = "dashboard_module_trace";
    public static String MODULE_HBASE = "just_for_hbase";

    public static String MODULE_DISTRIBUTE = "distribute_module";
    public static String MODULE_SYNCHRONOUS = "synchronous_module";

    public static String PROCESS_SUCCEED = "succeed";
    public static String PROCESS_FAILED = "failed";




    public String version; // source data version
    public String source;
    public String trace_id;
    public String inner_trace_id;
    public String pp_id;
    public String producer;
    public String message_type;
    public String message_content;
    public String raw_message;
    public Boolean has_error;
    public String priority; // kafka topic priority
    public boolean is_test_env;

    public String raw_address;
    public String formatted_address;

    public String index_id;
    public String ods_id;
    public String write_hbase_text;

//    public ArrayList<TraceEvent> event_list;
    public CopyOnWriteArrayList<TraceEvent> event_list;
    public Set<String> error_code_set;
    public long start_time, end_time;
    public String region;
    public long input_process_time;
    public long recall_pp_time;
    public long query_es_time;
    public long recall_es_time;
    public long recall_process_time;
    public long sim_process_time;
    public long call_udf_time;
    public long total_time;
    // merge场景使用
    public String other_index_id;

    private static  Logger logger= LoggerFactory.getLogger(TraceMsg.class);
    public static  AggregateConfig config;
    private static  KafkaProducer<String, String> kafkaProducer ;
    private static  KafkaProducer<String, String> kafkaProducer2 ; // kafka to poi platform

    public static void InitTrace(String configFile) {
        try {
            InputStream is;
            is = Thread.currentThread().getContextClassLoader().getResourceAsStream(configFile);
            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
            AggregateConfig configObj = new Gson().fromJson(br, AggregateConfig.class);
            config = configObj;
        } catch (Exception e) {
            System.out.println("init_trace_exception");
            e.printStackTrace();
        }

        logger= LoggerFactory.getLogger(TraceMsg.class);
        kafkaProducer = initKafkaProducer();
        kafkaProducer2 = initKafkaProducer2(); // kafka to poi platform
    }

    public static void InitTrace(boolean isTestEnv) {
        if (config != null) {
            System.out.println("trace config is not null, kafka_to_poi_platform_server: " + config.kafka_to_poi_platform_server);
            return;
        }
        try {
            String configFile = "traceConfigProdEnv.json";
            if (isTestEnv) {
                configFile = "traceConfigTestEnv.json";
            }
            System.out.println("init_trace_isTestEnv, isTestEnv: " + isTestEnv + ", config file: " + configFile);
            InputStream is;
            is = Thread.currentThread().getContextClassLoader().getResourceAsStream(configFile);
            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
            AggregateConfig configObj = new Gson().fromJson(br, AggregateConfig.class);
            config = configObj;
            System.out.println("trace config: " + GsonUtil.BeanToJson(config));
        } catch (Exception e) {
            System.out.println("init_trace_exception");
            e.printStackTrace();
        }

        logger= LoggerFactory.getLogger(TraceMsg.class);
        kafkaProducer = initKafkaProducer();
        // 初始化TraceKafka——properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafka_trace_server);
        kafkaProducer2 = initKafkaProducer2(); // kafka to poi platform
        // 初始化生产kafka——properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafka_to_poi_platform_server);
    }

    public static void InitDefault() {
        if (config != null) {
            System.out.println("config is not null: " + config);
            return;
        }
        try {
            System.out.println("init_trace_default");
            String configFile = "traceConfigProdEnv.json";
            InputStream is;
            is = Thread.currentThread().getContextClassLoader().getResourceAsStream(configFile);
            BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
            AggregateConfig configObj = new Gson().fromJson(br, AggregateConfig.class);
            config = configObj;
        } catch (Exception e) {
            System.out.println("init_trace_exception");
            e.printStackTrace();
        }

        logger= LoggerFactory.getLogger(TraceMsg.class);
        kafkaProducer = initKafkaProducer();
        kafkaProducer2 = initKafkaProducer2(); // kafka to poi platform
    }


    public TraceMsg() {
        this.trace_id = "";
        this.version = "";
        this.inner_trace_id = CommonUtil.getAlphaNumericString(24);
        this.pp_id = "";
        this.producer = "";
        this.message_type = "";
        this.message_content= "";
        this.raw_message= "";
        this.has_error = false;
        this.priority = "";
        this.event_list = new CopyOnWriteArrayList<>();
        this.error_code_set = new HashSet<String>();
        this.start_time = Instant.now().toEpochMilli();
        this.region = "you_should_update_region";
        this.ods_id = "";
    }

    public static KafkaProducer<String, String> initKafkaProducer() {
        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafka_trace_server);
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");
        properties.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "60000");

        // create the producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);
        return producer;
    }

    public static KafkaProducer<String, String> initKafkaProducer2() {
        System.out.println("poi_platform_kafka server: " + config.kafka_to_poi_platform_server);
        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafka_to_poi_platform_server);
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");
        properties.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "60000");

        // create the producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);
        return producer;
    }

    public static TraceMsg newAggregateTraceMsg() {
        TraceMsg traceMsg = newModuleTraceMsg(TraceMsg.MODULE_AGGREGATE);
        return traceMsg;
    }

    public static TraceMsg newFusionTrackMsg(){
        TraceMsg traceMsg = newModuleTraceMsg(TraceMsg.MODULE_FUSION);
        return traceMsg;
    }

    public static TraceMsg newRefreshTrackMsg(){
        TraceMsg traceMsg = newModuleTraceMsg(TraceMsg.MODULE_REFRESH);
        return traceMsg;
    }


    public static TraceMsg newModuleTraceMsg(String module) {
        if (module.equals(TraceMsg.MODULE_AGGREGATE)
                || module.equals(TraceMsg.MODULE_CONTROL)
                || module.equals(TraceMsg.MODULE_FUSION)
                || module.equals(TraceMsg.MODULE_STANDARD)
                || module.equals(TraceMsg.MODULE_ACCESS)
                || module.equals(TraceMsg.MODULE_DASHBOARD)
                || module.equals(TraceMsg.MODULE_DISTRIBUTE)
                || module.equals(TraceMsg.MODULE_HBASE)
                || module.equals(TraceMsg.MODULE_SYNCHRONOUS)
        ) {
            TraceMsg traceMsg = new TraceMsg();
            traceMsg.producer = module;
            traceMsg.has_error = false;
            return traceMsg;
        }
        return null;
    }

    public static TraceMsg newDashboardTraceMsg() {
        TraceMsg traceMsg = newModuleTraceMsg(TraceMsg.MODULE_DASHBOARD);
        return traceMsg;
    }


    public static TraceMsg newAccessTraceMsg() {
        TraceMsg traceMsg = newModuleTraceMsg(TraceMsg.MODULE_ACCESS);
        return traceMsg;
    }

    public static TraceMsg newStandardizationTraceMsg() {
        TraceMsg traceMsg = newModuleTraceMsg(TraceMsg.MODULE_STANDARD);
        return traceMsg;
    }

    public void write() {
        CopyOnWriteArrayList<TraceEvent> events = this.event_list;
        this.event_list = new CopyOnWriteArrayList<TraceEvent>();
        String msg = GsonUtil.BeanToJson(this);
        this.event_list = events;
    }

    public void addEvent(String type, String msg) {
        TraceEvent event = new TraceEvent(type, msg);
        this.event_list.add(event);
    }

    public void delEvent(String type,String msg){
        TraceEvent event = new TraceEvent(type, msg);
        this.event_list.remove(event);
    }

    public void writeEvents() {
        try {
            this.end_time = Instant.now().toEpochMilli();
            String msg = this.getEventsJson();
            this.sendToKafka(this.trace_id, msg);
        } catch (Exception e) {
            System.out.println("write_events_exception" + CommonUtil.getStackTrace(e));
        }

    }

    public void sendMsgToPoiPlatform(MsgToPoiPlatform msgToPoiPlatform) {
        try {
            if (config == null) {
                this.addEvent("to_init_trace_config", "is_test_env: " + this.is_test_env);
                System.out.println("to init trace, is test env: " + this.is_test_env);
                InitTrace(this.is_test_env);
            }

            String topic = config.kafka_to_poi_platform;
            String msg = GsonUtil.BeanToJson(msgToPoiPlatform);

//            System.out.println("producer: " + kafkaProducer2);
//            System.out.println("msg: " + msg);
//            System.out.println("topic: " + topic);

            // create a producer record
            ProducerRecord<String, String> producerRecord =
                    new ProducerRecord<>(topic, this.trace_id, msg);

            // send data - asynchronous
            kafkaProducer2.send(producerRecord);
            this.addEvent("send_msg_to_poi_platform", msg);
            this.addEvent("poi_platform_kafka", "cluster: " + config.kafka_to_poi_platform_server + ", topic: " + topic);
        } catch (Exception e) {
            System.out.println("send_msg_to_poi_platform_exception" + CommonUtil.getStackTrace(e));
        }

    }

    public void notifyPoiPlatformPipelineDistributeSucceed (String msg) {
        MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_DISTRIBUTE, TraceMsg.PROCESS_SUCCEED,
                        "" + msg,
                        this.trace_id, this.trace_id.replace("poi_platform_task_", "")
                );
        if (this.trace_id.startsWith("poi_platform_task_")) {
            this.sendMsgToPoiPlatform(msgToPoiPlatform);
        }
    }

    public void notifyPoiPlatformPipelineDistributeFailed (String msg) {
        MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_DISTRIBUTE, TraceMsg.PROCESS_FAILED,
                        "" + msg,
                        this.trace_id, this.trace_id.replace("poi_platform_task_", "")
                );
        if (this.trace_id.startsWith("poi_platform_task_")) {
            this.sendMsgToPoiPlatform(msgToPoiPlatform);
        }
    }


    public void notifyPoiPlatformPipelineFusionSucceed (String msg) {
        MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_FUSION, TraceMsg.PROCESS_SUCCEED,
                        "" + msg,
                        this.trace_id, this.trace_id.replace("poi_platform_task_", "")
                );
        if (this.trace_id.startsWith("poi_platform_task_")) {
            this.sendMsgToPoiPlatform(msgToPoiPlatform);
        }
        return;
    }

    public void notifyPoiPlatformPipelineFusionFailed (String msg) {
        MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_FUSION, TraceMsg.PROCESS_FAILED,
                        "" + msg,
                        this.trace_id, this.trace_id.replace("poi_platform_task_", "")
                );
        if (this.trace_id.startsWith("poi_platform_task_")) {
            this.sendMsgToPoiPlatform(msgToPoiPlatform);
        }
    }


    public String getEventsJson() {
        this.message_type = "write_event_list";
        this.message_content = "detail in event_list";
        String msg = GsonUtil.BeanToJson(this);
        return msg;
    }

    public void sendToKafka(String key, String msg) {

        if (config == null) {
            InitTrace(this.is_test_env);
        }

//        System.out.println("producer: " + kafkaProducer);
//        System.out.println("key: " + key);
//        System.out.println("msg: " + msg);
//        System.out.println("topic: " + config.kafka_trace_topic_high);
        // create Producer properties
        String topic = config.kafka_trace_topic_high;

        // create a producer record
        ProducerRecord<String, String> producerRecord =
                new ProducerRecord<>(topic, key, msg);

        // send data - asynchronous
        kafkaProducer.send(producerRecord);
    }

    public void addErrorCode(String code) {
        this.error_code_set.add(code);
    }

    public void sendErrorCode(String code) {
        this.addErrorCode(code);
        this.writeEvents();
    }

    @Override
    public TraceMsg clone() throws CloneNotSupportedException {
        TraceMsg clone = (TraceMsg) super.clone();
        clone.event_list = (CopyOnWriteArrayList<TraceEvent>) this.event_list.clone();
        return clone;

    }
}


