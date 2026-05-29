package com.shopee.map.dashboard;

import com.shopee.map.access.InputMessage;
import com.shopee.map.aggregate.AggregateConfig;
import com.shopee.map.aggregate.AggregateConst;
import com.shopee.map.aggregate.Init;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.StatisticSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/12/07 17:55
 */
public class FlinkKafkaFunction {

    private static final Logger logger = LoggerFactory.getLogger(FlinkKafkaFunction.class);

    public static void main(String[] args) throws Exception {
        // ToDo 0.env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 开启checkpoint，使用EXACTLY_ONCE语义
        env.enableCheckpointing(30000l, CheckpointingMode.valueOf("EXACTLY_ONCE"));
        env.setParallelism(200);
        env.getCheckpointConfig().setCheckpointTimeout(25 * 60 * 1000);
        // table env 建立
        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        //StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, bsSettings);
        // 配置信息
        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties cmdProperties = parameterTool.getProperties();
        String traceConfigFile = cmdProperties.getProperty("traceConfigFile");
        Init.initTraceConfig(traceConfigFile);

        AggregateConfig config = Init.traceConfig;

        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafka_trace_server);
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
//        properties.setProperty("group.id", config.kafka_input_standard_cg_high);
        properties.setProperty("group.id", "map_poi_pipeline_trace_consumer_dashboard_process");
        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");
        properties.setProperty("flink.kafka.consumer.fetch.max.bytes", "512000000");

        String topic1 = config.kafka_trace_topic_high;
        FlinkKafkaConsumer<String> kafkaConsummer = new FlinkKafkaConsumer<>(topic1, new SimpleStringSchema(), properties);
        kafkaConsummer.setStartFromLatest();

        DataStream<String> sourceDatastream = env.addSource(kafkaConsummer)
                .name("connnect kafka").setParallelism(64);

        // 创建基于process time的滚动时间窗口:统计处理量
        sourceDatastream
                .flatMap(new FlatMapFunction<String, StatisticSchema.MysqlSchema>() {
                    @Override
                    public void flatMap(String s, Collector<StatisticSchema.MysqlSchema> collector) throws Exception {
                        logger.error(s);
                        if (s.contains(TraceMsg.MODULE_DASHBOARD)){
                            return;
                        }

                        //TraceMsg thisTraceMsg = TraceMsg.newDashboardTraceMsg();
                        //thisTraceMsg.raw_message = s;
                        //thisTraceMsg.addEvent("receiver_msg", "detail in raw msg");

                        TraceMsg mq = GsonUtil.GsonToBean(s, TraceMsg.class);
                        if (null == mq) {
                            //thisTraceMsg.addEvent("gson_to_bean", "gson_null");
                            //thisTraceMsg.writeEvents();

                            logger.error("这里转换为null，后面不执行了");
                            return;
                        }
                        
                        // 早期检查版本号长度和格式，避免后续处理问题
                        if (mq.version != null && mq.version.length() >= 32) {
                            logger.warn("Early version length check: version too long, length: {}", mq.version.length());
                        }
                        
                        // 验证版本号格式是否符合 YYYYMMDD-HHMM 格式
                        if (mq.version != null && !isValidVersionFormat(mq.version)) {
                            logger.warn("Invalid version format, skipping record. Version: {}", mq.version);
                            return;
                        }
                        //List<StatisticSchema.MysqlSchema> mysqlSchemas = msgTransList(mq, thisTraceMsg);
                        List<StatisticSchema.MysqlSchema> mysqlSchemas = msgTransList(mq);
                        if (mysqlSchemas.isEmpty()) {
                            logger.error("没有任何需要统计的数据");
                            //thisTraceMsg.addEvent("return", "mysqlSchemas.isEmpty");
                            //thisTraceMsg.writeEvents();
                        } else {
                            mysqlSchemas.forEach(collector::collect);
                        }
                    }
                }).returns(StatisticSchema.MysqlSchema.class)
                .filter(Objects::nonNull)
                .keyBy(new KeySelector<StatisticSchema.MysqlSchema, StatisticSchema.Key>() {
                    @Override
                    public StatisticSchema.Key getKey(StatisticSchema.MysqlSchema schema) throws Exception {
                        return schema.transKey();
                    }
                })
                .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
                .aggregate(new ProduceNumAggregateFunction(), new ProduceNumWindowFunction())
                .addSink(new MysqlOperation.HandleDataNum()).name("开始写入数据库");
        env.execute();
    }


    //private static List<StatisticSchema.MysqlSchema> msgTransList(TraceMsg traceMsg, TraceMsg thisTraceMsg) {
    private static List<StatisticSchema.MysqlSchema> msgTransList(TraceMsg traceMsg) {
        List<StatisticSchema.MysqlSchema> list = new ArrayList<>();
        Set<String> errorCodes = new HashSet<>();
        if (null != traceMsg.error_code_set && !traceMsg.error_code_set.isEmpty()) {
            errorCodes.addAll(traceMsg.error_code_set);
            //thisTraceMsg.addEvent("error_code_set_not_empty", errorCodes.toString());
        } else {
            //thisTraceMsg.addEvent("error_code_set_is_empty", "");
        }

        if ("control_module".equals(traceMsg.producer)) {
            if (null != traceMsg.event_list && !traceMsg.event_list.isEmpty()
                    && traceMsg.event_list.stream().anyMatch(event -> "standard PriorityFunction".equals(event.type)
                    && (null == traceMsg.error_code_set || !traceMsg.error_code_set.contains("OUTPUT_TO_DISTRIBUTE"))
            )) {
                errorCodes.add("PROCESS");
            }
            if (null != traceMsg.error_code_set && traceMsg.error_code_set.contains("UPDATE_RELATIONSHIP_FINISHED")) {
                errorCodes.add("SUCCESS");
            }
            if(traceMsg.has_error) {
                errorCodes.add("FAIL");
            }
        } else {
            errorCodes.add("PROCESS");
            if (traceMsg.has_error) {
                errorCodes.add("FAIL");
            } else {
                errorCodes.add("SUCCESS");
            }
        }

        for (String errorCode : errorCodes) {
            String module = traceMsg.producer;
            StatisticSchema.MysqlSchema mysqlSchema = new StatisticSchema.MysqlSchema();
            mysqlSchema.setModule(module);
            mysqlSchema.setVersionId(traceMsg.version);
            mysqlSchema.setErrorCode(errorCode);
            String dateStr = Instant.ofEpochMilli(traceMsg.end_time).atZone(ZoneId.systemDefault()).format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"));
            mysqlSchema.setDateStr(dateStr);
            mysqlSchema.setHasError(traceMsg.has_error);
            mysqlSchema.setRegion(traceMsg.region);
            if (module.equals("access_module")) {
                try {
                    InputMessage im = GsonUtil.GsonToBean(traceMsg.raw_message, InputMessage.class);
                    mysqlSchema.setSource(im.getSource());
                    list.add(mysqlSchema);
                } catch (Exception e) {
                    //thisTraceMsg.addEvent("msgTransList_exception", CommonUtil.getStackTrace(e));
                    logger.error("这里有异常了, {}", e.getMessage(), e);
                }

            } else if (module.equals("standard_module")) {
                try {
                    com.shopee.map.standardization.InputMessage im2 = GsonUtil.GsonToBean(traceMsg.raw_message, com.shopee.map.standardization.InputMessage.class);
                    mysqlSchema.setSource(im2.getSource());
                    list.add(mysqlSchema);
                } catch (Exception e) {
                    //thisTraceMsg.addEvent("msgTransList_exception", CommonUtil.getStackTrace(e));
                    logger.error("这里有异常了, {}", e.getMessage(), e);
                }

            } else {
                try {
                    MQSchema mq = GsonUtil.GsonToBean(traceMsg.raw_message, MQSchema.class);
                    mysqlSchema.setSource(mq.getStandard_info().getSource());
                    list.add(mysqlSchema);
                } catch (Exception e) {
                    //thisTraceMsg.addEvent("msgTransList_exception", CommonUtil.getStackTrace(e));
                    logger.error("这里有异常了, {}", e.getMessage(), e);
                }
            }

        }
        //thisTraceMsg.addEvent("msgTransList_return", GsonUtil.BeanToJson(list));
        //thisTraceMsg.writeEvents();
        return list;
    }
    
    /**
     * 验证版本号格式是否符合 YYYYMMDD-HHMM 格式
     * @param version 版本号字符串
     * @return true 如果格式正确，false 如果格式错误
     */
    private static boolean isValidVersionFormat(String version) {
        if (version == null || version.trim().isEmpty()) {
            return false;
        }
        
        // 检查格式：YYYYMMDD-HHMM
        // 例如：20250901-1037
        String pattern = "^\\d{8}-\\d{4}$";
        if (!version.matches(pattern)) {
            return false;
        }
        
        try {
            // 进一步验证日期和时间的有效性
            String datePart = version.substring(0, 8);
            String timePart = version.substring(9, 13);
            
            // 验证日期部分
            int year = Integer.parseInt(datePart.substring(0, 4));
            int month = Integer.parseInt(datePart.substring(4, 6));
            int day = Integer.parseInt(datePart.substring(6, 8));
            
            // 验证时间部分
            int hour = Integer.parseInt(timePart.substring(0, 2));
            int minute = Integer.parseInt(timePart.substring(2, 4));
            
            // 基本范围检查
            if (year < 1900 || year > 2100) return false;
            if (month < 1 || month > 12) return false;
            if (day < 1 || day > 31) return false;
            if (hour < 0 || hour > 23) return false;
            if (minute < 0 || minute > 59) return false;
            
            return true;
        } catch (NumberFormatException e) {
            logger.warn("Version format validation failed for: {}", version, e);
            return false;
        }
    }
}
