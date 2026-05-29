package com.shopee.map.dashboard;

import com.shopee.map.access.InputMessage;
import com.shopee.map.aggregate.AggregateConfig;
import com.shopee.map.aggregate.AggregateConst;
import com.shopee.map.aggregate.Init;
import com.shopee.map.fusion.HbaseUtil;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.StatisticSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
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

import java.util.Objects;
import java.util.Properties;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/12/07 17:55
 */
public class FlinkKafkaStandCoverFunction {

    private static final Logger logger = LoggerFactory.getLogger(FlinkKafkaFunction.class);
    private static HbaseUtil hb;

    public static void main(String[] args) throws Exception {
        // ToDo 0.env
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 开启checkpoint，使用EXACTLY_ONCE语义
        env.enableCheckpointing(30000l, CheckpointingMode.valueOf("EXACTLY_ONCE"));
        env.setParallelism(240);
        env.getCheckpointConfig().setCheckpointTimeout(20 * 60 * 1000);
        // table env 建立
        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        //StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, bsSettings);
        // 配置信息

        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties cmdProperties = parameterTool.getProperties();
        String traceConfigFile = cmdProperties.getProperty("traceConfigFile");
        Init.initTraceConfig(traceConfigFile);

        AggregateConfig config = Init.traceConfig;

        Properties properties1 = new Properties();
        properties1.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafka_trace_server);
        properties1.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties1.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties1.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties1.setProperty("sasl.mechanism", "PLAIN");
//        properties.setProperty("group.id", config.kafka_input_standard_cg_high);
        properties1.setProperty("group.id", "map_poi_pipeline_trace_consumer_dashboard_field");
        properties1.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");

        String topic1 = config.kafka_trace_topic_high;
        FlinkKafkaConsumer<String> filedConsummer = new FlinkKafkaConsumer<>(topic1, new SimpleStringSchema(), properties1);
        filedConsummer.setStartFromLatest();

        DataStream<String> filedDatastream = env.addSource(filedConsummer)
                .name("connnect kafka1").setParallelism(20);

        // 从hbase获取pp数据


        // 统计标准化层字段覆盖度
        filedDatastream
                .flatMap(new RichFlatMapFunction<String, StatisticSchema.StandardSchema>() {
                    @Override
                    public void open(Configuration parameters) throws Exception {
                        super.open(parameters);
                        hb = new HbaseUtil("aaaaKHMd2zDg", false);
                    }

                    @Override
                    public void close() throws Exception {
                        super.close();
                        hb.close();
                    }

                    @Override
                    public void flatMap(String s, Collector<StatisticSchema.StandardSchema> collector) throws Exception {
                        logger.error(s);
                        // 只处理standard
                        if (!s.contains(TraceMsg.MODULE_STANDARD)){
                            return;
                        }
                        StatisticSchema.StandardSchema standardSchema = new StatisticSchema.StandardSchema();
                        TraceMsg msg = GsonUtil.GsonToBean(s, TraceMsg.class);
                        logger.error("msg解析完成", msg);
                        if (null == msg) {
                            logger.error("traceMsg是空，不做处理");
                            return;
                        }
                        if(msg.pp_id.equals("")) {
                            logger.error("pp_id为空，不做处理");
                            return;
                        }

                        try{
                            PPSchema ppSchema = hb.readFromPPTable(msg.pp_id, msg.region, new TraceMsg());
                            if(null == ppSchema){
                                logger.error("ppSchema是空,此消息非standard module");
                                return;
                            }
                            // 封装（version+ppschema）对象
                            standardSchema.setVersion_id(msg.version);
                            standardSchema.setPpSchema(ppSchema);
                            standardSchema.setRegion(msg.region);
                            String module = msg.producer;
                            if (module.equals("access_module")) {
                                InputMessage im = GsonUtil.GsonToBean(msg.raw_message, InputMessage.class);
                                standardSchema.setSource(im.getSource());
                            } else if (module.equals("standard_module")) {
                                com.shopee.map.standardization.InputMessage im2 = GsonUtil.GsonToBean(msg.raw_message, com.shopee.map.standardization.InputMessage.class);
                                standardSchema.setSource(im2.getSource());
                            } else {
                                    MQSchema mq = GsonUtil.GsonToBean(msg.raw_message, MQSchema.class);
                                    standardSchema.setSource(mq.getStandard_info().getSource());
                            }
                        } catch (Exception e){
                            logger.error("这里有异常了, {}", e.getMessage(), e);
                            return;
                        }


                        logger.error("standardSchema=" + GsonUtil.BeanToJson(standardSchema));
                        collector.collect(standardSchema);
                    }
                })
                .returns(StatisticSchema.StandardSchema.class)
                .filter(Objects::nonNull)
                .keyBy(new KeySelector<StatisticSchema.StandardSchema, StatisticSchema.StandCoverKey>() {
                    @Override
                    public StatisticSchema.StandCoverKey getKey(StatisticSchema.StandardSchema standardSchema) throws Exception {
                        return standardSchema.transStandCoverKey();
                    }
                })
                .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
                .aggregate(new StandardCoverAggregateFunction(), new StandardCoverWindowFunction())
                .addSink(new MysqlOperation.StandCover()).name("标准化层字段覆盖度写入数据库");


        env.execute();
    }

}
