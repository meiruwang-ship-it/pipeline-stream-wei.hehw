package com.shopee.map.refresh;

import com.shopee.map.access.InputMessage;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.GetFlinkKafkaInteractor;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.standardization.StandardizationConfig;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.LocalEnvironment;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducerBase;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.junit.Test;

import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static com.shopee.map.filter.filterUtils.hasNoSpecialChar;


public class RefreshPP {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 开启checkpoint，使用EXACTLY_ONCE语义
        // table env 建立
        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env,bsSettings);
        SimpleDateFormat format = new SimpleDateFormat("yyyyMMdd-HHmm");
        final String version = format.format(new Date());
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.enableCheckpointing(10*60*1000);
        env.getCheckpointConfig().setCheckpointTimeout(30*60*1000);


        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));
        env.setParallelism(100);

        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        Properties paras = parameterTool.getProperties();

        boolean isTestEnv = "true".equals(paras.getProperty("isTestEnv"));
        String country = paras.getProperty("country");


        Properties properties = new Properties();
        String topic = "";

        if(isTestEnv){
            topic = "map_poi_pp_low_priority_test";
            properties.setProperty("bootstrap.servers", "di-kafkatest01-bg0-bootstrap01-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap02-telin-sg.data-infra.shopee.io:9093,di-kafkatest01-bg0-bootstrap03-telin-sg.data-infra.shopee.io:9093");
            properties.setProperty("max.poll.records","20");
            properties.setProperty("security.protocol", "SASL_PLAINTEXT");
            properties.setProperty("sasl.mechanism", "PLAIN");
            properties.setProperty("sasl.jaas.config","org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");
        }else{
            topic = "map_poi_pp_low_priority";
            properties.setProperty("bootstrap.servers", "di-kafka-at01-bg1-bootstrap01-airtrunk-sg.data-infra.shopee.io:9093,di-kafka-at01-bg1-bootstrap02-airtrunk-sg.data-infra.shopee.io:9093,di-kafka-at01-bg1-bootstrap03-airtrunk-sg.data-infra.shopee.io:9093");
            properties.setProperty("max.poll.records","20");
            properties.setProperty("security.protocol", "SASL_PLAINTEXT");
            properties.setProperty("sasl.mechanism", "PLAIN");
            properties.setProperty("sasl.jaas.config","org.apache.kafka.common.security.plain.PlainLoginModule required username=\"map_poi\" password=\"1qYevsICJePB\";");
        }

        FlinkKafkaProducer<String> stringFlinkKafkaProducer = new FlinkKafkaProducer<String>(
                topic,
                new SimpleStringSchema(),
                properties
                );


        String createSourceTemp = "";

        if (isTestEnv){
            createSourceTemp = "" +  // This is Flink dialect
                    "CREATE TEMPORARY TABLE source_table (" +  // Create a temp table in RAM using Flink SQl
                    // Rowkey, family name and filed name should be the same to the HBase table
                    "    id STRING\n" +  // Note that id is a String, an error will occur if set to Int
                    "    ,s ROW<info STRING>\n" +
                    "    ,PRIMARY KEY (id) NOT ENFORCED\n" +
                    ") WITH (\n" +
                    "    'connector' = 'hbase-1.4',\n" +  // Corresponding to the HBase version
                    "    'table-name' = 'TEST:map_poi__pp_layer',\n" +  // HBase table name
                    "    'zookeeper.znode.parent' = '/dev-hbase',\n" +
                    "    'properties.hbase.security.authentication' = 'DIGEST',\n" +
                    "    'properties.hbase.authentication.password' = 'ka6bCj1YsLPa',\n" +
                    "    'zookeeper.quorum' = 'hbase00C-test.data-infra.shopee.io,hbase00D-test.data-infra.shopee.io,hbase00E-test.data-infra.shopee.io'\n" +
                    ")";
        }else{
            createSourceTemp = "" +  // This is Flink dialect
                    "CREATE TEMPORARY TABLE source_table (" +  // Create a temp table in RAM using Flink SQl
                    // Rowkey, family name and filed name should be the same to the HBase table
                    "    id STRING\n" +  // Note that id is a String, an error will occur if set to Int
                    "    ,s ROW<info STRING>\n" +
                    "    ,PRIMARY KEY (id) NOT ENFORCED\n" +
                    ") WITH (\n" +
                    "    'connector' = 'hbase-1.4',\n" +  // Corresponding to the HBase version
                    "    'table-name' = 'MAP:map_poi__pp_layer',\n" +  // HBase table name
                    "    'zookeeper.znode.parent' = '/shopee-hbase',\n" +
                    "    'properties.hbase.security.authentication' = 'DIGEST',\n" +
                    "    'properties.hbase.authentication.password' = 'ka6bCj1YsLPa',\n" +
                    "    'zookeeper.quorum' = 'hbase937.prod.data-infra.shopee.io,hbase938.prod.data-infra.shopee.io,hbase939.prod.data-infra.shopee.io'\n" +
                    ")";
        }


        tableEnv.executeSql(createSourceTemp);


        Table sourceTable = tableEnv.sqlQuery("select id , s.info from source_table");

        DataStream<Row> rowDataStream = tableEnv.toDataStream(sourceTable);

        DataStream<Tuple2<String,String>> pps = rowDataStream.flatMap(new FlatMapFunction<Row, Tuple2<String,String>>() {
            @Override
            public void flatMap(Row row, Collector<Tuple2<String,String>> collector) throws Exception {
                collector.collect(Tuple2.of(row.getFieldAs(0),row.getFieldAs(1)));
            }
        });

        DataStream<String> mqSchema = pps.flatMap(new FlatMapFunction<Tuple2<String,String>, String>() {
            @Override
            public void flatMap(Tuple2<String, String> tuple2, Collector<String> collector) throws Exception {
                String id = tuple2.getField(0);
                String pp_json = tuple2.getField(1);
                PPSchema pp = GsonUtil.GsonToBean(pp_json, PPSchema.class);
                String region = pp.getAdmin_info().getAdmin_division().getRegion();
                String source = pp.getCommon_info().getSource_name();
                String trace_id = UUID.randomUUID().toString();
                TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
                traceMsg.pp_id = id;
                traceMsg.priority = AccessUtil.lowLable;
                traceMsg.version = version;
                traceMsg.trace_id = trace_id;
                traceMsg.region = region;
                traceMsg.raw_message = GsonUtil.BeanToJson(new InputMessage(source,version,region));
                if(pp.getExtra_info().containsKey("filtered") ){
                    List<String> health_check = pp.getDebug_info().getHealth_check();
                    List<String> new_health_check = new ArrayList<>();
                    for (String s : health_check) {
                        if (s.startsWith("gang") || s.startsWith("gang number")){
                            if (s.startsWith("gang") && !s.startsWith("gang number")){
                                String gang = s.split("error")[1].trim();
                                if (!(gang.length() <= 300 && hasNoSpecialChar(gang))){
                                    new_health_check.add("gang error " + gang);
                                }
                            }
                            if (s.startsWith("gang number")){
                                String gang_number = s.split("error")[1].trim();
                                if (!(gang_number.length() <= 5 && hasNoSpecialChar(gang_number))){
                                    new_health_check.add("gang number error " + gang_number);
                                }
                            }
                        }else{
                            new_health_check.add(s);
                        }
                    }

                    if (new_health_check.size() < health_check.size()){
                        pp.getDebug_info().setHealth_check(new_health_check);
                        if (new_health_check.size() == 0){
                            pp.getExtra_info().remove("filtered");
                        }
                        PPHbase.putPP(pp.getPp_id(),pp, region, traceMsg);
                    }
                    if (new_health_check.size() != 0){
                        traceMsg.addErrorCode("FILTERED DATA");
                        traceMsg.writeEvents();
                        return;
                    }
                }
                if(!pp.getAdmin_info().getAdmin_division().getRegion().equals(country) )
                    return;
                MQSchema mq = new MQSchema();
                mq.setPp_id(id);
                mq.setProducer(Producer.STANDARD);
                mq.setRegion(pp.getAdmin_info().getAdmin_division().getRegion());
                mq.setSend_time(System.currentTimeMillis()/1000);
                mq.setMessage_type(AccessUtil.Refresh);
                mq.setDebug_info(new DebugSchema(trace_id,version));

                StandardSchema schema = new StandardSchema();
                schema.setSource(source);
                schema.setMessage_type(AccessUtil.Refresh);
                schema.setPp_id(id);
                mq.setStandard_info(schema);

                traceMsg.addErrorCode("REFRESH");
                traceMsg.addEvent("refresh pp ",id);
                traceMsg.addEvent("pp data",GsonUtil.BeanToJson(pp));
                traceMsg.writeEvents();

                collector.collect(GsonUtil.BeanToJson(mq));
            }
        }).name("trans to mqSchema");

        mqSchema.addSink(stringFlinkKafkaProducer).name("sink to low kafka").setParallelism(100);

        env.execute("refresh");

    }

    @Test
    public void test(){

        String s1 = "{\"pp_id\":\"51IDM043mMHRyEqoKV\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{\"raw_addr_admin\":\"LRG Muhajirin IVGang Buyut V, 2PCM+6GJ, Gg. Kenanga 2, Lorok Pakjo (No 6) Kota Palembang Sumatera Selatan\",\"admin_division_1\":\"SUMATERA SELATAN\",\"ner_result_json\":\"{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"SUMATERA SELATAN\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"KOTA PALEMBANG\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"ILIR BARAT I\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"house_number\\\",\\\"target_value\\\":\\\"6\\\",\\\"original_value\\\":\\\"6\\\",\\\"confidence\\\":0.9,\\\"start\\\":20,\\\"end\\\":21,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"lorok pakjo\\\",\\\"original_value\\\":\\\"lorok pakjo\\\",\\\"confidence\\\":0.8,\\\"start\\\":16,\\\"end\\\":18,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"gang\\\",\\\"target_value\\\":\\\"lorong muhajirin ivgang buyut 5\\\",\\\"original_value\\\":\\\"lorong muhajirin ivgang buyut v\\\",\\\"confidence\\\":0.9,\\\"start\\\":0,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"gang\\\",\\\"target_value\\\":\\\"gang kenanga 2\\\",\\\"original_value\\\":\\\"gang kenanga 2\\\",\\\"confidence\\\":0.9,\\\"start\\\":12,\\\"end\\\":15,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"Lorong Muhajirin Ivgang Buyut 5 Gang Kenanga 2 No. 6, Lorok Pakjo, Ilir Barat I, Kota Palembang, Sumatera Selatan, Indonesia\\\"}\",\"filtered\":\"ok\",\"ods_id\":\"85585_8ab862b5e8c805a1488892987533630ed48f53055eaf935541904dcd9cab0e41\",\"parsed_ner_result\":\"{}\",\"admin_division_4\":\"\",\"admin_division_2\":\"KOTA PALEMBANG\",\"admin_division_3\":\"ILIR BARAT I\",\"raw_address\":\"LRG Muhajirin IVGang Buyut V, 2PCM+6GJ, Gg. Kenanga 2, Lorok Pakjo (No 6)\"},\"common_info\":{\"confidence\":15,\"copyright\":true,\"source_name\":\"user\",\"source_version\":\"20231018-1153\"},\"poi_info\":{\"name_info\":{\"name\":{\"id\":\"\"},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"id\":\"Gang Lorong Muhajirin Ivgang Buyut V No. 6, Lorok Pakjo, Ilir Barat I, Kota Palembang, Sumatera Selatan 30136, Indonesia\"},\"partial_formatted_address\":{\"id\":\"Gang Lorong Muhajirin Ivgang Buyut V No. 6, Lorok Pakjo\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"id\":{\"value\":\"\",\"lang_code\":\"id\",\"area_number\":\"\",\"tag\":\"rw\"}},\"area_3\":{\"id\":{\"value\":\"\",\"lang_code\":\"id\",\"area_number\":\"\",\"tag\":\"block\"}},\"area_2\":{\"id\":{\"value\":\"\",\"lang_code\":\"id\",\"area_number\":\"\",\"tag\":\"rt\"}}},\"street_info\":{\"street_1\":{\"id\":{\"street_name\":\"\",\"lang_code\":\"id\",\"street_number\":\"\",\"tag\":\"jalan\",\"value\":\"\"}},\"street_2\":{\"id\":{\"street_name\":\"Gang Lorong Muhajirin Ivgang Buyut\",\"lang_code\":\"id\",\"street_number\":\"V\",\"tag\":\"gang\",\"value\":\"Gang Lorong Muhajirin Ivgang Buyut V\"}}},\"building_number\":\"\",\"house_number\":\"6\",\"floor_number\":\"\",\"room_number\":\"\",\"others\":{\"poi_name\":\"\"}},\"raw_address\":[{\"value\":\"LRG Muhajirin IVGang Buyut V, 2PCM+6GJ, Gg. Kenanga 2, Lorok Pakjo (No 6)\",\"lang_code\":\"id\"}]},\"admin_info\":{\"zipcode\":[\"30136\"],\"admin_division\":{\"region\":\"ID\",\"admin_division_1\":{\"value\":\"Sumatera Selatan\"},\"admin_division_2\":{\"value\":\"Kota Palembang\"},\"admin_division_3\":{\"value\":\"Ilir Barat I\"},\"admin_division_4\":{\"value\":\"Lorok Pakjo\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":15,\"lat\":-2.9794108,\"lon\":104.7337754},\"geometry\":\"\"},\"debug_info\":{\"trace_id\":[\"6d2be277-0fef-4499-825b-c1793c90b507\"],\"health_check\":[\"gang error Gang Lorong Muhajirin Ivgang Buyut\",\"gang number error V\"],\"ctime\":1697692800047,\"mtime\":1697692800047,\"message_type\":\"new_poi\",\"version\":\"20231018-1153\"}}";


        PPSchema pp = GsonUtil.GsonToBean(s1, PPSchema.class);
        if(pp.getExtra_info().containsKey("filtered") ){
            List<String> health_check = pp.getDebug_info().getHealth_check();
            List<String> new_health_check = new ArrayList<>();
            for (String s : health_check) {
                if (s.startsWith("gang") || s.startsWith("gang number")){
                    if (s.startsWith("gang") && !s.startsWith("gang number")){
                        String gang = s.split("error")[1].trim();
                        System.out.println(gang);
                        if (!(gang.length() <= 300 && hasNoSpecialChar(gang))){
                            new_health_check.add("gang error " + gang);
                        }
                    }
                    if (s.startsWith("gang number")){
                        String gang_number = s.split("error")[1].trim();
                        System.out.println(gang_number);
                        if (!(gang_number.length() <= 5 && hasNoSpecialChar(gang_number))){
                            new_health_check.add("gang number error " + gang_number);
                        }
                    }
                }else{
                    new_health_check.add(s);
                }
            }

            if (new_health_check.size() < health_check.size()){
                pp.getDebug_info().setHealth_check(new_health_check);
                if (new_health_check.size() == 0){
                    pp.getExtra_info().remove("filtered");
                    System.out.println("pass");
                }
                System.out.println("write hbase");
            }
            if (new_health_check.size() != 0){
                System.out.println("still filtered");
                return;
            }
            System.out.println(pp.getDebug_info());
            System.out.println(pp.getExtra_info());
        }

    }
}