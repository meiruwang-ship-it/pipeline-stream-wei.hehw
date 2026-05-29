package com.shopee.map.refresh;

import com.shopee.map.access.DebugInfo;
import com.shopee.map.access.MsgInfo;
import com.shopee.map.access.ODSContent;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;


public class RefreshODSTestEnv {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 开启checkpoint，使用EXACTLY_ONCE语义
        //env.enableCheckpointing(30000l, CheckpointingMode.valueOf("EXACTLY_ONCE"));
        env.getCheckpointConfig().setCheckpointInterval(1*60*1000);
        env.getCheckpointConfig().setCheckpointTimeout(20*60*1000);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                3, // 尝试重启的次数
                Time.of(10, TimeUnit.SECONDS) // 间隔时间
        ));
        env.setParallelism(200);

        // table env 建立
        EnvironmentSettings bsSettings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env,bsSettings);

        //数据version
        SimpleDateFormat format = new SimpleDateFormat("yyyyMMdd-HHmm");
        final String version = format.format(new Date());

        RefreshConfig refreshConfig = RefreshConfig.getInstance(true);


        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", refreshConfig.getKafka_output_cluster());
        properties.setProperty("max.poll.records","20");
        properties.setProperty("security.protocol", "SASL_PLAINTEXT");
        properties.setProperty("sasl.mechanism", "PLAIN");
        properties.setProperty("sasl.jaas.config", refreshConfig.getKafka_output_topic_sasl_jaas_config());
        FlinkKafkaProducer<String> stringFlinkKafkaProducer = new FlinkKafkaProducer<String>(
                refreshConfig.getKafka_output_topic_low(),
                new SimpleStringSchema(),
                properties
        );

        String authentication = refreshConfig.getHbase_security_authentication();
        String passwd = refreshConfig.getHbase_security_passwd();
        String quorum = refreshConfig.getHbase_zookeeper_quorum();
        String znodeParent = refreshConfig.getHbase_zookeeper_znode_parent();
        String odsTable = refreshConfig.getHbase_ods_table();


        // Create a temp Flink table and connect to a HBase table
        String createSourceTemp = "" +  // This is Flink dialect
                "CREATE TEMPORARY TABLE source_table (" +  // Create a temp table in RAM using Flink SQl
                // Rowkey, family name and filed name should be the same to the HBase table
                "    id STRING,\n" +  // Note that id is a String, an error will occur if set to Int
                "    o ROW<info STRING>,\n" +
                "    PRIMARY KEY (id) NOT ENFORCED\n" +
                ") WITH (\n" +
                "    'connector' = 'hbase-1.4',\n" +  // Corresponding to the HBase version
                "    'table-name' = 'TEST:map_poi__ods',\n" +  // HBase table name
                "    'zookeeper.znode.parent' = '/dev-hbase',\n" +
                "    'properties.hbase.security.authentication' = 'DIGEST',\n" +
                "    'properties.hbase.authentication.password' = 'aaaaKHMd2zDg',\n" +
                "    'zookeeper.quorum' = 'hbase00C-test.data-infra.shopee.io,hbase00D-test.data-infra.shopee.io,hbase00E-test.data-infra.shopee.io'\n" +
                ")";
        TableResult tableResult = tableEnv.executeSql(createSourceTemp);
        TableSchema tableSchema = tableResult.getTableSchema();
        System.out.println(tableSchema.toString());
        tableResult.print();

        Table sourceTable = tableEnv.sqlQuery("select source_table.id, source_table.info from source_table");

        DataStream<Tuple2<String,String>> odsData = tableEnv.toDataStream(sourceTable).flatMap(new FlatMapFunction<Row, Tuple2<String,String>>() {
            @Override
            public void flatMap(Row row, Collector<Tuple2<String,String>> collector) throws Exception {
                collector.collect(Tuple2.of(row.getFieldAs(0),row.getFieldAs(1)));
            }
        });

        DataStream<String> mqSchema = odsData.flatMap(new FlatMapFunction<Tuple2<String,String>, String>() {
            @Override
            public void flatMap(Tuple2<String, String> tuple2, Collector<String> collector) throws Exception {
                // hbase rowkey
                String id = tuple2.getField(0);
                // hbase colunms
                String ods_json = tuple2.getField(1);
                // 解析hbase columns
                ODSContent ods = GsonUtil.GsonToBean(ods_json, ODSContent.class);
                String odsId = id;
                String region = ods.getMsgInfo().getRegion();
                String source = ods.getDebugInfo().getSource();
                String priority = ods.getMsgInfo().getPriority();
                String trace_id = UUID.randomUUID().toString();

                // message type设为refresh
                MsgInfo mq = new MsgInfo();
                mq.setOds_id(odsId);
                mq.setSource(source);
                mq.setMessageType(AccessUtil.Refresh);
                mq.setPriority(priority);
                mq.setDebugInfo(new DebugInfo(source,trace_id,version));
                mq.setRegion(region);

                TraceMsg traceMsg = TraceMsg.newAccessTraceMsg();
                traceMsg.priority = AccessUtil.lowLable;
                traceMsg.version = version;
                traceMsg.trace_id = trace_id;
                traceMsg.region = region;
                traceMsg.raw_message = GsonUtil.BeanToJson(mq);
                traceMsg.ods_id = odsId;
                traceMsg.write_hbase_text = GsonUtil.BeanToJson(ods);
                traceMsg.source = source;

                traceMsg.addErrorCode("REFRESH");
                traceMsg.addEvent("mq =  ",GsonUtil.BeanToJson(mq));
                traceMsg.writeEvents();

                collector.collect(GsonUtil.BeanToJson(mq));
            }

        }).name("trans to MsgInfo");

        mqSchema.addSink(stringFlinkKafkaProducer).name("sink to low kafka").setParallelism(100);

        env.execute("refresh");


    }
}
