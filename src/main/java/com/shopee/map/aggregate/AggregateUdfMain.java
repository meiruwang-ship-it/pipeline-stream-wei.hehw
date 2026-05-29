package com.shopee.map.aggregate;

import com.shopee.map.demo.UserDemo;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.flink.client.python.PythonFunctionFactory;
import org.apache.flink.python.*;





public class AggregateUdfMain {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        TableConfig tableConfig = tableEnv.getConfig();
//        tableConfig.getConfiguration().setString("python.client.executable", "/Users/jamestao.yang/opt/anaconda3/envs/py36/bin/python");
//        tableConfig.getConfiguration().setString("python.executable", "/Users/jamestao.yang/opt/anaconda3/envs/py36/bin/python");


        tableConfig.getConfiguration().setString("python.archives", "hdfs://R2/projects/map_poi/hive/dev_map_poi/new_pipeline/pipeline_venv.tgz");
        tableConfig.getConfiguration().setString("python.client.executable", "pipeline_venv.tgz/pipeline_venv/bin/python");
        tableConfig.getConfiguration().setString("python.executable", "pipeline_venv.tgz/pipeline_venv/bin/python");

//        TableResult ret = tableEnv.executeSql("create temporary function udf_len as 'poi_sim_udf.udf_len' language python");
        TableResult ret = tableEnv.executeSql("create temporary function udf_len as 'shopee_poi_sim.shopee_poi_sim_udf.udf_len' language python");

        DataStream<String> dataStream = env.fromElements("Alice", "Bob", "John");

        final String sqlTest = "CREATE TABLE source_table (\n" +
                "    user_id INT,\n" +
                "    cost DOUBLE,\n" +
                "    ts AS localtimestamp,\n" +
                "    WATERMARK FOR ts AS ts\n" +
                ") WITH (\n" +
                "    'connector' = 'datagen',\n" +
                "    'rows-per-second'='5',\n" +
                "    'fields.user_id.kind'='random',\n" +
                "    'fields.user_id.min'='1',\n" +
                "    'fields.user_id.max'='20',\n" +
                "    'fields.cost.kind'='random',\n" +
                "    'fields.cost.min'='1',\n" +
                "    'fields.cost.max'='100'\n" +
                ")\n";
        tableEnv.executeSql(sqlTest);



// 1. 使用 StreamTableEnvironment::fromDataStream API 将 DataStream 转为 Table
        Table inputTable = tableEnv.fromDataStream(dataStream);
        inputTable = tableEnv.sqlQuery("select cast(cost as varchar) as f0 from source_table");

// 将 Table 注册为一个临时表
        tableEnv.createTemporaryView("InputTable", inputTable);

// 然后就可以在这个临时表上做一些自定义的查询了
        Table resultTable = tableEnv.sqlQuery("SELECT UPPER(f0), udf_len(f0) as name_len FROM InputTable");

        resultTable.printSchema();

// 2. 也可以使用 StreamTableEnvironment::toDataStream 将 Table 转为 DataStream
// 注意：这里只能转为 DataStream<Row>，其中的数据类型只能为 Row
        DataStream<Row> resultStream = tableEnv.toDataStream(resultTable);

// 将 DataStream 结果打印到控制台
        resultStream.print();
        System.out.println("very_ok");
        env.execute();
    }
}
