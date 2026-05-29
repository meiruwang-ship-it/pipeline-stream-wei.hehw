package com.shopee.map.control;

import com.shopee.map.demo.UserDemo;
import com.shopee.map.schema.ControlMQSchema;
import com.shopee.map.schema.PP2IndexNegRelSchema;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.token.TokenUtil;
import org.apache.hadoop.hbase.util.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JoinHbaseReadFunction extends ProcessFunction<UserDemo, ControlMQSchema> {
    private static final Logger logger= LoggerFactory.getLogger(JoinHbaseReadFunction.class);
    private Connection con;
    private Table table;

    private final String columnFamily = "r";

    private final String column = "info";

    @Override
    public void processElement(UserDemo userDemo, ProcessFunction<UserDemo, ControlMQSchema>.Context context, Collector<ControlMQSchema> collector) throws Exception {
        Integer user_id = userDemo.getUserid();   //rowkey
        logger.info("user_id/rowkey:" + String.valueOf(user_id));
        Get get = new Get(Bytes.toBytes(String.valueOf(user_id)));
        Result result = table.get(get);  // 获取rowkey整行数据
        if (result.size() == 0) {
            ControlMQSchema controlMQSchema = new ControlMQSchema(new ControlMQSchema.ControlAggregateSchema(String.valueOf(user_id),null));
            collector.collect(controlMQSchema);
        }
        else {
            String columnFamily = "r";
            String name = Bytes.toString(result.getValue(columnFamily.getBytes(), column.getBytes()));
            PP2IndexNegRelSchema pp2IndexNegRelSchema = GsonUtil.GsonToBean(name, PP2IndexNegRelSchema.class);
            ControlMQSchema.ControlAggregateSchema controlAggregateSchema = new ControlMQSchema.ControlAggregateSchema(pp2IndexNegRelSchema.getPp_id(), pp2IndexNegRelSchema.getReverse_index_ids());
            collector.collect(new ControlMQSchema(controlAggregateSchema));
        }
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        org.apache.hadoop.conf.Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.security.authentication", "DIGEST");
        logger.info("conf info:"+ conf);
        User currentUser = User.getCurrent();
        TokenUtil.setUserPassword(currentUser,"tXa8wVmNaDCv");
        conf.set("hbase.zookeeper.quorum", "hbase00C-test.data-infra.shopee.io,hbase00D-test.data-infra.shopee.io,hbase00E-test.data-infra.shopee.io");
        conf.set("zookeeper.znode.parent", "/dev-hbase");
        con = ConnectionFactory.createConnection(conf);
        String tableName = "TEST:map_poi__pp_index_relationship";
        logger.info("table name:"+tableName);
        table = con.getTable(TableName.valueOf(tableName));
        logger.info("table:"+table);
        logger.info("open success");
    }

    @Override
    public void close() throws Exception {
        super.close();
        table.close();
        con.close();
        logger.info("end success");
    }




}
