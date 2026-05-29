package com.shopee.map.control;

import com.shopee.map.demo.UserDemo;
import com.shopee.map.schema.ControlMQSchema;
import com.shopee.map.schema.PP2IndexNegRelSchema;
import com.shopee.map.utils.GsonUtil;
import com.shopee.map.utils.HbaseUtil;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.client.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Properties;

public class JoinHbaseWriteFunction extends ProcessFunction<UserDemo, ControlMQSchema> {
    private static final Logger logger= LoggerFactory.getLogger(JoinHbaseWriteFunction.class);
    private Connection con;
    private Table table;
    private String passWord;
    private String tableName;

    private String columnFamily;

    private String column;

    private String hbaseZookeeperQuorum;
    private String hbaseZookeeperZnodeParent;
    private String hbaseSecurityAuthentication;

    @Override
    public void processElement(UserDemo userDemo, ProcessFunction<UserDemo, ControlMQSchema>.Context context, Collector<ControlMQSchema> collector) throws Exception {
        Integer user_id = userDemo.getUserid();   //rowkey
        logger.info("user_id/rowkey:" + user_id);
        String res = HbaseUtil.getRowkey(table, String.valueOf(user_id), columnFamily, column);
        if (res != null) {
            PP2IndexNegRelSchema pp2IndexNegRelSchema = GsonUtil.GsonToBean(res, PP2IndexNegRelSchema.class);
            collector.collect(new ControlMQSchema(new ControlMQSchema.ControlAggregateSchema(pp2IndexNegRelSchema.getPp_id(), pp2IndexNegRelSchema.getReverse_index_ids())));
        }
        else {
            PP2IndexNegRelSchema pp2IndexNegRelSchema = new PP2IndexNegRelSchema(String.valueOf(user_id), new ArrayList<>(Arrays.asList("ha", "yes")));
            String s = GsonUtil.BeanToJson(pp2IndexNegRelSchema);
            HbaseUtil.putRowkey(table,String.valueOf(user_id),columnFamily,column,s);
        }
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        ControlConfig globalJobParameters = (ControlConfig) getRuntimeContext().getExecutionConfig().getGlobalJobParameters();
        tableName = globalJobParameters.getHbase_pp2indexreverse_table_name();
        passWord = globalJobParameters.getHbase_password();
        columnFamily = globalJobParameters.getHbase_columnfamily();
        column = globalJobParameters.getHbase_column();
        hbaseZookeeperQuorum = globalJobParameters.getHbase_zookeeper_quorum();
        hbaseZookeeperZnodeParent = globalJobParameters.getHbase_zookeeper_znode_parent();
        hbaseSecurityAuthentication = globalJobParameters.getHbase_security_authentication();
        Tuple2<Connection, Table> init = HbaseUtil.hbaseInit(tableName, passWord,hbaseZookeeperQuorum,hbaseZookeeperZnodeParent,hbaseSecurityAuthentication);
        con = init.f0;
        table = init.f1;

    }

    @Override
    public void close() throws Exception {
        super.close();
        table.close();
        con.close();
        logger.info("end success");
    }




}
