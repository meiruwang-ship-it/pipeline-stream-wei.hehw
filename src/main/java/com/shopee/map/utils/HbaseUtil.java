package com.shopee.map.utils;

import com.shopee.map.control.ControlConst;
import com.shopee.map.schema.TraceMsg;
import jodd.util.StringUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.api.java.tuple.Tuple9;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.token.TokenUtil;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

public class HbaseUtil {

    public static Connection hbaseInit(String passWord, String hbaseZookeeperQuorum, String hbaseZookeeperZnodeParent, String hbaseSecurityAuthentication) throws IOException {
        org.apache.hadoop.conf.Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.security.authentication", hbaseSecurityAuthentication);
        User currentUser = User.getCurrent();
        TokenUtil.setUserPassword(currentUser,passWord);
        conf.set("hbase.zookeeper.quorum", hbaseZookeeperQuorum);
        conf.set("zookeeper.znode.parent", hbaseZookeeperZnodeParent);
        Connection connection = ConnectionFactory.createConnection(conf);
        return connection;

    }
    public static Tuple2<Connection,Table> hbaseInit(String tableName,String passWord,String hbaseZookeeperQuorum,String hbaseZookeeperZnodeParent,String hbaseSecurityAuthentication) throws IOException {
        org.apache.hadoop.conf.Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.security.authentication", hbaseSecurityAuthentication);
        User currentUser = User.getCurrent();
        TokenUtil.setUserPassword(currentUser,passWord);
        conf.set("hbase.zookeeper.quorum", hbaseZookeeperQuorum);
        conf.set("zookeeper.znode.parent", hbaseZookeeperZnodeParent);
        Connection connection = ConnectionFactory.createConnection(conf);
        Table table = connection.getTable(TableName.valueOf(tableName));
        return new Tuple2<>(connection,table);

    }

//    public static Tuple5<Connection,Table,Table,Table,Table> hbaseInit(String pp2indexpostableName,String pp2indexnegtableName,String index2pptableName,String index2indextableName,String passWord,String hbaseZookeeperQuorum,String hbaseZookeeperZnodeParent,String hbaseSecurityAuthentication) throws IOException {
//        org.apache.hadoop.conf.Configuration conf = HBaseConfiguration.create();
//        conf.set("hbase.security.authentication", hbaseSecurityAuthentication);
//        User currentUser = User.getCurrent();
//        TokenUtil.setUserPassword(currentUser,passWord);
//        conf.set("hbase.zookeeper.quorum", hbaseZookeeperQuorum);
//        conf.set("zookeeper.znode.parent", hbaseZookeeperZnodeParent);
//        Connection connection = ConnectionFactory.createConnection(conf);
//        Table pp2indexposTable = connection.getTable(TableName.valueOf(pp2indexpostableName));
//        Table pp2indexnegTable = connection.getTable(TableName.valueOf(pp2indexnegtableName));
//        Table index2ppTable = connection.getTable(TableName.valueOf(index2pptableName));
//        Table index2indexTable = connection.getTable(TableName.valueOf(index2indextableName));
//        return new Tuple5<>(connection,pp2indexposTable,pp2indexnegTable,index2ppTable,index2indexTable);
//    }

    public static Tuple9<Connection,Table,Table,Table,Table,BufferedMutator,BufferedMutator,BufferedMutator,BufferedMutator> hbaseInit(String pp2indexpostableName,String pp2indexnegtableName,String index2pptableName,String index2indextableName,String passWord,String hbaseZookeeperQuorum,String hbaseZookeeperZnodeParent,String hbaseSecurityAuthentication) throws IOException {
        org.apache.hadoop.conf.Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.security.authentication", hbaseSecurityAuthentication);
        User currentUser = User.getCurrent();
        TokenUtil.setUserPassword(currentUser,passWord);
        conf.set("hbase.zookeeper.quorum", hbaseZookeeperQuorum);
        conf.set("zookeeper.znode.parent", hbaseZookeeperZnodeParent);
        Connection connection = ConnectionFactory.createConnection(conf);
        Table pp2indexposTable = connection.getTable(TableName.valueOf(pp2indexpostableName));
        Table pp2indexnegTable = connection.getTable(TableName.valueOf(pp2indexnegtableName));
        Table index2ppTable = connection.getTable(TableName.valueOf(index2pptableName));
        Table index2indexTable = connection.getTable(TableName.valueOf(index2indextableName));
        BufferedMutator pp2indexposTableBuffer = connection.getBufferedMutator(TableName.valueOf(pp2indexpostableName));
        BufferedMutator pp2indexnegTableBuffer = connection.getBufferedMutator(TableName.valueOf(pp2indexnegtableName));
        BufferedMutator index2ppTableBuffer = connection.getBufferedMutator(TableName.valueOf(index2pptableName));
        BufferedMutator index2indexTableBuffer = connection.getBufferedMutator(TableName.valueOf(index2indextableName));

        return new Tuple9<>(connection,pp2indexposTable,pp2indexnegTable,index2ppTable,index2indexTable,pp2indexposTableBuffer,pp2indexnegTableBuffer,index2ppTableBuffer,index2indexTableBuffer);
    }

    public static ArrayList<Object> hbaseInit(String pp2indexpostableName,String pp2indexnegtableName,String index2pptableName,String index2indextableName,String passWord,String hbaseZookeeperQuorum,String hbaseZookeeperZnodeParent,String hbaseSecurityAuthentication,String label) throws IOException {
        org.apache.hadoop.conf.Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.security.authentication", hbaseSecurityAuthentication);
        User currentUser = User.getCurrent();
        TokenUtil.setUserPassword(currentUser,passWord);
        conf.set("hbase.zookeeper.quorum", hbaseZookeeperQuorum);
        conf.set("zookeeper.znode.parent", hbaseZookeeperZnodeParent);
        Connection connection = ConnectionFactory.createConnection(conf);
        Table pp2indexposTable = connection.getTable(TableName.valueOf(pp2indexpostableName));
        Table pp2indexnegTable = connection.getTable(TableName.valueOf(pp2indexnegtableName));
        Table index2ppTable = connection.getTable(TableName.valueOf(index2pptableName));
        Table index2indexTable = connection.getTable(TableName.valueOf(index2indextableName));
        return new ArrayList<>(Arrays.asList(connection,pp2indexposTable,pp2indexnegTable,index2ppTable,index2indexTable));

    }


    public static String getRowkey(Table table,String rowKey,String columnFamily,String column) throws IOException {
        Get get = new Get(rowKey.getBytes());
        Result result = table.get(get);
        if (result.size() == 0){ return null;}
        else {
            String s = Bytes.toString(result.getValue(columnFamily.getBytes(), column.getBytes()));
            return s;
        }
    }


    public static void delRowkey(Table table,String rowKey) throws IOException {
        Delete delete = new Delete(rowKey.getBytes());
        table.delete(delete);
    }

    public static void putRowkey(Table table,String rowKey,String columnFamily,String column,String putInfo) throws IOException {
        Put put = new Put(rowKey.getBytes());
        put.addColumn(columnFamily.getBytes(),column.getBytes(),putInfo.getBytes());
        table.put(put);
    }

    public static void putRowkey(BufferedMutator tableBuffer, String rowkey, String columnFamily, String column, String putInfo) throws IOException {
        Put put = new Put(rowkey.getBytes());
        put.addColumn(columnFamily.getBytes(),column.getBytes(),putInfo.getBytes());
        tableBuffer.mutate(put);


    }
    public static void putRowkey(Table table,String rowKey,String columnFamily,String column,String putInfo,TraceMsg traceMsg) throws IOException {
        Put put = new Put(rowKey.getBytes());
        put.addColumn(columnFamily.getBytes(),column.getBytes(),putInfo.getBytes());
        table.put(put);
        traceMsg.addEvent("putRowKey","info:"+putInfo);
    }


    public static void multiPut(Table table, String columnFamily,String column, Map<String,String> info) throws IOException {
        ArrayList<Put> puts = new ArrayList<>();
        info.forEach((k,v)->{
            Put put = new Put(k.getBytes());
            put.addColumn(columnFamily.getBytes(),column.getBytes(),v.getBytes());
            puts.add(put);
        });
        table.put(puts);

    }

    public static void multiPut(BufferedMutator tableBuffer, String columnFamily, String column, HashMap<String, String> info) throws IOException {
        ArrayList<Put> puts = new ArrayList<>();
        info.forEach((k,v)->{
            Put put = new Put(k.getBytes());
            put.addColumn(columnFamily.getBytes(),column.getBytes(),v.getBytes());
            puts.add(put);
        });
        tableBuffer.mutate(puts);
        tableBuffer.flush();
    }

    public static void multiDel(BufferedMutator tableBuffer, ArrayList<String> info) throws IOException {
        ArrayList<Delete> deletes = new ArrayList<>();
        info.forEach(k->{
            Delete delete = new Delete(k.getBytes());
            deletes.add(delete);
        });
        tableBuffer.mutate(deletes);
        tableBuffer.flush();
    }

    public static void multiPut(Table table, String columnFamily,String column, Map<String,String> info,TraceMsg traceMsg) throws IOException {
        ArrayList<Put> puts = new ArrayList<>();
        info.forEach((k,v)->{
            Put put = new Put(k.getBytes());
            put.addColumn(columnFamily.getBytes(),column.getBytes(),v.getBytes());
            puts.add(put);
        });
        table.put(puts);
        traceMsg.addEvent("multiPut","info:"+puts);
    }

    public static void putRowkey(TraceMsg traceMsg,Table table, String rowKey, String columnFamily, String column, String putInfo) throws IOException {
        try {
            Put put = new Put(rowKey.getBytes());
            put.addColumn(columnFamily.getBytes(),column.getBytes(),putInfo.getBytes());
            table.put(put);
        }
        catch (IOException e){

        }
    }

    public static Tuple2<Table,String> createTable(Map<String,String> tableNamemap, String initTablename, Boolean hbaseSplitTableEnable, String region, Connection con) throws IOException {
        String finalTablename;
        if (!hbaseSplitTableEnable){
            finalTablename = initTablename;
        }
        else {
            finalTablename = tableNamemap.getOrDefault(StringUtil.toLowerCase(region), initTablename);
        }
        if (StringUtils.isBlank(finalTablename)){
            throw new RuntimeException("invaild hbase tablename,finalTablename:"+finalTablename);
        }
        return Tuple2.of(con.getTable(TableName.valueOf(finalTablename)),finalTablename);

    }

    public static Tuple2<BufferedMutator,String> createTableBuffer(Map<String,String> tableNamemap, String initTablename, Boolean hbaseSplitTableEnable, String region, Connection con) throws IOException {
        String finalTablename;
        if (!hbaseSplitTableEnable){
            finalTablename = initTablename;
        }
        else {
            finalTablename = tableNamemap.getOrDefault(StringUtil.toLowerCase(region), initTablename);
        }
        if (StringUtils.isBlank(finalTablename)){
            throw new RuntimeException("invaild hbase tablename,finalTablename:"+finalTablename);
        }
        return Tuple2.of(con.getBufferedMutator(TableName.valueOf(finalTablename)),finalTablename);

    }


}
