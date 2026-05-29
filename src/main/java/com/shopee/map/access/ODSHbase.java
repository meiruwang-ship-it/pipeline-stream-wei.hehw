package com.shopee.map.access;

import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.token.TokenUtil;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.util.HashMap;
import java.util.Locale;

public class ODSHbase {
    private static AccessConfig config;
    private static String ods_table;
    private static HashMap<String, String> hbase_table_ods_for_region;
    private static Connection con = null;
    private static Boolean hbase_split_table_enable = Boolean.FALSE;

    public static void Init(boolean is_test_env){
        config = AccessConfig.getInstance(is_test_env);
        ods_table = config.getHbase_table_ods();
        hbase_table_ods_for_region = config.getHbase_table_ods_for_region();
        hbase_split_table_enable = config.hbase_split_table_enable;
        try {
            Configuration conf = HBaseConfiguration.create();
            conf.set("hbase.security.authentication", "DIGEST");
            User currentUser = User.getCurrent();
            TokenUtil.setUserPassword(currentUser, config.getHbase_security_passwd());
            conf.set("hbase.zookeeper.quorum", config.getHbase_zookeeper_quorum());
            conf.set("zookeeper.znode.parent",  config.getHbase_zookeeper_znode_parent());
            con = ConnectionFactory.createConnection(conf);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static String getValue(String tableName,String rowKey,String columnFamily,String column) throws IOException {
        Result result = null;
        System.out.println("hbase表:"+TableName.valueOf(tableName));
        Table table = con.getTable(TableName.valueOf(tableName));
        Get get = new Get(Bytes.toBytes(rowKey));
        result = table.get(get);
        table.close();
        return Bytes.toString(result.getValue(columnFamily.getBytes(),column.getBytes()));
    }
    public static void putValue(String tableName,String rowKey,String columnFamily,String column,String value) throws Exception {
        BufferedMutator mutator = con.getBufferedMutator(TableName.valueOf(tableName));
        Put put = new Put(Bytes.toBytes(rowKey));
        put.addColumn(Bytes.toBytes(columnFamily),Bytes.toBytes(column),Bytes.toBytes(value));
        mutator.mutate(put);
        mutator.flush();
        mutator.close();
    }

//    public static String getOds(String odsID){
//        String value = null;
//        try {
//            value = getValue(ods_table, odsID, "o", "info");
//        } catch (IOException e) {
//            throw new RuntimeException(e);
//        }
//        return value;
//    }
//    public static void putODS(String rowkey, ODSContent odsContent) {
//        String odsContentJson = GsonUtil.BeanToJson(odsContent);
//        try {
//            putValue(ods_table, rowkey, "o", "info", odsContentJson);
//        } catch (Exception e) {
//        }
//    }

    public static String getOds(String odsID, String region, TraceMsg traceMsg){
        String tableName = getHbaseTableName(region, traceMsg);
        traceMsg.addEvent("get_hbase_table_name", tableName);
        String value = null;
        try {
            value = getValue(tableName, odsID, "o", "info");
        } catch (IOException e) {
            traceMsg.addEvent("get_ods_from_hbase_exception", CommonUtil.getStackTrace(e));
            throw new RuntimeException(e);
        }
        traceMsg.addEvent("get_ods_from_hbase_succeed", value);
        return value;
    }
    public static void putODS(String rowkey, ODSContent odsContent, String region, TraceMsg traceMsg) {
        String tableName = getHbaseTableName(region, traceMsg);
        String odsContentJson = GsonUtil.BeanToJson(odsContent);
        traceMsg.addEvent("put_ods_content_to_hbase", odsContentJson);
        traceMsg.addEvent("put_hbase_table_name", tableName);
        try {
            putValue(tableName, rowkey, "o", "info", odsContentJson);
            traceMsg.addEvent("put_ods_from_hbase_succeed", "");
        } catch (Exception e) {
            traceMsg.addEvent("put_ods_from_hbase_exception", CommonUtil.getStackTrace(e));
        }
    }

    public static String getHbaseTableName(String region, TraceMsg traceMsg) {
        traceMsg.addEvent("hbase_split_table_enable", "" + hbase_split_table_enable);
        if (hbase_split_table_enable) {
            return hbase_table_ods_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), ods_table);
        } else {
            return ods_table;
        }

    }

    public static ODSContent ODSContentFromJson(String odsJson) {
        ODSContent odsContent = GsonUtil.GsonToBean(odsJson, ODSContent.class);
        return odsContent;
    }
}
