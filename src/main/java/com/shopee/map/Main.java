package com.shopee.map;

import org.apache.hadoop.conf.Configuration;

import org.apache.hadoop.hbase.Cell;

import org.apache.hadoop.hbase.HBaseConfiguration;

import org.apache.hadoop.hbase.TableName;

import org.apache.hadoop.hbase.client.*;

import org.apache.hadoop.hbase.security.User;

import org.apache.hadoop.hbase.security.token.TokenUtil;

import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.io.IOException;

public class Main {
//    public static void main(String[] args) {
//        System.out.println("Hello world!");
//    }

    public static void main(String[] args) throws IOException {

        Configuration conf = HBaseConfiguration.create();

        conf.set("hbase.security.authentication", "DIGEST");

        User currentUser = User.getCurrent();

        TokenUtil.setUserPassword(currentUser,"YgjKe5lvf6kR");

        conf.set("hbase.zookeeper.quorum", "hbase00C-test.data-infra.shopee.io,hbase00D-test.data-infra.shopee.io,hbase00E-test.data-infra.shopee.io");

        conf.set("zookeeper.znode.parent", "/dev-hbase");

        Connection con = ConnectionFactory.createConnection(conf);

        String tableName = "TEST:map_poi__access_layer";

        scanTable(con,tableName);

    }

    public  static void putTable(Connection con,String  tableName,String rowKey,String columnFamily,String column,String value) throws IOException {

        Table table = con.getTable(TableName.valueOf(tableName));

        Put put = new Put(Bytes.toBytes(rowKey));

        put.addColumn(Bytes.toBytes(columnFamily),Bytes.toBytes(column),Bytes.toBytes(value));

        table.put(put);

        table.close();

    }

    public  static String getTable(Connection con,String tableName,String rowKey,String columnFamily,String column) throws IOException {

        Table table = con.getTable(TableName.valueOf(tableName));

        Get get = new Get(Bytes.toBytes(rowKey));

        Result result = table.get(get);

        String name = Bytes.toString(result.getValue(columnFamily.getBytes(),column.getBytes()));

        System.out.println( "rowKey : "+rowKey + "  " +columnFamily+":"+column+" -> " + name);

        return name;

    }

    public static void scanTable(Connection con,String tableName)throws IOException{

        Scan scan = new Scan();

        Table table = con.getTable(TableName.valueOf(tableName));

        ResultScanner results = table.getScanner(scan);

        for (Result result : results) {

            System.out.println("rowKey => " + Bytes.toString(result.getRow()));

            for (Cell cell : result.listCells()) {

                System.out.print(Bytes.toString(cell.getQualifierArray(),cell.getQualifierOffset(),cell.getQualifierLength()));

                System.out.println(" => " + Bytes.toString(cell.getValueArray(),cell.getValueOffset(),cell.getValueLength()));

            }

            System.out.println("--------------------------------------------");

        }

        results.close();

        table.close();

    }

}