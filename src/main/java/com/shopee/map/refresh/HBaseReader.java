package com.shopee.map.refresh;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.token.TokenUtil;
import org.apache.hadoop.hbase.util.Bytes;

import java.util.List;


public class HBaseReader extends RichSourceFunction<String> {
    private Connection connection = null;
    private ResultScanner rs = null;
    private Table table = null;

    @Override
    public void open(Configuration parameters) throws Exception {
        org.apache.hadoop.conf.Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.security.authentication", "DIGEST");
        User currentUser = User.getCurrent();
        TokenUtil.setUserPassword(currentUser, "YgjKe5lvf6kR");
        conf.set("hbase.zookeeper.quorum", "hbase00C-test.data-infra.shopee.io,hbase00D-test.data-infra.shopee.io,hbase00E-test.data-infra.shopee.io");
        conf.set("zookeeper.znode.parent", "/dev-hbase");
        connection = ConnectionFactory.createConnection(conf);
    }

    @Override
    public void run(SourceContext<String> sourceContext) throws Exception {
        table = connection.getTable(TableName.valueOf("TEST:map_poi__ods"));
        Scan scan = new Scan();
        scan.addFamily(Bytes.toBytes("o"));
        rs = table.getScanner(scan);
        for (Result result : rs) {
            System.out.println("result:" + result.toString());

            StringBuilder sb = new StringBuilder();
            List<Cell> cells = result.listCells();
            for (Cell cell : cells) {
                String value = Bytes.toString(cell.getValueArray(), cell.getValueOffset(), cell.getValueLength());
                sb.append(value).append("-");
            }
            String value = sb.replace(sb.length() - 1, sb.length(), "").toString();
            sourceContext.collect(value);
        }
    }

    @Override
    public void cancel() {

    }

    @Override
    public void close() throws Exception {
        if (rs != null) rs.close();
        if (table != null) table.close();
        if (connection != null) connection.close();
    }
}