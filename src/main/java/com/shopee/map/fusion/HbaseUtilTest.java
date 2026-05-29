package com.shopee.map.fusion;

import com.shopee.map.schema.IndexSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.utils.GsonUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.token.TokenUtil;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

public class HbaseUtilTest {

    public static void main(String[] args) {
        HbaseUtil hbaseUtil = new HbaseUtil("user", true);
        System.out.println("done");
    }

}
