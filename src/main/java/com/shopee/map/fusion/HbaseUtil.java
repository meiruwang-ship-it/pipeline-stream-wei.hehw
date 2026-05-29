package com.shopee.map.fusion;

import com.shopee.map.schema.IndexSchema;
import com.shopee.map.schema.PPSchema;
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
import java.util.*;
import java.util.stream.Collectors;
import java.util.concurrent.ConcurrentHashMap;

/**
 * HBase工具类
 * 用于处理与HBase数据库的交互，包括POI数据、索引数据和向量数据的读写操作
 * 支持多区域表配置和表缓存机制
 */
public class HbaseUtil {
    private  Connection con = null;
    private  FusionConfig config;
    private  String quorum;
    private  String parent;
    private  String PPTableName;
    private  HashMap<String, String> PPTableNameForRegion;
    private  String IndexTableName;
    private  HashMap<String, String> IndexTableNameForRegion;
    private  String VectorTableName;
    private  HashMap<String, String> VectorTableNameForRegion;
    private boolean hbase_split_table_enable;

    /** HBase表缓存，用于存储已打开的表对象 */
    private ConcurrentHashMap<String, Table> OpenedHbaseTableMap = new ConcurrentHashMap<>();

    public HbaseUtil(String password,boolean is_test_env){
        try {
            // 初始化配置
            config = new FusionConfig(is_test_env);
            quorum = config.getConfig("hbase.zookeeper.quorum");
            parent = config.getConfig("zookeeper.znode.parent");

            // 配置POI表相关参数
            PPTableName = config.getConfig("pp_table_name");
            String s = config.getConfig("pp_table_name_for_region_json");
            if (s != null) {
                PPTableNameForRegion = GsonUtil.GsonToBean(s, HashMap.class);
            } else {
                PPTableNameForRegion = new HashMap<>();
            }

            /**
             * 配置索引表相关参数
             * 支持全局默认表名和按区域配置不同的表名
             */
            // 获取全局默认索引表名
            IndexTableName = config.getConfig(("index_table_name"));
            
            // 获取按区域配置的索引表名JSON字符串
            s = config.getConfig("index_table_name_for_region_json");
            if (s != null) {
                // 将JSON字符串转换为HashMap，key为区域代码，value为对应的表名
                // 例如：{"ID": "indonesia_index_table", "TH": "thailand_index_table"}
                IndexTableNameForRegion = GsonUtil.GsonToBean(s, HashMap.class);
            } else {
                // 如果未配置区域表名，创建空的HashMap作为默认值
                IndexTableNameForRegion = new HashMap<>();
            }

            /**
             * 配置向量表相关参数
             * 支持全局默认表名和按区域配置不同的表名
             */
            // 获取全局默认向量表名
            VectorTableName = config.getConfig(("vector_table_name"));
            
            // 获取按区域配置的向量表名JSON字符串
            s = config.getConfig("vector_table_name_for_region_json");
            if (s != null) {
                // 将JSON字符串转换为HashMap，key为区域代码，value为对应的表名
                // 例如：{"ID": "indonesia_vector_table", "TH": "thailand_vector_table"}
                VectorTableNameForRegion = GsonUtil.GsonToBean(s, HashMap.class);
            } else {
                // 如果未配置区域表名，创建空的HashMap作为默认值
                VectorTableNameForRegion = new HashMap<>();
            }

            // 配置分表功能
            s = config.getConfig("hbase_split_table_enable");
            if (s != null) {
                hbase_split_table_enable = "true".equals(s.toLowerCase(Locale.ROOT));
            } else {
                hbase_split_table_enable = false;
            }

            // 配置HBase连接
            Configuration conf = HBaseConfiguration.create();
            conf.set("hbase.security.authentication", "DIGEST");
            User currentUser = User.getCurrent();
            TokenUtil.setUserPassword(currentUser, password);
            conf.set("hbase.zookeeper.quorum", quorum);
            conf.set("zookeeper.znode.parent", parent);
            con = ConnectionFactory.createConnection(conf);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * 从HBase表中获取单个值
     * @param tableName 表名
     * @param rowKey 行键
     * @param columnFamily 列族
     * @param column 列名
     * @param traceMsg 追踪消息
     * @return 获取的值
     * @throws IOException 如果发生IO异常
     */
    public String getValue(String tableName, String rowKey, String columnFamily, String column, TraceMsg traceMsg) throws IOException {
        Result result = null;
        Table table = null;
        
        // 检查表是否在缓存中
        if (OpenedHbaseTableMap.containsKey(tableName)) {
            traceMsg.addEvent("hbase_table_in_cache", tableName);
            table = OpenedHbaseTableMap.get(tableName);
        } else {
            traceMsg.addEvent("hbase_table_not_in_cache", tableName);
        }
        
        // 如果表不在缓存中，创建新的表连接
        if (table == null) {
            table = con.getTable(TableName.valueOf(tableName));
            OpenedHbaseTableMap.putIfAbsent(tableName, table);
            traceMsg.addEvent("hbase_table_put_in_cache", tableName);
        }
        
        // 获取数据
        Get get = new Get(Bytes.toBytes(rowKey));
        result = table.get(get);
        return Bytes.toString(result.getValue(columnFamily.getBytes(), column.getBytes()));
    }

    /**
     * 从HBase表中批量获取值
     * @param tableName 表名
     * @param rowKeys 行键列表
     * @param columnFamily 列族
     * @param column 列名
     * @param traceMsg 追踪消息
     * @return 获取的值列表
     * @throws IOException 如果发生IO异常
     */
    public List<String> getValueList(String tableName, List<String> rowKeys, String columnFamily, String column, TraceMsg traceMsg) throws IOException {
        Result[] results = null;
        Table table = null;
        
        // 检查表是否在缓存中
        if (OpenedHbaseTableMap.containsKey(tableName)) {
            traceMsg.addEvent("hbase_table_in_cache", tableName);
            table = OpenedHbaseTableMap.get(tableName);
        } else {
            traceMsg.addEvent("hbase_table_not_in_cache", tableName);
        }
        
        // 如果表不在缓存中，创建新的表连接
        if (table == null) {
            table = con.getTable(TableName.valueOf(tableName));
            OpenedHbaseTableMap.putIfAbsent(tableName, table);
            traceMsg.addEvent("hbase_table_put_in_cache", tableName);
        }

        List<Get> gets = rowKeys.stream().map(rowKey -> new Get(Bytes.toBytes(rowKey))).collect(Collectors.toList());
        results = table.get(gets);
        return Arrays.stream(results).map(result -> Bytes.toString(result.getValue(columnFamily.getBytes(), column.getBytes()))).collect(Collectors.toList());
    }
//    public PPSchema readFromPPTable(String pp_id) throws Exception {
//        TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_HBASE);
//        String value = this.getValue(PPTableName, pp_id, "s", "info", traceMsg);
//        if (value == null)
//            throw new FusionHbaseException(pp_id,PPTableName);
//        return GsonUtil.GsonToBean(value, PPSchema.class);
//    }

    /**
     * 从POI表中读取数据
     * @param pp_id POI ID
     * @param region 区域
     * @param traceMsg 追踪消息
     * @return POI数据对象
     * @throws Exception 如果发生异常
     */
    public PPSchema readFromPPTable(String pp_id, String region, TraceMsg traceMsg) throws Exception {
        String tableName = getPPTableName(region, traceMsg);
        traceMsg.addEvent("read_pp_table", tableName);
        String value = this.getValue(tableName, pp_id, "s", "info", traceMsg);
        if (value == null)
            throw new FusionHbaseException(pp_id, tableName);
        return GsonUtil.GsonToBean(value, PPSchema.class);
    }

//    public void updatePP(PPSchema pp) throws Exception {
//        String value = GsonUtil.BeanToJson(pp);
//        this.putValue(PPTableName, pp.getPp_id(), "s", "info", value);
//    }
    public void updatePP(PPSchema pp, String region, TraceMsg traceMsg) throws Exception {
        String tableName = getPPTableName(region, traceMsg);
        traceMsg.addEvent("read_pp_table", tableName);
        String value = GsonUtil.BeanToJson(pp);
        this.putValue(tableName, pp.getPp_id(), "s", "info", value);
    }

    /**
     * 获取POI表名
     * @param region 区域
     * @param traceMsg 追踪消息
     * @return 表名
     */
    public String getPPTableName(String region, TraceMsg traceMsg) {
        String tableName = PPTableName;
        if (hbase_split_table_enable && !PPTableNameForRegion.isEmpty()) {
            tableName = PPTableNameForRegion.getOrDefault(region.toLowerCase(Locale.ROOT), "");
            if ("".equals(tableName)) {
                traceMsg.addEvent("not_unique_pp_table_for_region", GsonUtil.BeanToJson(PPTableNameForRegion));
                tableName = PPTableName;
            }
        }
        return tableName;
    }


//    public IndexSchema readFromIndexTable(String index_id) throws Exception {
//        TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_HBASE);
//        String value = this.getValue(IndexTableName, index_id, "s", "info", traceMsg);
//        if (value == null)
//            throw new FusionHbaseException(index_id,IndexTableName);
//        return GsonUtil.GsonToBean(value, IndexSchema.class);
//    }

    public IndexSchema readFromIndexTable(String index_id, String region, TraceMsg traceMsg) throws Exception {
        String tableName = getIndexTableName(region, traceMsg);
        String value = this.getValue(tableName, index_id, "s", "info", traceMsg);
        if (value == null)
            throw new FusionHbaseException(index_id, tableName);
        return GsonUtil.GsonToBean(value, IndexSchema.class);
    }

//    public List<PPSchema> readListFromPPTable(List<String> pp_ids) throws IOException {
//        TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_HBASE);
//        List<String> jsonList = this.getValueList(PPTableName, pp_ids, "s", "info", traceMsg);
//        return jsonList.stream().map(json -> GsonUtil.GsonToBean(json, PPSchema.class)).collect(Collectors.toList());
//    }

    public List<PPSchema> readListFromPPTable(List<String> pp_ids, String region, TraceMsg traceMsg) throws IOException {
        String tableName = getPPTableName(region, traceMsg);
        List<String> jsonList = this.getValueList(tableName, pp_ids, "s", "info", traceMsg);
        return jsonList.stream().map(json -> GsonUtil.GsonToBean(json, PPSchema.class)).collect(Collectors.toList());
    }

//    public void writeToIndexTable(IndexSchema index) throws Exception {
//        String value = GsonUtil.BeanToJson(index);
//        this.putValue(IndexTableName, index.getIndex_id(), "s", "info", value);
//    }

    public void writeToIndexTable(IndexSchema index, String region, TraceMsg traceMsg) throws Exception {
        String tableName = getIndexTableName(region, traceMsg);
        String value = GsonUtil.BeanToJson(index);
        this.putValue(tableName, index.getIndex_id(), "s", "info", value);
    }

    /**
     * 获取索引表名
     * @param region 区域
     * @param traceMsg 追踪消息
     * @return 表名
     */
    public String getIndexTableName(String region, TraceMsg traceMsg) {
        String tableName = IndexTableName;
        if (hbase_split_table_enable && !IndexTableNameForRegion.isEmpty()) {
            tableName = IndexTableNameForRegion.getOrDefault(region.toLowerCase(Locale.ROOT), "");
            if ("".equals(tableName)) {
                traceMsg.addEvent("not_unique_index_table_for_region", GsonUtil.BeanToJson(IndexTableNameForRegion));
                tableName = IndexTableName;
            }
        }
        return tableName;
    }

    // 这里是fmtAddress 是按照model约定的规则生成的字符串，具体规则见调用方的处理逻辑
    public  String  readFromVectorTable(String fmtAddress, String region, TraceMsg traceMsg) throws Exception {
        String cache_key = fmtAddress;
        cache_key = CommonUtil.sha256(cache_key).substring(0,5) + "_" +cache_key;
        String tableName = getVectorTableName(region, traceMsg);
        traceMsg.addEvent("vector_cache_table", tableName);
        String value = this.getValue(tableName, cache_key, "s", "info", traceMsg);
        return value;
    }

    public  void updateVector(String fmtAddress, String vector, String region, TraceMsg traceMsg) throws Exception {
        try {
            String tableName = getVectorTableName(region, traceMsg);
            System.out.println("table name: " + tableName);
            traceMsg.addEvent("vector_cache_table", tableName);
            String cache_key = fmtAddress;
//            cache_key = CommonUtil.sha256(cache_key).substring(0,5) + "_" +cache_key;
            cache_key = CommonUtil.sha256(cache_key).substring(0,5);
            System.out.println("cache key: " + cache_key);
            System.out.println("vector : " + vector);
            this.putValue(tableName, cache_key, "s", "info", vector);
        }
        catch (Exception e) {
            System.out.println("update_exception: " + CommonUtil.getStackTrace(e));
            traceMsg.addEvent("update_vector_exception", CommonUtil.getStackTrace(e));
        }
    }

    /**
     * 获取向量表名
     * @param region 区域
     * @param traceMsg 追踪消息
     * @return 表名
     */
    public String getVectorTableName(String region, TraceMsg traceMsg) {
        String tableName = VectorTableName;
        if (hbase_split_table_enable && !VectorTableNameForRegion.isEmpty()) {
            tableName = VectorTableNameForRegion.getOrDefault(region.toLowerCase(Locale.ROOT), "");
            if ("".equals(tableName)) {
                traceMsg.addEvent("not_unique_vector_table_for_region", GsonUtil.BeanToJson(VectorTableNameForRegion));
                tableName = VectorTableName;
            }
        }
        return tableName;
    }

    /**
     * 向HBase表中写入数据
     * @param tableName 表名
     * @param rowKey 行键
     * @param columnFamily 列族
     * @param column 列名
     * @param value 值
     * @throws Exception 如果发生异常
     */
    public void putValue(String tableName, String rowKey, String columnFamily, String column, String value) throws Exception {
        BufferedMutator mutator = con.getBufferedMutator(TableName.valueOf(tableName));
        Put put = new Put(Bytes.toBytes(rowKey));
        put.addColumn(Bytes.toBytes(columnFamily), Bytes.toBytes(column), Bytes.toBytes(value));
        mutator.mutate(put);
        mutator.flush();
        mutator.close();
    }

    /**
     * 从HBase表中删除数据
     * @param tableName 表名
     * @param rowKey 行键
     * @throws Exception 如果发生异常
     */
    public void deleteValue(String tableName, String rowKey) throws Exception {
        BufferedMutator mutator = con.getBufferedMutator(TableName.valueOf(tableName));
        Delete delete = new Delete(Bytes.toBytes(rowKey));
        mutator.mutate(delete);
        mutator.flush();
        mutator.close();
    }

    /**
     * 关闭HBase连接和表连接
     * @throws IOException 如果发生IO异常
     */
    public void close() throws IOException {
        for (Map.Entry<String, Table> e: OpenedHbaseTableMap.entrySet()) {
            try {
                Table t = e.getValue();
                if (t != null) {
                    t.close();
                }
            } catch (Exception exception) {
//                do nothing
            }
        }
        con.close();
    }

    /**
     * HBase异常类
     * 用于表示从HBase读取数据时未找到记录的情况
     */
    public static class FusionHbaseException extends Exception {
        private String id;
        private String table;
        
        public FusionHbaseException(String id, String table) {
            this.id = id;
            this.table = table;
        }

        @Override
        public String toString() {
            return "FusionHbaseException {read row_key = " + id + " from " + table + " not found" + '}';
        }
    }

}
