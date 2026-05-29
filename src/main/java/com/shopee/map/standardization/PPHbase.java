package com.shopee.map.standardization;

import com.shopee.map.fusion.LabelCompletenessType;
import com.shopee.map.schema.*;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.token.TokenUtil;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.ByteStringer;
import ch.hsr.geohash.GeoHash;

import static com.shopee.map.utils.CommonUtil.sortByValue;

import java.io.IOException;
import java.util.HashMap;
import java.util.Locale;

public class PPHbase {
    private static StandardizationConfig config;
    private static Connection con = null;
    private static String pp_table;
    private static HashMap<String, String> pp_table_for_region;
    private static String index_table;
    private static HashMap<String, String> index_table_for_region;
    private static String ods_pp_mapping_hbase_table;
    private static HashMap<String, String> ods_pp_mapping_hbase_table_for_region;
    private static String ner_result_table;
    private static HashMap<String, String> ner_result_table_for_region;
    private static String ods_table;
    private static HashMap<String, String> ods_table_for_region;
    private static String index_pps_relation_table;
    private static HashMap<String, String> index_pps_relation_table_for_region;
    private static boolean hbase_split_table_enable = false;
    private  static String vectorTableName;
    private  static HashMap<String, String> vectorTableNameForRegion;
    private static String vn_fmt_admin_mapping_table;
    private static String vn_pp_to_filter_table;
    private static String br_zipcode_latlng_mapping_table;
    private static String br_zipcode_street_mapping_table;
    private static String sg_zipcode_table;
    private static String id_llm_fmt_table;
    private static String br_std_address_mapping_table;
    public static String th_std_address_mapping_table;
    private static String id_latlng_to_zipcode_mapping_table;
    private static String th_latlng_to_zipcode_mapping_table;
    private static String br_latlng_to_zipcode_mapping_table;

    public static void Init(boolean is_test_env){
        config = StandardizationConfig.getInstance(is_test_env);
        pp_table = config.getPp_table();
        pp_table_for_region = config.pp_table_for_region;
        index_table = config.getIndex_table();
        index_table_for_region = config.index_table_for_region;
        ner_result_table = config.getNer_result_table();
        ner_result_table_for_region = config.ner_result_table_for_region;
        ods_table = config.getOds_table();
        ods_table_for_region = config.ods_table_for_region;
        index_pps_relation_table = config.getIndex_pps_relation_table();
        index_pps_relation_table_for_region = config.getIndex_pps_relation_table_for_region();
        ods_pp_mapping_hbase_table = config.getOds_pp_mapping_hbase_table();
        ods_pp_mapping_hbase_table_for_region = config.ods_pp_mapping_hbase_table_for_region;
        hbase_split_table_enable = config.hbase_split_table_enable;
        vectorTableName = config.vector_table_name;
        vectorTableNameForRegion = config.vector_table_name_for_region;
        vn_fmt_admin_mapping_table = config.vn_fmt_admin_mapping_table;
        vn_pp_to_filter_table = config.vn_pp_to_filter_table;
        br_zipcode_latlng_mapping_table = config.br_zipcode_latlng_mapping_table;
        br_zipcode_street_mapping_table = config.br_zipcode_street_mapping_table;
        br_std_address_mapping_table = config.br_std_address_mapping_table;
        id_latlng_to_zipcode_mapping_table = config.id_latlng_to_zipcode_mapping_table;
        th_latlng_to_zipcode_mapping_table = config.th_latlng_to_zipcode_mapping_table;
        br_latlng_to_zipcode_mapping_table = config.br_latlng_to_zipcode_mapping_table;
        sg_zipcode_table = config.sg_zipcode_table;
        th_std_address_mapping_table = config.th_std_address_mapping_table;
        id_llm_fmt_table = config.id_llm_fmt_table;
        try {
            Configuration conf = HBaseConfiguration.create();
            conf.set("hbase.security.authentication", "DIGEST");
            User currentUser = User.getCurrent();
            System.out.println("current hbase user: " + currentUser.toString());
            System.out.println("current hbase password: " + config.getHbase_security_passwd());

            TokenUtil.setUserPassword(currentUser, config.getHbase_security_passwd());
            conf.set("hbase.zookeeper.quorum", config.getHbase_zookeeper_quorum());
            conf.set("zookeeper.znode.parent",  config.getHbase_zookeeper_znode_parent());
            con = ConnectionFactory.createConnection(conf);
        } catch (IOException e) {
            System.out.println("init hbase exception: " + CommonUtil.getStackTrace(e));
            throw new RuntimeException(e);
        }
    }

    public static String getValue(String tableName,String rowKey,String columnFamily,String column) throws IOException {
        Result result = null;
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
    public static void putODSPPMapping(String ods_id,String  pp_id) throws Exception {

        putValue(ods_pp_mapping_hbase_table, ods_id, "o", "info", pp_id);
    }
    public static void putODSPPMapping(String ods_id,String  pp_id, String region, TraceMsg traceMsg) throws Exception {
        String tableName = "";
        if (!hbase_split_table_enable) {
            tableName = ods_pp_mapping_hbase_table;
        } else {
            tableName = ods_pp_mapping_hbase_table_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), "");
            if("".equals(tableName)) {
                tableName = ods_pp_mapping_hbase_table;
                traceMsg.addEvent("ods_pp_mapping_hbase_table_default", "hbase_split_table_enable, but not table for this region: " + region);
            }
        }

        traceMsg.addEvent("ods_pp_mapping_hbase_table_put", tableName);
        putValue(tableName, ods_id, "o", "info", pp_id);

    }

    public static String getODSPPMapping(String odsID, String region, TraceMsg traceMsg)  {
        String result = "";
        String tableName = "";
        try
        {
            if (!hbase_split_table_enable) {
                tableName = ods_pp_mapping_hbase_table;
            } else {
                tableName = ods_pp_mapping_hbase_table_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), "");
                if("".equals(tableName)) {
                    tableName = ods_pp_mapping_hbase_table;
                    traceMsg.addEvent("ods_pp_mapping_hbase_table_default", "hbase_split_table_enable, but not table for this region: " + region);
                }
            }
            traceMsg.addEvent("ods_pp_mapping_hbase_table_get", tableName);
            result = getValue(tableName, odsID, "o", "info");
        } catch (Exception e) {
            traceMsg.addEvent("getODSPPMapping_exception", CommonUtil.getStackTrace(e));
            return null;
        }
        return result;
    }

    public static String getIndexPpsRelation(String region, String index_id, TraceMsg traceMsg)  {
        String result = "";
        String tableName = "";
        try
        {
            if (!hbase_split_table_enable) {
                tableName = index_pps_relation_table;
            } else {
                tableName = index_pps_relation_table_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), "");
                if("".equals(tableName)) {
                    tableName = index_pps_relation_table;
                    traceMsg.addEvent("index_pps_relation_table_default", "hbase_split_table_enable, but not table for this region: " + region);
                }
            }
            traceMsg.addEvent("index_pps_relation_table_get", tableName);
            result = getValue(tableName, index_id, "r", "info");
        } catch (Exception e) {
            traceMsg.addEvent("getIndexPpsRelation_exception", CommonUtil.getStackTrace(e));
            return null;
        }
        return result;
    }

    public static PPSchema getPP(String ppID, String region, TraceMsg traceMsg)  {
        try {
            String tableName = "";
            if (!hbase_split_table_enable) {
                tableName = pp_table;
            } else {
                tableName = pp_table_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), "");
                if("".equals(tableName)) {
                    tableName = pp_table;
                    traceMsg.addEvent("pp_table_default", "hbase_split_table_enable, but not table for this region: " + region);
                }
            }
            traceMsg.addEvent("pp_table_get", tableName);
            String value = getValue(tableName, ppID, "s", "info");
            PPSchema result = GsonUtil.GsonToBean(value, PPSchema.class);
            return result;
        } catch (Exception e) {
            traceMsg.addEvent("getPP_exception", CommonUtil.getStackTrace(e));
            return null;
        }
    }

    public static void putPP(String rowkey, PPSchema pp, String region, TraceMsg traceMsg) {
        pp.getExtra_info().put("completeness_type", LabelCompletenessType.label(pp, traceMsg));
        traceMsg.addEvent("pp_completeness_type", pp.getExtra_info().get("completeness_type"));
        // stvw 写库时使用不转义序列化，使 stvw_info 等 URL 与发送端一致（&= 不变成 \u003d \u0026）
        String ppContentJson = AccessUtil.Stvw.equals(pp.getCommon_info().getSource_name())
                ? GsonUtil.BeanToJsonNoHtmlEscape(pp)
                : GsonUtil.BeanToJson(pp);
        String tableName = "";
        try {
            if (!hbase_split_table_enable) {
                tableName = pp_table;
            } else {
                tableName = pp_table_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), "");
                if("".equals(tableName)) {
                    tableName = pp_table;
                    traceMsg.addEvent("pp_table_default", "hbase_split_table_enable, but not table for this region: " + region);
                }
            }
            traceMsg.addEvent("pp_table_put", tableName);
            traceMsg.addEvent("pp_table_put_data", ppContentJson);
            putValue(tableName, rowkey, "s", "info", ppContentJson);
        } catch (Exception e) {
            traceMsg.addEvent("putPP_exception", CommonUtil.getStackTrace(e));
        }
    }


    public static NerSchema. NewNerOutput getNER(String rowKey, TraceMsg traceMsg){
        NerSchema.NewNerOutput thNerOutput = null;
        String value = null;
        try{
            traceMsg.addEvent("get key",rowKey);
            value =  getValue(ner_result_table, rowKey, "s", "info");
            if (StringUtils.isBlank(value)){
                traceMsg.addEvent("NER CACHE NOT HIT","raw_address = " + rowKey);
                return null;
            }
            thNerOutput = GsonUtil.GsonToBean(value, NerSchema.NewNerOutput.class);
        }catch (Exception e){
            traceMsg.has_error = true;
            traceMsg.addErrorCode("GET NER ERROR");
            traceMsg.addEvent("error ",CommonUtil.getStackTrace(e));
            traceMsg.addEvent("json_result",value);
        }
        return thNerOutput;
    }

    public static NerSchema. NewNerOutput getNER(String rowKey, String region, TraceMsg traceMsg){
        NerSchema.NewNerOutput thNerOutput = null;
        String value = null;
        try{
            traceMsg.addEvent("get key",rowKey);
            String tableName = "";
            if (!hbase_split_table_enable) {
                tableName = ner_result_table;
            }else {
                tableName = ner_result_table_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), "");
                if("".equals(tableName)) {
                    tableName = ner_result_table;
                    traceMsg.addEvent("ner_result_table_default", "hbase_split_table_enable, but not table for this region: " + region);
                }
            }
            traceMsg.addEvent("ner_result_table_get", tableName);
                value =  getValue(tableName, rowKey, "s", "info");
            if (StringUtils.isBlank(value)){
                traceMsg.addEvent("NER CACHE NOT HIT","raw_address = " + rowKey);
                return null;
            }
            traceMsg.addEvent("ner_in_cache", value);
            thNerOutput = GsonUtil.GsonToBean(value, NerSchema.NewNerOutput.class);
        }catch (Exception e){
            traceMsg.has_error = true;
            traceMsg.addErrorCode("GET NER ERROR");
            traceMsg.addEvent("error ",CommonUtil.getStackTrace(e));
            traceMsg.addEvent("json_result",value);
        }
        return thNerOutput;
    }

    public static NerSchema.NerOutput getNERid(String raw_address){
        String rowKey = CommonUtil.sha256(raw_address);
        String value;
        try {
            value = getValue(ner_result_table, rowKey, "s", "info");
        } catch (IOException e) {
            return null;
        }
        if(StringUtils.isBlank(value))
            return null;
        return GsonUtil.GsonToBean(value, NerSchema.NerOutput.class);
    }

    public static NerSchema.NerOutput getNERid(String raw_address, String region, TraceMsg traceMsg){
        String rowKey = CommonUtil.sha256(raw_address);
        String value;
        String tableName = "";
        try {
            if (!hbase_split_table_enable) {
                tableName = ner_result_table;
            } else {
                tableName = ner_result_table_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), "");
                if("".equals(tableName)) {
                    tableName = ner_result_table;
                    traceMsg.addEvent("ner_result_table_default", "hbase_split_table_enable, but not table for this region: " + region);
                }
            }
            traceMsg.addEvent("ner_result_table_get", tableName);
            value = getValue(tableName, rowKey, "s", "info");
        } catch (IOException e) {
            traceMsg.addEvent("getNERid_exception", CommonUtil.getStackTrace(e));
            return null;
        }
        if(StringUtils.isBlank(value))
            return null;
        return GsonUtil.GsonToBean(value, NerSchema.NerOutput.class);
    }

    public static void putNER(String rowKey, String ner_result, TraceMsg traceMsg){
        try {
            traceMsg.addEvent("put key",rowKey);
            putValue(ner_result_table,rowKey,"s","info",ner_result);
        } catch (Exception e) {
        }
    }

    public static void putNER(String rowKey, String ner_result, String region, TraceMsg traceMsg){
        String tableName = "";
        try {
            traceMsg.addEvent("put key",rowKey);
            if (!hbase_split_table_enable) {
                tableName = ner_result_table;
            }else {
                tableName = ner_result_table_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), "");
                if("".equals(tableName)) {
                    tableName = ner_result_table;
                    traceMsg.addEvent("ner_result_table_default", "hbase_split_table_enable, but not table for this region: " + region);
                }
            }
            traceMsg.addEvent("ner_result_table_put", tableName);
            putValue(tableName,rowKey,"s","info",ner_result);
        } catch (Exception e) {
            traceMsg.addEvent("putNER_exception", CommonUtil.getStackTrace(e));
        }
    }
    public static String getOds(String ods_id) {
        String value = null;
        try {
            value = getValue(ods_table, ods_id, "o", "info");
        } catch (IOException e) {}
        return value;
    }

    public static String getOds(String ods_id, String region, TraceMsg traceMsg) {
        String value = null;
        String tableName = "";
        try {
            if (!hbase_split_table_enable) {
                tableName = ods_table;
            }else {
                tableName = ods_table_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), "");
                if("".equals(tableName)) {
                    tableName = ods_table;
                    traceMsg.addEvent("ods_table_default", "hbase_split_table_enable, but not table for this region: " + region);
                }
            }
            traceMsg.addEvent("ods_table_get", tableName);
            value = getValue(tableName, ods_id, "o", "info");
        } catch (IOException e) {
            traceMsg.addEvent("getOds_exception", CommonUtil.getStackTrace(e));
        }
        return value;
    }
    public static IndexSchema getIndex(String index_id){
        String value = null;
        try {
            value = getValue(index_table, index_id, "s", "info");
        } catch (IOException e) {
        }
        return GsonUtil.GsonToBean(value, IndexSchema.class);
    }

    public static IndexSchema getIndex(String index_id, String region, TraceMsg traceMsg){
        String value = null;
        String tableName = "";
        try {
            if (!hbase_split_table_enable) {
                tableName = index_table;
            }else {
                tableName = index_table_for_region.getOrDefault(region.toLowerCase(Locale.ROOT), "");
                if("".equals(tableName)) {
                    tableName = index_table;
                    traceMsg.addEvent("index_table_default", "hbase_split_table_enable, but not table for this region: " + region);
                }
            }
            traceMsg.addEvent("index_table_get", tableName);
            value = getValue(tableName, index_id, "s", "info");
        } catch (IOException e) {
            traceMsg.addEvent("getIndex_exception", CommonUtil.getStackTrace(e));
        }
        return GsonUtil.GsonToBean(value, IndexSchema.class);
    }


// 这里是fmtAddress 是按照model约定的规则生成的字符串，具体规则见调用方的处理逻辑
    public static String  readFromVectorTable(String fmtAddress, String region, TraceMsg traceMsg) throws Exception {
        String cache_key = fmtAddress;
        cache_key = CommonUtil.sha256(cache_key).substring(0,5) + "_" +cache_key;
        traceMsg.addEvent("vector_cache_key", cache_key);
        String tableName = getVectorTableName(region, traceMsg);
        traceMsg.addEvent("vector_cache_table", tableName);
        String value = getValue(tableName, cache_key, "s", "info");
        return value;
    }

    public static void updateVector(String fmtAddress, String vector, String region, TraceMsg traceMsg) throws Exception {
        try {
            String tableName = getVectorTableName(region, traceMsg);
//            System.out.println("table name: " + tableName);
            traceMsg.addEvent("vector_cache_table", tableName);
            String cache_key = fmtAddress;
            cache_key = CommonUtil.sha256(cache_key).substring(0,5) + "_" +cache_key;
//            cache_key = CommonUtil.sha256(cache_key).substring(0,5);
            traceMsg.addEvent("vector_cache_key", cache_key);
//            System.out.println("cache key: " + cache_key);
//            System.out.println("vector : " + vector);
            putValue(tableName, cache_key, "s", "info", vector);
        }
        catch (Exception e) {
//            System.out.println("update_exception: " + CommonUtil.getStackTrace(e));
            traceMsg.addEvent("update_vector_exception", CommonUtil.getStackTrace(e));
        }

    }

    public static String getVectorTableName(String region, TraceMsg traceMsg) {
        String tableName = vectorTableName;
        if (hbase_split_table_enable && !vectorTableNameForRegion.isEmpty()) {
            tableName = vectorTableNameForRegion.getOrDefault(region.toLowerCase(Locale.ROOT), "");
            if ("".equals(tableName)) {
                traceMsg.addEvent("not_unique_vector_table_for_region", GsonUtil.BeanToJson(vectorTableNameForRegion));
                tableName = vectorTableName;
            }
        }
        return tableName;
    }

    public static String  readFromVNFmtAdminMappingTable(String fmtAddress, TraceMsg traceMsg) throws Exception {
        String tableName = vn_fmt_admin_mapping_table;
        traceMsg.addEvent("vn_fmt_admin_mapping_table", tableName);
        String cache_key = fmtAddress;
        cache_key = CommonUtil.sha256(cache_key);
        traceMsg.addEvent("hbase_id", "fmt: " + fmtAddress + ", hbase id: " + cache_key);

        String value = getValue(tableName, cache_key, "r", "info");
        return value;
    }

    public static String  readFromVNPPToFilterTable(String ppid, TraceMsg traceMsg) {
        try {
            String tableName = vn_pp_to_filter_table;
            traceMsg.addEvent("pp_to_filter_table", tableName);
            String cache_key = ppid;
            traceMsg.addEvent("hbase_id", "ppid: " + ppid);
            String value = getValue(tableName, cache_key, "r", "info");
            traceMsg.addEvent("pp_to_filter_table_content", "pp id: " + ppid + ", value in hbase: " + value);
            return value;
        } catch (Exception e) {
            traceMsg.addEvent("read_pp_to_filter_table_exception", CommonUtil.getStackTrace(e));
            return "";
        }

    }

    public static String  readFromBRZipcodeLatLngMappingTable(PPSchema pp, TraceMsg traceMsg) {
        try {
            String tableName = br_zipcode_latlng_mapping_table;
            String s = pp.getZipcode() + "_" + pp.getAdmin1() + "_" + pp.getAdmin2();
            String cache_key = CommonUtil.sha256(s);
            traceMsg.addEvent("br_zipcode_latlng_mapping_table", "table: " + tableName + ", sha256 input: " + s + ", hbase_id: " + cache_key);
            String value = getValue(tableName, cache_key, "r", "info");
            return value;
        } catch (Exception e) {
            traceMsg.addEvent("br_read_zipcode_latlng_mapping_exception", CommonUtil.getStackTrace(e));
            return "";
        }

    }

    public static String  readFromBRStreetLatLngMappingTable(String s, TraceMsg traceMsg) {
        try {
            String tableName = br_zipcode_latlng_mapping_table;
            String cache_key = CommonUtil.sha256(s);
            traceMsg.addEvent("br_street_latlng_mapping_table", "table: " + tableName + ", sha256 input: " + s + ", hbase_id: " + cache_key);
            String value = getValue(tableName, cache_key, "r", "info");
            return value;
        } catch (Exception e) {
            traceMsg.addEvent("br_read_street_latlng_mapping_exception", CommonUtil.getStackTrace(e));
            return "";
        }

    }

    public static String  readFromBRZipcodeStreetMappingTable(String zipcode, TraceMsg traceMsg) {
        try {
            String tableName = br_zipcode_street_mapping_table;
            String cache_key = CommonUtil.sha256(zipcode).substring(0,5) + "_" + zipcode;
            traceMsg.addEvent("br_zipcode_street_mapping_table", "table: " + tableName + ", hbase_id: " + cache_key);
            String value = getValue(tableName, cache_key, "r", "info");
            return value;
        } catch (Exception e) {
            traceMsg.addEvent("br_read_zipcode_street_mapping_exception", CommonUtil.getStackTrace(e));
            return "";
        }

    }

    public static String  readFromSGZipcodeTable(String zipcode, TraceMsg traceMsg) {
        try {
            String tableName = sg_zipcode_table;
            String cache_key = CommonUtil.sha256(zipcode).substring(0,5) + "_" + zipcode;
            traceMsg.addEvent("sg_zipcode_table", "table: " + tableName + ", hbase_id: " + cache_key);
            String value = getValue(tableName, cache_key, "z", "info");
            return value;
        } catch (Exception e) {
            traceMsg.addEvent("sg_read_zipcode_table_exception", CommonUtil.getStackTrace(e));
            return "";
        }

    }

    public static String  readFromTHStdAddressMappingTable(String key, TraceMsg traceMsg) {
        try {
            String tableName = th_std_address_mapping_table;
            traceMsg.addEvent("th_std_address_mapping_table", "table: " + tableName + ", hbase_id: " + key);
            String value = getValue(tableName, key, "r", "info");
            traceMsg.addEvent("std_address_mapping_value", value);
            return value;
        } catch (Exception e) {
            traceMsg.addEvent("th_read_std_address_mapping_exception", CommonUtil.getStackTrace(e));
            return "";
        }

    }
    public static String  readFromIDLLMFmtTable(String original_address, TraceMsg traceMsg) {
        try {
            String tableName = id_llm_fmt_table;
            // 先转小写再 sha256
            String normalized = StringUtils.defaultString(original_address).toLowerCase(Locale.ROOT);
            String cache_key = CommonUtil.sha256(normalized);
            traceMsg.addEvent("id_llm_fmt_table", "table: " + tableName + ", hbase_id: " + cache_key);
            String value = getValue(tableName, cache_key, "s", "info");
            traceMsg.addEvent("id_llm_fmt_table_value", "value: " + value);
            return value;
        } catch (Exception e) {
            traceMsg.addEvent("id_llm_fmt_table_exception", CommonUtil.getStackTrace(e));
            return "";
        }
    }

    public static String  readFromBRStdAddressMappingTable(String raw_address, TraceMsg traceMsg) {
        try {
            String tableName = br_std_address_mapping_table;
            raw_address = StringUtils.trim(raw_address).toLowerCase(Locale.ROOT);
            String cache_key = CommonUtil.sha256(raw_address);
            traceMsg.addEvent("br_std_address_mapping_table", "table: " + tableName + ", hbase_id: " + cache_key + ", raw_address: " + raw_address);
            String value = getValue(tableName, cache_key, "r", "info");
            traceMsg.addEvent("std_address_mapping_value", value);
            return value;
        } catch (Exception e) {
            traceMsg.addEvent("br_read_std_address_mapping_exception", CommonUtil.getStackTrace(e));
            return "";
        }

    }

    public static String  readFromLatLngToZipcodeMappingTable(double longitude, double latitude, String region, String prefix, TraceMsg traceMsg) {
        try {
            String tableName = "";
            if (region.equals("ID")) {
                tableName = id_latlng_to_zipcode_mapping_table;
            } else if (region.equals("TH")) {
                tableName = th_latlng_to_zipcode_mapping_table;
            } else if (region.equals("BR")) {
                tableName = br_latlng_to_zipcode_mapping_table;
            } else {
                traceMsg.addEvent("read_latlng_to_zipcode_mapping_table_exception", "region not supported: " + region);
                return "";
            }
            String cache_key = CommonUtil.geohash(latitude, longitude, 7);
            if (StringUtils.isNotBlank(prefix)) {
                cache_key = prefix + "_" + cache_key;
            }
            String hbase_id = CommonUtil.sha256(cache_key);
            traceMsg.addEvent("latlng_to_zipcode_mapping_table", "table: " + tableName + ", hbase_id: " + hbase_id + ", cache_key: " + cache_key);
            String value = getValue(tableName, hbase_id, "z", "zipcode");
            return value;
        } catch (Exception e) {
            traceMsg.addEvent("read_latlng_to_zipcode_mapping_table_exception", CommonUtil.getStackTrace(e));
            return "";
        }
    }


    public static void close(){
        try {
            System.out.println("close hbase con");
            con.close();
            System.out.println("close hbase con done");

        } catch (IOException e) {
        }
    }




}
