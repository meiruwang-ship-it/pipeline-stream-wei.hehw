package com.shopee.map.aggregate;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.shopee.map.fusion.HbaseUtil;
import com.shopee.map.schema.IndexESSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.ESUtil;
import com.shopee.map.utils.GsonUtil;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class HbasePPTest {

    public static void main(String[] args) throws Exception {
        String configFile = "aggregateConfigTestEnv.json";
        String traceConfigFile = "traceConfigTestEnv.json";
        Init.init(configFile, traceConfigFile);
        AggregateConfig config = Init.config;
        Boolean is_test_env = false;

        HbaseUtil hbase = new HbaseUtil(config.hbase_security_passwd, is_test_env);
        String pp_id = "36XGRjZqiJB4MKYX";
        PPSchema pp = hbase.readFromPPTable(pp_id, "ID", new TraceMsg());
        System.out.println(pp);

        TraceMsg traceMsg = TraceMsg.newAggregateTraceMsg();
        ElasticsearchClient es = ESUtil.getESClient(config.es_user, config.es_passwd, config.es_domain, config.es_port);
        RecallResult recallResult = Recall.recallByPP(null, es, pp, pp.GetCountry(), config.es_recall_size, traceMsg, config);
        System.out.println(GsonUtil.BeanToJson(traceMsg));
    }

    @Test
    void queryRawData() throws Exception {
//        String configFile = "aggregateConfigTestEnv.json";
//        String traceConfigFile = "traceConfigTestEnv.json";
//        Init.init(configFile, traceConfigFile);
//        Boolean is_test_env = false;
//
//        HbaseUtil hbase = new HbaseUtil(Init.config.hbase_security_passwd, is_test_env);
//        String pp_id = "36XGRjZqiJB4MKYX";
//        try {
//            PPSchema pp = hbase.readFromPPTable(pp_id);
//            System.out.println(pp);
//        }catch (Exception e) {
//            e.printStackTrace();
//        }
    }
}