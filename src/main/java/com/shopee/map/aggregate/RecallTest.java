package com.shopee.map.aggregate;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.shopee.map.schema.IndexESSchema;
import com.shopee.map.schema.IndexSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.ESUtil;
import com.shopee.map.utils.GsonUtil;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

class RecallTest {

    public static void main(String[] args) throws Exception {

        Init.init("aggregateConfigTestEnv.json", "traceConfigTestEnv.json");
        AggregateConfig config = Init.config;
        ElasticsearchClient es = ESUtil.getESClient(config.es_user, config.es_passwd, config.es_domain, config.es_port);
        String index = Recall.getIndex("VN", config);
        List<String> idList = new ArrayList<>();
        idList.add("08VNa4Qam7hONQMwp2");
        idList.add("8fVNGL5ZbJcBO9WZBE");
        idList.add("6aVNBmNXnBF3GKxPm6");
        TraceMsg traceMsg = TraceMsg.newAggregateTraceMsg();
        AggregateMessage aggregateMessage = new AggregateMessage();
        Recall.batchRequestByIndexID(aggregateMessage, es, index, idList, traceMsg);
        System.out.println(aggregateMessage.vectorEsDatas.size());

        long i = 0;
        ArrayList<Long> times = new ArrayList<Long>(){};
        while(i < 100) {
            Long t = System.nanoTime();
            times.add(t);
            i++;
        }
        System.out.println(times);
    }

    @Test
    void getInstance() {
    }

    @Test
    void recallBatchSearch() throws Exception {
//        Init.init("/Users/jamestao.yang/git/git.garena.com/shopee/map/poi/pipeline-stream/src/main/resources/aggregateConfigTestEnv.json", "");
//        AggregateConfig config = Init.config;
//        ElasticsearchClient es = ESUtil.getESClient(config.es_user, config.es_passwd, config.es_domain, config.es_port);
//        String index = Recall.getIndex("vn", config);
//        List<String> idList = new ArrayList<>();
//        idList.add("08VNa4Qam7hONQMwp2");
//        idList.add("8fVNGL5ZbJcBO9WZBE");
//        idList.add("6aVNBmNXnBF3GKxPm6");
//        TraceMsg traceMsg = TraceMsg.newAggregateTraceMsg();
//        Recall.batchRequestByIndexID(es, index, idList, traceMsg);
//        System.out.println(agg.size());
    }

    @Test
    void recall() throws Exception {
        
//        String json = "{\"pp_id\": \"1663666795_2022-08-05165886992\", \"is_deleted\": false, \"place_type\": 0, \"common_info\": {\"confidence\": 20, \"copyright\": true, \"source_name\": \"IN_US\", \"source_version\": \"2022-08-05\"}, \"poi_info\": {\"name_info\": {\"name\": {\"id\": \"kompleks ari karya indah iv\"}}, \"category\": null}, \"address_info\": {\"formatted_address\": {\"id\": \"Kompleks Ari Karya Indah Iv, Jalan Perdamaian No. b20, Sei/Sungai Kakap, Kab. Kubu Raya, Kalimantan Barat 78381, Indonesia\"}, \"partial_formatted_address\": {\"id\": \"Kompleks Ari Karya Indah Iv, Jalan Perdamaian No. b20\"}, \"alias_formatted_address\": null, \"raw_address\": [{\"lang_code\": \"id\", \"value\": \"jl.perdamaian komp ari karya indah iv nomor b20\", \"source_version\": \"2022-08-05\", \"confidence\": 20}], \"address_component\": {\"area_info\": null, \"street_info\": {\"street_1\": {\"id\": {\"lang_code\": \"id\", \"value\": \"jalan perdamaian\", \"street_number\": \"\", \"tag\": \"jalan\", \"source_version\": \"2022-08-05\", \"confidence\": 20}}}, \"building_number\": null, \"floor_number\": null, \"room_number\": null, \"house_number\": \"b20\"}}, \"admin_info\": {\"admin_division\": {\"admin_division_1\": {\"value\": \"Kalimantan Barat\", \"source_version\": \"2022-08-05\", \"confidence\": 20}, \"admin_division_2\": {\"value\": \"Kab. Kubu Raya\", \"source_version\": \"2022-08-05\", \"confidence\": 20}, \"admin_division_3\": {\"value\": \"Sei/Sungai Kakap\", \"source_version\": \"2022-08-05\", \"confidence\": 20}, \"admin_division_4\": null, \"admin_division_5\": null, \"admin_division_6\": null, \"admin_division_7\": null, \"admin_division_8\": null}, \"zipcode\": null}, \"location_info\": {\"center\": {\"latitude\": -0.06755699962377548, \"longitude\": 109.3021011352539, \"source_version\": \"2022-08-05\", \"confidence\": 20}, \"geometry\": null}}\n";
//        String json = "{\"pp_id\":\"1663666408_2022-08-0554176135\",\"is_deleted\":false,\"place_type\":0,\"common_info\":{\"confidence\":20,\"copyright\":true,\"source_name\":\"IN_US\",\"source_version\":\"2022-08-05\"},\"poi_info\":{\"name_info\":{\"name\":{\"id\":\"rumah bu ami jual pnytan\"}},\"category\":null},\"address_info\":{\"formatted_address\":{\"id\":\"Alfamart, Jalan Moch Toha Gang Haji Ahmad No. 32, RT.6/RW.5, Ciseureuh, Regol, Kota Bandung, Jawa Barat 40255, Indonesia\"},\"partial_formatted_address\":{\"id\":\"Alfamart, Jalan Moch Toha Gang Haji Ahmad No. 32, RT.6/RW.5, Ciseureuh\"},\"alias_formatted_address\":null,\"raw_address\":[{\"lang_code\":\"id\",\"value\":\"rumah bu ami jual pnytan, jalan krukah selatan ixb no.12, rt.9/rw.5, ngagelrejo, wonokromo\",\"source_version\":\"2022-08-05\",\"confidence\":20}],\"address_component\":{\"area_info\":{\"area_1\":{\"id\":{\"lang_code\":\"id\",\"value\":\"5\",\"tag\":\"rw\",\"source_version\":\"2022-08-05\",\"confidence\":20}},\"area_2\":{\"id\":{\"lang_code\":\"id\",\"value\":\"6\",\"tag\":\"rt\",\"source_version\":\"2022-08-05\",\"confidence\":20}}},\"street_info\":{\"street_1\":{\"id\":{\"lang_code\":\"id\",\"value\":\"jalan krukah selatan ixb\",\"street_number\":\"\",\"tag\":\"jalan\",\"source_version\":\"2022-08-05\",\"confidence\":20}}},\"building_number\":null,\"floor_number\":null,\"room_number\":null,\"house_number\":\"12\"}},\"admin_info\":{\"admin_division\":{\"admin_division_1\":{\"value\":\"Jawa Barat\",\"source_version\":\"2022-08-05\",\"confidence\":20},\"admin_division_2\":{\"value\":\"Kota Bandung\",\"source_version\":\"2022-08-05\",\"confidence\":20},\"admin_division_3\":{\"value\":\"Regol\",\"source_version\":\"2022-08-05\",\"confidence\":20},\"admin_division_4\":{\"value\":\"Ciseureuh\",\"source_version\":\"2022-08-05\",\"confidence\":20},\"admin_division_5\":{\"value\":\"Ngagelrejo\",\"source_version\":\"2022-08-05\",\"confidence\":20},\"admin_division_6\":null,\"admin_division_7\":null,\"admin_division_8\":null},\"zipcode\":null},\"location_info\":{\"center\":{\"latitude\":-7.2955498695373535,\"longitude\":112.75157928466797,\"source_version\":\"2022-08-05\",\"confidence\":20},\"geometry\":null}}";
        String json = "{\"pp_id\":\"1049707211766366208\",\"is_deleted\":false,\"place_type\":1,\"extra_info\":{},\"common_info\":{\"confidence\":45,\"copyright\":true,\"source_name\":\"user\"},\"poi_info\":{\"name_info\":{\"name\":{},\"alias_name\":[]},\"category\":{\"value\":\"\",\"code\":\"\"}},\"address_info\":{\"formatted_address\":{\"id\":\"Jalan Amd  Gang Hipli, RT.7/RW.6, Cengkareng, Kota Jakarta Barat, Dki Jakarta 11730, Indonesia\"},\"partial_formatted_address\":{\"id\":\"Jalan Amd  Gang Hipli, RT.7/RW.6\"},\"alias_formatted_address\":[],\"address_component\":{\"area_info\":{\"area_1\":{\"id\":{\"value\":\"6\",\"lang_code\":\"id\",\"tag\":\"rw\"}},\"area_3\":{\"id\":{\"value\":\"\",\"lang_code\":\"id\",\"tag\":\"block\"}},\"area_2\":{\"id\":{\"value\":\"7\",\"lang_code\":\"id\",\"tag\":\"rt\"}}},\"street_info\":{\"street_1\":{\"id\":{\"value\":\"Jalan Amd\",\"lang_code\":\"id\",\"street_number\":\"\",\"tag\":\"jalan\"}},\"street_2\":{\"id\":{\"value\":\"Gang Hipli\",\"lang_code\":\"id\",\"street_number\":\"\",\"tag\":\"gang\"}}},\"house_number\":\"\",\"others\":{\"formatted_address\":\"Jalan Amd  Gang Hipli, RT.7/RW.6, Cengkareng, Kota Jakarta Barat, Dki Jakarta 11730, Indonesia\",\"partial_formatted_address\":\"Jalan Amd  Gang Hipli, RT.7/RW.6\"}},\"raw_address\":[{\"value\":\"Jalan AMD RT7/RW6 (Gang Hipli) update10\",\"lang_code\":\"id\"}]},\"admin_info\":{\"zipcode\":[\"11730\"],\"admin_division\":{\"region\":\"ID\",\"admin_division_1\":{\"value\":\"Dki Jakarta\"},\"admin_division_2\":{\"value\":\"Kota Jakarta Barat\"},\"admin_division_3\":{\"value\":\"Cengkareng\"},\"admin_division_4\":{\"value\":\"\"},\"admin_division_5\":{\"value\":\"\"},\"admin_division_6\":{\"value\":\"\"},\"admin_division_7\":{\"value\":\"\"},\"admin_division_8\":{\"value\":\"\"}}},\"location_info\":{\"center\":{\"confidence\":45,\"lat\":-6.1482,\"lon\":106.729772}},\"debug_info\":{\"trace_id\":[\"d655667c-79b7-4fa3-b705-b3664cad70f7\"],\"health_check\":[],\"ctime\":1670311302,\"mtime\":1670322520,\"message_type\":[\"update_aggregate\"]}}";
        PPSchema ppSchema = GsonUtil.GsonToBean(json, PPSchema.class);
        String name = ppSchema.GetPoiName();

        Init.init("config.json", "");
        AggregateConfig config = Init.config;
        ElasticsearchClient es = ESUtil.getESClient(config.es_user, config.es_passwd, config.es_domain, config.es_port);
        String index = Recall.getIndex("id", config);
        RecallResult recalledESData = Recall.recallByPP(null, es, ppSchema, index, config.es_recall_size, TraceMsg.newAccessTraceMsg(), null);
        System.out.println(recalledESData.esDataList);
    }
}