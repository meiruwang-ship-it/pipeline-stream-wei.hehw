package com.shopee.map.fusion;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.DeleteRequest;
import co.elastic.clients.elasticsearch.core.DeleteResponse;
import co.elastic.clients.elasticsearch.core.GetResponse;
import co.elastic.clients.elasticsearch.core.IndexResponse;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import co.elastic.clients.transport.ElasticsearchTransport;
import co.elastic.clients.transport.rest_client.RestClientTransport;
import com.shopee.map.schema.IndexESSchema;
import com.shopee.map.schema.IndexSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.nio.client.HttpAsyncClientBuilder;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;
import org.junit.jupiter.api.Test;
import com.shopee.map.schema.*;  // 根据实际包路径调整

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.shopee.map.utils.CommonUtil.intToRoman;

public class ESUtil {

    private FusionConfig config;

    private static Map<String, String> region_index_mapping = new HashMap<>();

    private ElasticsearchClient client = null;
    private ElasticsearchTransport transport = null;

    public ESUtil(boolean is_test_env) {
        config = new FusionConfig(is_test_env);
        String es_host = config.getConfig("es_host");
        String es_port = config.getConfig("es_port");
        String es_username = config.getConfig("es_username");
        String es_password = config.getConfig("es_password");
        region_index_mapping.put(Region.ID, config.getConfig("id_es_index"));
        region_index_mapping.put(Region.TH, config.getConfig("th_es_index"));
        region_index_mapping.put(Region.VN, config.getConfig("vn_es_index"));
        region_index_mapping.put(Region.PH, config.getConfig("ph_es_index"));
        region_index_mapping.put(Region.MY, config.getConfig("my_es_index"));
        region_index_mapping.put(Region.BR,config.getConfig("br_es_index"));
        region_index_mapping.put(Region.TW,config.getConfig("tw_es_index"));
        region_index_mapping.put(Region.SG,config.getConfig("sg_es_index"));

        region_index_mapping.put(Region.PH_RISK,config.getConfig("ph_risk_es_index"));
        CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(AuthScope.ANY, new UsernamePasswordCredentials(es_username, es_password));
        RestClient restClient = RestClient.builder(new HttpHost(es_host, Integer.parseInt(es_port), "http"))
                .setHttpClientConfigCallback(new RestClientBuilder.HttpClientConfigCallback() {
                    @Override
                    public HttpAsyncClientBuilder customizeHttpClient(
                            HttpAsyncClientBuilder httpClientBuilder) {
                        return httpClientBuilder
                                .setDefaultCredentialsProvider(credentialsProvider);
                    }
                }).build();
        transport = new RestClientTransport(restClient, new JacksonJsonpMapper());
        client = new ElasticsearchClient(transport);
    }
    // 需要设置routing
    public void putIntoES(IndexSchema index, String region,IndexSchema oldIndex) throws IOException {
        if (oldIndex != null &&
                !index.getRouting().equals(oldIndex.getRouting())
        )
            deleteByIndex(oldIndex);
        String routing = index.getRouting();
        
        IndexESSchema esData = transToEs(index, region);
        esData.set_deleted(index.is_deleted());
        client.index(i -> i
                .index(region_index_mapping.get(region))
                .id(esData.getPlace_id())
                .routing(routing)
                .document(esData)
        );
    }

    public void putIntoESWithTrace(IndexSchema index, String region, TraceMsg traceMsg) throws IOException {
        traceMsg.addEvent("put_into_es_with_trace_start", GsonUtil.BeanToJson(index));
        String routing = index.getRouting();
        IndexESSchema esData = transToEs(index, region);
        esData.set_deleted(index.is_deleted());
        client.index(i -> i
                .index(region_index_mapping.get(region))
                .id(esData.getPlace_id())
                .routing(routing)
                .document(esData)
        );
        traceMsg.addEvent("put_into_es_with_trace_end",GsonUtil.BeanToJson(esData));
    }

    public IndexESSchema getById(String id, String routing) throws IOException {
        GetResponse<IndexESSchema> response = client.get(g -> g
                        .index(region_index_mapping.get("id"))
                        .routing(routing)
                        .id(id),
                IndexESSchema.class
        );
        return response.source();
    }

    public void deleteById(String id, String routing, String region) throws IOException {
        DeleteRequest deleteRequest = new DeleteRequest.Builder().index(region_index_mapping.get(region)).routing(routing).id(id).build();
        DeleteResponse delete = client.delete(deleteRequest);
        System.out.println(delete.result());
        return;

    }


    public IndexESSchema transToEs(IndexSchema index, String region) throws IOException {
        if (index == null)
            return null;
        if (Region.ID.equals(region)) {
            return idEsData(index);
        } else if (Region.TH.equals(region)) {
            return thEsData(index);
        } else if (Region.VN.equals(region)) {
            return vnEsData(index);
        } else if (Region.PH.equals(region) || Region.PH_RISK.equals(region)) {
            return phEsData(index);
        } else if (Region.MY.equals(region)){
            return myEsData(index);
        } else if (Region.BR.equals(region)){
            return brEsData(index);
        } else if (Region.TW.equals(region)){
            return twEsData(index);
        } else if (Region.SG.equals(region)){
            return sgEsData(index);
        } else{
            return null;
        }
    }

    private IndexESSchema twEsData(IndexSchema index) {
        String lang_code = "tw";
        IndexESSchema esData = new IndexESSchema();
        IndexESSchema.Address address = new IndexESSchema.Address();
        address.setAdmin_division_1(index.getAdmin1());
        address.setAdmin_division_2(index.getAdmin2());

        address.setFormatted_address(index.getFormattedAddress(lang_code));
        address.setPartial_formatted_address(index.getPartialFormattedAddress(lang_code));
        address.setNer_result_json(index.getExtra_info().get("ner_result_json"));

        Map<String, String> original = index.getExtra_info();
        Map<String, String> deepCopy = new HashMap<>();
        for (Map.Entry<String, String> entry : original.entrySet()) {
            if (!entry.getKey().equals("ner_result_json"))
                deepCopy.put(entry.getKey(), entry.getValue());
        }

        address.setExtra_info(GsonUtil.BeanToJson(deepCopy));
        esData.setAddress(address);

        IndexESSchema.Info info = new IndexESSchema.Info();
        info.setPlace_id(index.getIndex_id());
        esData.setPlace_id(index.getIndex_id());
        info.setSource(index.getCommon_info().getSource_name());
        info.setLocation_confidence(index.getCommon_info().getConfidence());
        info.setPlace_type(index.getPlace_type());
        esData.setInfo(info);
        IndexESSchema.Location location = new IndexESSchema.Location();
        location.setLat(index.getLocation_info().getCenter().getLat());
        location.setLon(index.getLocation_info().getCenter().getLon());

        esData.setLocation(location);

        return esData;
    }

    /**
     * 处理新加坡地址数据并转换为ES格式
     * @param index 索引数据对象
     * @return ES格式的数据对象
     */
    private IndexESSchema sgEsData(IndexSchema index) {
        String lang_code = "en";  // 新加坡主要使用英语
        IndexESSchema esData = new IndexESSchema();
        IndexESSchema.Address address = new IndexESSchema.Address();
        address.setAdmin_division_1(index.getAdmin1());
        address.setAdmin_division_2(index.getAdmin2());

        address.setFormatted_address(index.getFormattedAddress(lang_code));
        address.setPartial_formatted_address(index.getPartialFormattedAddress(lang_code));
        address.setNer_result_json(index.getExtra_info().get("ner_result_json"));
        Map<String, String> original = index.getExtra_info();
        Map<String, String> deepCopy = new HashMap<>();
        // 如果extra_info中不止有ner结果，则将剩余的extra_info转换为json字符串放入extra_info字段
        for (Map.Entry<String, String> entry : original.entrySet()) {
            if (!entry.getKey().equals("ner_result_json"))
                deepCopy.put(entry.getKey(), entry.getValue());
        }

        address.setExtra_info(GsonUtil.BeanToJson(deepCopy));
        esData.setAddress(address);

        IndexESSchema.Info info = new IndexESSchema.Info();
        info.setPlace_id(index.getIndex_id());
        esData.setPlace_id(index.getIndex_id());
        info.setSource(index.getCommon_info().getSource_name());
        info.setLocation_confidence(index.getCommon_info().getConfidence());
        info.setPlace_type(index.getPlace_type());
        esData.setInfo(info);
        IndexESSchema.Location location = new IndexESSchema.Location();
        location.setLat(index.getLocation_info().getCenter().getLat());
        location.setLon(index.getLocation_info().getCenter().getLon());

        esData.setLocation(location);

        return esData;
    }

    private IndexESSchema brEsData(IndexSchema index) {
        String lang_code = "pt";
        IndexESSchema esData = new IndexESSchema();
        IndexESSchema.Address address = new IndexESSchema.Address();
        address.setAdmin_division_1(index.getAdmin1());
        address.setAdmin_division_2(index.getAdmin2());
        address.setAdmin_division_3(index.getAdmin3());
        address.setPoi_name(index.getPoiName(lang_code));
        address.setStreet(index.getStreetValue("street_1",lang_code));
        address.setStreet_name(index.getStreetName("street_1",lang_code));
        address.setStreet_number(index.getStreetNumber("street_1",lang_code));
        address.setHouse_number(index.getHouseNumber());
        address.setFloor_number(index.getFloorNumber());
        address.setBuilding_number(index.getBuildingNumber());
        address.setZipcode(index.getZipcode());
        address.setFormatted_address(index.getFormattedAddress(lang_code));
        address.setPartial_formatted_address(index.getPartialFormattedAddress(lang_code));
        address.setNer_result_json(index.getExtra_info().get("ner_result_json"));

        Map<String, String> original = index.getExtra_info();
        Map<String, String> deepCopy = new HashMap<>();
        for (Map.Entry<String, String> entry : original.entrySet()) {
            if (!entry.getKey().equals("ner_result_json"))
                deepCopy.put(entry.getKey(), entry.getValue());
        }

        address.setExtra_info(GsonUtil.BeanToJson(deepCopy));
        esData.setAddress(address);

        IndexESSchema.Info info = new IndexESSchema.Info();
        info.setPlace_id(index.getIndex_id());
        esData.setPlace_id(index.getIndex_id());
        info.setSource(index.getCommon_info().getSource_name());
        info.setLocation_confidence(index.getCommon_info().getConfidence());
        info.setPlace_type(index.getPlace_type());
        esData.setInfo(info);
        IndexESSchema.Location location = new IndexESSchema.Location();
        location.setLat(index.getLocation_info().getCenter().getLat());
        location.setLon(index.getLocation_info().getCenter().getLon());

        esData.setLocation(location);

        return esData;
    }

    private IndexESSchema myEsData(IndexSchema index) {
        String lang_code = "ms";
        IndexESSchema esData = new IndexESSchema();
        IndexESSchema.Address address = new IndexESSchema.Address();
        esData.setPlace_id(index.getIndex_id());
        address.setAdmin_division_1(index.getAdmin1());
        address.setAdmin_division_2(index.getAdmin2());
        address.setAdmin_division_3(index.getAdmin3());
        address.setAdmin_division_4(index.getAdmin4());
        address.setAdmin_division_5(index.getAdmin5());
        //formatted_address
        address.setFormatted_address(index.getFormattedAddress(lang_code));
        address.setPartial_formatted_address(index.getPartialFormattedAddress(lang_code));

        address.setJalan(index.getStreetValue("street_1",lang_code));
        address.setJalan_name(index.getStreetName("street_1",lang_code));
        address.setJalan_number(index.getStreetNumber("street_1",lang_code));

        address.setLorong(index.getStreetValue("street_2",lang_code));
        address.setLorong_name(index.getStreetName("street_2",lang_code));
        address.setLorong_number(index.getStreetNumber("street_2",lang_code));

        address.setBlock(index.getArea("area_1",lang_code));

        address.setPoi_name(index.getPoiName(lang_code));

        address.setHouse_number(index.getHouseNumber());
        address.setFloor_number(index.getFloorNumber());
        address.setRoom_number(index.getRoomNumber());


        address.setZipcode(index.getZipcode());

        address.setNer_result_json(index.getExtra_info().get("ner_result_json"));

        Map<String, String> original = index.getExtra_info();
        Map<String, String> deepCopy = new HashMap<>();
        for (Map.Entry<String, String> entry : original.entrySet()) {
            if (!entry.getKey().equals("ner_result_json"))
                deepCopy.put(entry.getKey(), entry.getValue());
        }
        address.setExtra_info(GsonUtil.BeanToJson(deepCopy));
        address.setCountry("Malaysia");
        esData.setAddress(address);
        IndexESSchema.Info info = new IndexESSchema.Info();
        info.setPlace_id(index.getIndex_id());
        info.setSource(index.getCommon_info().getSource_name());
        info.setLocation_confidence(index.getCommon_info().getConfidence());
        info.setPlace_type(index.getPlace_type());
        esData.setInfo(info);
        IndexESSchema.Location location = new IndexESSchema.Location();
        location.setLat(index.getLocation_info().getCenter().getLat());
        location.setLon(index.getLocation_info().getCenter().getLon());
        esData.setLocation(location);
        return esData;
    }

    public void deleteByIndex(IndexSchema delIndex) throws IOException {
        String routing = delIndex.getRouting();
        String region = delIndex.getRegion();
        DeleteRequest deleteRequest = new DeleteRequest.Builder().index(region_index_mapping.get(region)).routing(routing).id(delIndex.getIndex_id()).build();
        DeleteResponse delete = client.delete(deleteRequest);
        return;

    }

    private IndexESSchema phEsData(IndexSchema index) {
        String lang_code = "ph";
        IndexESSchema esData = new IndexESSchema();
        IndexESSchema.Address address = new IndexESSchema.Address();
        esData.setPlace_id(index.getIndex_id());
        address.setAdmin_division_1(index.getAdmin1());
        address.setAdmin_division_2(index.getAdmin2());
        address.setAdmin_division_3(index.getAdmin3());
        address.setAdmin_division_4(index.getAdmin4());
        //formatted_address
        address.setPurok_sitio(index.getArea("area_2",lang_code));
        address.setSub_district(index.getArea("area_1",lang_code));
        address.setZone_phase(index.getArea("area_3",lang_code));
        address.setBlock(index.getArea("area_4",lang_code));
        address.setStreet(index.getStreetValue("street_1",lang_code));

        address.setPoi_name(index.getPoiName(lang_code));
        address.setBuilding_number(index.getHouseNumber());
        address.setFloor_number(index.getFloorNumber());
        address.setRoom_number(index.getRoomNumber());

        address.setFormatted_address(index.getFormattedAddress(lang_code));
        address.setPartial_formatted_address(index.getPartialFormattedAddress(lang_code));
        // address.setNer_result_json(index.getExtra_info().get("ner_result_json"));
        address.setCountry("Philippines");
        Map<String, String> original = index.getExtra_info();
        Map<String, String> deepCopy = new HashMap<>();
        for (Map.Entry<String, String> entry : original.entrySet()) {
            if (!entry.getKey().equals("ner_result_json"))
                deepCopy.put(entry.getKey(), entry.getValue());
        }
        address.setExtra_info(GsonUtil.BeanToJson(deepCopy));
        address.setNer_result_json(index.getExtra_info().getOrDefault("ner_result_json",""));
        esData.setAddress(address);
        IndexESSchema.Info info = new IndexESSchema.Info();
        info.setPlace_id(index.getIndex_id());
        info.setSource(index.getCommon_info().getSource_name());
        info.setLocation_confidence(index.getCommon_info().getConfidence());
        info.setPlace_type(index.getPlace_type());
        esData.setInfo(info);
        IndexESSchema.Location location = new IndexESSchema.Location();
        location.setLat(index.getLocation_info().getCenter().getLat());
        location.setLon(index.getLocation_info().getCenter().getLon());
        esData.setLocation(location);
        return esData;
    }

    private IndexESSchema vnEsData(IndexSchema index) {
        String lang_code = "vi";
        IndexESSchema esData = new IndexESSchema();
        IndexESSchema.Address address = new IndexESSchema.Address();
        esData.setPlace_id(index.getIndex_id());
        address.setAdmin_division_1(index.getAdmin1());
        address.setAdmin_division_2(index.getAdmin2());
        address.setAdmin_division_3(index.getAdmin3());
        //formatted_address
        address.setFormatted_address(index.getFormattedAddress(lang_code));
        address.setPartial_formatted_address(index.getPartialFormattedAddress(lang_code));

        address.setNeighborhood(index.getArea("area_1",lang_code));
        address.setGroup(index.getArea("area_2",lang_code));
        address.setLot(index.getArea("area_3",lang_code));
        address.setBlock(index.getArea("area_4",lang_code));
        address.setPoi_name(index.getPoiName(lang_code));


        address.setStreet(index.getStreetValue("street_1",lang_code));
        address.setStreet_name(index.getStreetName("street_1",lang_code));
        address.setStreet_number(index.getStreetNumber("street_1",lang_code));

        address.setAlley(index.getStreetValue("street_2",lang_code));

        address.setHouse_number(index.getHouseNumber());
        address.setBuilding_number(index.getBuildingNumber());
        address.setFloor_number(index.getFloorNumber());
        address.setRoom_number(index.getRoomNumber());

        Map<String, String> original = index.getExtra_info();
        Map<String, String> deepCopy = new HashMap<>();
        for (Map.Entry<String, String> entry : original.entrySet()) {
            if (!entry.getKey().equals("ner_result_json"))
                deepCopy.put(entry.getKey(), entry.getValue());
        }

        address.setExtra_info(GsonUtil.BeanToJson(deepCopy));
//        address.setExtra_info("{\"describe\":\"" + index.getExtra_info().getOrDefault("describe","") + "\"}");


        address.setNer_result_json(index.getExtra_info().get("ner_result_json"));
        address.setCountry("Vietnam");
        esData.setAddress(address);
        IndexESSchema.Info info = new IndexESSchema.Info();
        info.setPlace_id(index.getIndex_id());
        info.setSource(index.getCommon_info().getSource_name());
        info.setLocation_confidence(index.getCommon_info().getConfidence());
        info.setPlace_type(index.getPlace_type());
        esData.setInfo(info);
        IndexESSchema.Location location = new IndexESSchema.Location();
        location.setLat(index.getLocation_info().getCenter().getLat());
        location.setLon(index.getLocation_info().getCenter().getLon());
        esData.setLocation(location);
        return esData;
    }

    private IndexESSchema idEsData(IndexSchema index) {
        final String lang_code = "id";
        IndexESSchema esData = new IndexESSchema();
        esData.setPlace_id(index.getIndex_id());
        IndexESSchema.Address address = new IndexESSchema.Address();
        address.setAdmin(index.getAdmin1() + " " + index.getAdmin2() + " " + index.getAdmin3());
        address.setAdmin_division_1(index.getAdmin1());
        address.setAdmin_division_2(index.getAdmin2());
        address.setAdmin_division_3(index.getAdmin3());
        address.setAdmin_division_4(index.getAdmin4());
        address.setAdmin_division_5(index.getAdmin5());
        //formatted_address
        address.setFormatted_address(index.getFormattedAddress(lang_code));
        //partial_formatted_address
        address.setPartial_formatted_address(index.getPartialFormattedAddress(lang_code));
        //rw
        address.setRw(index.getArea("area_1", lang_code));
        //rt
        address.setRt(index.getArea("area_2", lang_code));
        //block
        address.setBlock(index.getArea("area_3", lang_code));
        //jalan_name
        address.setJalan_name(index.getStreetName("street_1", lang_code));
        //jalan_number
        address.setJalan_number(intToRoman(index.getStreetNumber("street_1", lang_code)));
        //gang_name
        address.setGang_name(index.getStreetName("street_2", lang_code));
        //gang_number
        address.setGang_number(intToRoman(index.getStreetNumber("street_2", lang_code)));
        Map<String, String> original = index.getExtra_info();
        Map<String, String> deepCopy = new HashMap<>();
        for (Map.Entry<String, String> entry : original.entrySet()) {
            if (!entry.getKey().equals("ner_result_json"))
                deepCopy.put(entry.getKey(), entry.getValue());
        }
        address.setExtra_info(GsonUtil.BeanToJson(deepCopy));
        address.setCountry("Indonesia");
        address.setPoi_name(index.getPoiName(lang_code));
        address.setZipcode(index.getZipcode());
        address.setHouse_number(index.getHouseNumber());
        esData.setAddress(address);

        IndexESSchema.Info info = new IndexESSchema.Info();
        info.setPlace_id(index.getIndex_id());
        info.setSource(index.getCommon_info().getSource_name());
        info.setLocation_confidence(index.getCommon_info().getConfidence());
        info.setPlace_type(index.getPlace_type());
        esData.setInfo(info);
        IndexESSchema.Location location = new IndexESSchema.Location();
        if (index.getLocation_info().getCenter() != null) {
            location.setLat(index.getLocation_info().getCenter().getLat());
            location.setLon(index.getLocation_info().getCenter().getLon());
        }
        esData.setLocation(location);
        return esData;
    }

    private IndexESSchema thEsData(IndexSchema index) {
        String lang_code = "th";
        IndexESSchema esData = new IndexESSchema();
        esData.setPlace_id(index.getIndex_id());
        IndexESSchema.Address address = new IndexESSchema.Address();
        address.setAdmin_division_1(index.getAdmin1());
        address.setAdmin_division_2(index.getAdmin2());
        address.setAdmin_division_3(index.getAdmin3());
        //formatted_address
        address.setFormatted_address(index.getFormattedAddress(lang_code));
        address.setPartial_formatted_address(index.getPartialFormattedAddress(lang_code));

        address.setRoad_name(index.getStreetName("street_1", lang_code));
        address.setRoad_number(index.getStreetNumber("street_1", lang_code));
        address.setSoi_name(index.getStreetName("street_2", lang_code));
        address.setSoi_number(index.getStreetNumber("street_2", lang_code));
        address.setYaek(index.getStreetValue("street_3", lang_code));
        address.setTrok(index.getStreetValue("street_4", lang_code));
        address.setVillage_name(index.getArea("area_1", lang_code));
        address.setVillage_number(index.getAreaNumber("area_1", lang_code));
        address.setNer_result_json(index.getExtra_info().get("ner_result_json"));
        Map<String, String> original = index.getExtra_info();
        Map<String, String> deepCopy = new HashMap<>();
        for (Map.Entry<String, String> entry : original.entrySet()) {
            if (!entry.getKey().equals("ner_result_json"))
                deepCopy.put(entry.getKey(), entry.getValue());
        }
        address.setExtra_info(GsonUtil.BeanToJson(deepCopy));
        address.setHouse_number(index.getHouseNumber());
        address.setBuilding_number(index.getBuildingNumber());
        address.setFloor_number(index.getFloorNumber());
        address.setRoom_number(index.getRoomNumber());
        address.setPoi_name(index.getPoiName(lang_code));

        address.setCountry("Thailand");
        esData.setAddress(address);

        IndexESSchema.Info info = new IndexESSchema.Info();
        info.setPlace_id(index.getIndex_id());
        info.setSource(index.getCommon_info().getSource_name());
        info.setLocation_confidence(index.getCommon_info().getConfidence());
        info.setPlace_type(index.getPlace_type());
        esData.setInfo(info);
        IndexESSchema.Location location = new IndexESSchema.Location();
        location.setLat(index.getLocation_info().getCenter().getLat());
        location.setLon(index.getLocation_info().getCenter().getLon());
        esData.setLocation(location);
        return esData;
    }

    public void close() {
        try {
            transport.close();
        } catch (IOException e) {
            e.printStackTrace();
        }
    }



}
