package com.shopee.map.utils;

import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import okhttp3.*;

import java.time.Instant;
import java.util.*;

//search
class SearchRequestBody {
    public String dbName = MilvusUtil.DB_NAME;
    public String collectionName;
    public List<List<Float>> data = new ArrayList<>();
    public String annsField;
    public int limit;
    public List<String> outputFields;
//    public Map<String, String> searchParams = new HashMap<>();
//    public int consistencyLevel;
//    public String filter;


    public SearchRequestBody(String collectionName, List<Float> vec, int limit, String partitionValue) {
        this.dbName = MilvusUtil.DB_NAME;
        this.collectionName = collectionName;
        this.data = new ArrayList<>();
        this.annsField = "vector";
        this.limit = limit;
        this.outputFields = new ArrayList<String>() {{
            add("id");
//            add("vector");
//            add("admin_partition");
        }};

        this.data.add(vec);
//        this.searchParams.put("metric_type", "COSINE");
//        this.consistencyLevel = 3;
//        this.filter = "admin_partition == '" + partitionValue +  "'";
    }
}

class SearchOutput {
    public int code;
    public String message;
    public List<SearchOutputData> data;
}

class SearchOutputData {
    public String id;
    public List<Float> vector;
    public String poi_json;
}


// upsert
class UpsertRequestData {
    public String id;
    public List<Float> vector;
    public String poiJson;

    public UpsertRequestData(String id, List<Float> vec, String poiJson) {
        this.id = id;
        this.vector = vec;
        this.poiJson = poiJson;
    }
}

class UpsertRequestBody {
    public List<UpsertRequestData> data;
    public String collectionName;
    public String dbName;

    public UpsertRequestBody(String collection, List<UpsertRequestData> data) {
        this.collectionName = collection;
        this.data = data;
        this.dbName = MilvusUtil.DB_NAME;
    }
}

class UpsertOutput {
    int code;
    UpsertOutputData host;
}

class UpsertOutputData {
    int upsertCount ;
    List<Integer> upsertIds;
}

// delete
class DeleteRequestBody {
    public String collectionName;
    public String filter;
    public String dbName;

    public DeleteRequestBody(String collectionName, String f) {
        this.collectionName = collectionName;
        this.filter = f;
        this.dbName = MilvusUtil.DB_NAME;
    }
}

class DeleteOutput {
    int code;
    String  data;
}


// 调用aip服务，获取vector
public class MilvusUtil {

    public final static String DB_NAME = "map_poi";
    public final static int LIMIT = 30;
    public final static String AUTHORIZATION = "Bearer map_poi:1qYevsICJePB";



    private static final OkHttpClient client = new OkHttpClient().newBuilder().build();
//    private static final String uri = "http://10.167.167.234:19530";
//    private static final String uri = "http://nonlive-milvus.data-infra.shopee.io:80";
    private static final String uri = "http://milvus-map-poi.data-infra.shopee.io:19530"; // live env
//    private static final String uri = "http://10.180.129.163:19530"; // test env 2

    private static final String upsertUrl = uri + "/v2/vectordb/entities/upsert";
    private static final String searchUrl = uri + "/v2/vectordb/entities/search";
    private static final String deleteUrl = uri + "/v2/vectordb/entities/delete";
    private static final String idCollection = "map_pipeline_id";
    private static final String thCollection = "map_pipeline_th";
    private static final String vnCollection = "map_pipeline_vn";
    private static final String phCollection = "map_pipeline_ph";
    private static final String myCollection = "map_pipeline_my";
    private static final int MaxRetryTimes = 3;



    private static final Map<String,String> vectorCollectionMap = new HashMap<>();
    private static final Map<String,String> vectorCollectionMapTest = new HashMap<>();
    static {
        vectorCollectionMap.put(Region.TH, thCollection);
        vectorCollectionMap.put(Region.VN, vnCollection);
        vectorCollectionMap.put(Region.PH, phCollection);
        vectorCollectionMap.put(Region.MY, myCollection);
        vectorCollectionMap.put(Region.ID, idCollection);

        vectorCollectionMapTest.put(Region.ID, "map_pipeline_id_test");
        vectorCollectionMapTest.put(Region.VN, "map_pipeline_vn_0605");
        vectorCollectionMapTest.put(Region.MY, "map_pipeline_my_test");
        vectorCollectionMapTest.put(Region.TH, "map_pipeline_th_test");
        vectorCollectionMapTest.put(Region.PH, "map_pipeline_ph_test");
    }

    private static final MediaType mediaType = MediaType.parse("text/plain");

    public static String getCollectionName(String region, boolean isTestEnv) {
        if (isTestEnv) {
            return vectorCollectionMapTest.getOrDefault(region.toUpperCase(), "");
        } else {
            return vectorCollectionMap.getOrDefault(region.toUpperCase(), "");
        }
    }

    public static HashMap<String, String> search(String region, List<Float> vector, String partitionValue, TraceMsg traceMsg, boolean isTestEnv) {
        HashMap<String, String> recalledPoi = new HashMap<>();
        String collectionName = getCollectionName(region, isTestEnv);
        SearchRequestBody searchRequestBody= new SearchRequestBody(collectionName, vector, MilvusUtil.LIMIT, partitionValue);
        String data = GsonUtil.BeanToJson(searchRequestBody);
        RequestBody body = RequestBody.create(mediaType, data);
        Request request = new Request.Builder()
                .url(searchUrl)
                .method("POST", body)
                .addHeader("Authorization", MilvusUtil.AUTHORIZATION)
                .addHeader("Content-Type", "application/json")
                .build();
        traceMsg.addEvent("milvus_search_request", request.toString());
        traceMsg.addEvent("milvus_search_body_data", data);
        Response response = null;
        int requestTimes = 0;
        while(true) {
            try {
                requestTimes++;
                if (requestTimes >= MaxRetryTimes) {
                    traceMsg.addEvent("milvus_failed_after_retry_enough", "" + requestTimes);
                    return recalledPoi;
                }
                if (requestTimes > 0) {
                    Thread.sleep(200);
                }

                long startTime = Instant.now().toEpochMilli();
                response = client.newCall(request).execute();
                long endTime = Instant.now().toEpochMilli();
                traceMsg.recall_es_time = endTime - startTime;
                traceMsg.addEvent("milvus_search_api_call_millisecond", "" + (endTime - startTime));

                traceMsg.addEvent("milvus_search_response", response.toString());
                String bodyS = response.body().string();
                traceMsg.addEvent("milvus_search_response_body", bodyS);
                SearchOutput searchOutput = GsonUtil.GsonToBean(bodyS, SearchOutput.class);
//                if (searchOutput.code != 0) {
                if (searchOutput.data.size()==0) {
                    traceMsg.addEvent("milvus_search_failed", "");
                    continue;
                } else {
                    traceMsg.addEvent("milvus_search_succeed_done", "");
                    for (SearchOutputData d: searchOutput.data) {
                        recalledPoi.put(d.id, d.id);
                    }
                    return recalledPoi;
                }
            } catch (Exception e) {
                traceMsg.addEvent("milvus_search_exception", CommonUtil.getStackTrace(e));
            }
        }

    }


    public static boolean upsert(String region, String id, List<Float> vector, String indexJson, TraceMsg traceMsg, boolean isTestEnv)  {
        UpsertRequestData upsertRequestData = new UpsertRequestData(id, vector, indexJson);
        List<UpsertRequestData> dataList = new ArrayList<>();
        dataList.add(upsertRequestData);
        String collectionName = getCollectionName(region, isTestEnv);
        UpsertRequestBody upsertRequestBody = new UpsertRequestBody(collectionName, dataList);
        String data = GsonUtil.BeanToJson(upsertRequestBody);
        RequestBody body = RequestBody.create(mediaType, data);
        Request request = new Request.Builder()
                .url(upsertUrl)
                .method("POST", body)
                .addHeader("Authorization", MilvusUtil.AUTHORIZATION)
                .addHeader("Content-Type", "application/json")
                .build();
        traceMsg.addEvent("milvus_upsert_request", request.toString());
        traceMsg.addEvent("milvus_upsert_body_data", data);
        Response response = null;
        int requestTimes = 0;
        while(true){
            try {
                requestTimes++;
                if (requestTimes >= MaxRetryTimes) {
                    traceMsg.addEvent("milvus_upsert_failed_after_retry_enough", "" + requestTimes);
                    return false;
                }
                if (requestTimes > 0){
                    Thread.sleep(200);
                }
                response = client.newCall(request).execute();
                traceMsg.addEvent("milvus_upsert_response", response.toString());
                if (response.code() != 200){
                    traceMsg.addEvent("milvus_upsert_failed", "");
                    continue;
                } else {
                    traceMsg.addEvent("milvus_upsert_response_body", response.body().toString());
                    traceMsg.addEvent("milvus_upsert_succeed_done", "");
                    return true;
                }
            }catch (Exception e){
                traceMsg.addEvent("milvus_upsert_exception", CommonUtil.getStackTrace(e));
                if (requestTimes >= MaxRetryTimes) {
                    traceMsg.addEvent("milvus_upsert_failed_after_retry_enough", "" + requestTimes);
                    return false;
                }
            }
        }
    }

    public static boolean delete(String region, String id, TraceMsg traceMsg, boolean isTestEnv)  {
        String filter = "id in ['" + id + "']";
        String collectionName = getCollectionName(region, isTestEnv);
        DeleteRequestBody deleteRequestBody = new DeleteRequestBody(collectionName, filter);
        String data = GsonUtil.BeanToJson(deleteRequestBody);
        RequestBody body = RequestBody.create(mediaType, data);
        Request request = new Request.Builder()
                .url(deleteUrl)
                .method("POST", body)
                .addHeader("Authorization", MilvusUtil.AUTHORIZATION)
                .addHeader("Content-Type", "application/json")
                .build();
        traceMsg.addEvent("milvus_delete_request", request.toString());
        traceMsg.addEvent("milvus_delete_body_data", data);
        Response response = null;
        int requestTimes = 0;
        while(true){
            try {
                requestTimes++;
                if (requestTimes >= MaxRetryTimes) {
                    traceMsg.addEvent("milvus_delete_failed_after_retry_enough", "" + requestTimes);
                    return false;
                }
                if (requestTimes > 0){
                    Thread.sleep(200);
                }
                response = client.newCall(request).execute();
                if (response.code() != 200){
                    traceMsg.addEvent("milvus_delete_failed", "");
                    continue;
                } else {
                    traceMsg.addEvent("milvus_delete_succeed_done", response.body().string());
                    return true;
                }
            }catch (Exception e){
                traceMsg.addEvent("milvus_delete_exception", CommonUtil.getStackTrace(e));
            }
        }
    }
}
