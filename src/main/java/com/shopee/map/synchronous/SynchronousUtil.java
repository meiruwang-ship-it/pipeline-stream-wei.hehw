package com.shopee.map.synchronous;

import com.shopee.map.schema.DistributionSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import com.shopee.map.schema.SynchronousSchema;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.http.HttpHost;
import org.apache.http.impl.nio.client.HttpAsyncClientBuilder;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.streaming.connectors.elasticsearch7.ElasticsearchSink;
import org.apache.flink.streaming.connectors.elasticsearch.RequestIndexer;
import org.apache.flink.streaming.connectors.elasticsearch.ElasticsearchSinkFunction;
import org.elasticsearch.client.Requests;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.client.RestClientBuilder;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.http.client.config.RequestConfig;
import java.util.Properties;
import java.util.List;
import java.util.ArrayList;
import java.util.Map;
import java.io.IOException;


public class SynchronousUtil {
    // ========== 静态常量：复用ObjectMapper（避免重复创建） ==========
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    public static KafkaSource<String> getKfkSource(SynchronousConfig synchronousConfig) {
        // 配置kafka连接信息
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", 
        synchronousConfig.getKafka_need_update_to_es_bootstrap_servers());
        properties.setProperty("security.protocol", 
        synchronousConfig.getKafka_security_protocol());
        properties.setProperty("sasl.mechanism", 
        synchronousConfig.getKafka_sasl_mechanism());
        properties.setProperty("sasl.jaas.config", 
        synchronousConfig.getKafka_sasl_jaas_config());
        String topic = synchronousConfig.getKafka_need_update_to_es_topic();
        String cg = synchronousConfig.getKafka_need_update_to_es_cg();
        String label = SynchronousConst.LABEL;
        // 这里用的是 Flink 官方的 KafkaSource（org.apache.flink.connector.kafka.source.KafkaSource），
        // 可以直接集成到 Flink DataStream API 里
        // 创建Flink官方的KafkaSource，泛型为Tuple2<String, String>
        return KafkaSource.<String>builder()
                // 指定从最新的offset开始消费数据
                .setStartingOffsets(OffsetsInitializer.latest())
                // 设置Kafka topic
                .setTopics(topic)
                // 自定义反序列化器，将ConsumerRecord反序列化为String
                .setDeserializer(new KafkaRecordDeserializationSchema<String>() {
                    @Override
                    public void deserialize(ConsumerRecord<byte[], byte[]> consumerRecord, Collector<String> collector) throws IOException {
                        // 初始化trace，用于后续日志和调试
                        TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_SYNCHRONOUS);
                        traceMsg.priority = label;
                        // 读取分发信息
                        String indexId = new String(consumerRecord.key());
                        String rawMsg = new String(consumerRecord.value());
                        // 打印原始消息到日志
                        traceMsg.addEvent("indexId","indexId:" + indexId);
                        traceMsg.addEvent("raw msg","raw msg:" + rawMsg);
                        Synchronous.LOGGER.info("indexId:" + indexId + "," + "rawMsg:" + rawMsg);
                        try {
                            DistributionSchema needUpdate = GsonUtil.GsonToBean(rawMsg, DistributionSchema.class);
                            DistributionSchema.DebugInfo debugInfo = needUpdate.getDebug_info();
                            String traceId = null;
                            // 第一步：判空debugInfo和trace_id，避免NullPointerException
                            if (debugInfo != null && debugInfo.getTrace_id() != null && !debugInfo.getTrace_id().isEmpty()) {
                                // Gson 反序列化可能返回 ArrayList，不能强制转换为 LinkedList
                                // 使用 List 接口的通用方法获取最后一个元素
                                List<String> traceIdList = debugInfo.getTrace_id();
                                traceId = traceIdList.get(traceIdList.size() - 1);
                            }
                            // 兜底：traceId为空时的处理（可选）
                            if (traceId == null) {
                                traceId = indexId + "SynchronousUtil_Mod";
                                Synchronous.LOGGER.warn("trace_id为空或debugInfo为null");
                            }
                            String region = needUpdate.getAdmin_info().getAdmin_division().getRegion();
                            String version = needUpdate.getDebug_info().getVersion();
                            String source = needUpdate.getCommon_info().getSource_name();
                            traceMsg.trace_id = traceId;
                            traceMsg.region = region;
                            traceMsg.version = version;
                            traceMsg.source = source;
                            traceMsg.addEvent("data init success","needUpdate:"+GsonUtil.BeanToJson(needUpdate));
                            collector.collect(rawMsg);
                        }
                        catch (Exception e){
                            SynchronousConst.traceLog(traceMsg,"data init failed", CommonUtil.getStackTrace(e),SynchronousConst.READ_KAFKA_MESSAGE_ERROR);
                            Synchronous.LOGGER.error("data init failed, stacktrace:"+CommonUtil.getStackTrace(e));
                        }
                    }
                    @Override
                    public TypeInformation<String> getProducedType() {
                        return TypeInformation.of(new TypeHint<String>() {});
                    }
                })
                .setGroupId(cg)
                .setProperties(properties)
                .build();
    }
    /**
    * 核心能力：
    * 1. 泛型约束：仅接收实现SynchronousSchema接口的POJO（Index/PpData）
    * 2. 核心逻辑：对比新旧routing → 变更则删旧文档 → 写入新文档
    * 3. 保留原有批量配置、ES认证、动态索引名逻辑
    *
    * @param synchronousConfig ES配置
    * @param <T> 写入ES的POJO类型（实现SynchronousSchema接口）
    * @return ElasticsearchSink<T>
    */
   public static <T extends SynchronousSchema<T>> ElasticsearchSink<T> getEsSink(SynchronousConfig synchronousConfig) {
    // ========== 配置ES连接信息（复用原有逻辑） ==========
    List<HttpHost> httpHosts = new ArrayList<>();
    httpHosts.add(new HttpHost(
            synchronousConfig.getEs_host(),
            synchronousConfig.getEs_port(),
            "http"
    ));

    // ========== 创建ElasticsearchSink.Builder（核心逻辑重写） ==========
    ElasticsearchSink.Builder<T> esSinkBuilder = new ElasticsearchSink.Builder<>(
            httpHosts,
            new ElasticsearchSinkFunction<T>() {
                @Override
                public void process(T element, RuntimeContext ctx, RequestIndexer indexer) {
                    try {
                        // ========== 从接口获取核心字段（泛型解耦） ==========
                        String docId = element.getUniqueId();          // 文档唯一ID（Index=poiId，Pp=ppId）
                        String indexName = element.getIndexName();// 根据地区获取索引名
                        DistributionSchema.DistributionState distributionState = element.getDistributionState(); // 获取分发状态
                        if (docId == null || indexName == null) {
                            String errorMsg = String.format("核心字段缺失：docId=%s, indexName=%s",
                                    docId, indexName);
                            throw new IllegalArgumentException(errorMsg);
                        }
                        // 暂时关闭Delete功能，全部通过Update进行，需要删除的数据将Is_deleted设置为true
                        // ========== 根据 distributionState 判断是删除还是写入 ==========
                        //if (distributionState == DistributionSchema.DistributionState.DELETE) {
                        //    // DELETE 场景：发送 DeleteRequest
                        //    DeleteRequest deleteRequest = Requests.deleteRequest(indexName)
                        //            .id(docId);          // 文档ID
                        //    indexer.add(deleteRequest);
                        //} else {
                            // UPDATE 场景：发送 IndexRequest（直接覆盖写入，适用于无routing策略的索引）
                            // ES 的 IndexRequest 在指定相同 _id 时会自动覆盖旧文档，无需先删除
                            // 使用 Map 方式更可靠，兼容 Elasticsearch 7.x 的 API
                            // 使用 TypeReference 避免 unchecked warning，同时保证类型安全
                            // 参考https://flink.idata.shopeemobile.com/docs/en/Chapter6/ElasticsearchConnector/
                        Map<String, Object> sourceMap = OBJECT_MAPPER.convertValue(
                            element, 
                            new TypeReference<Map<String, Object>>() {}
                        );
                            
                        // ========== 移除业务字段（这些字段不应写入 ES）==========
                        // convertValue 可能会通过接口方法生成这些字段，需要手动移除
                        sourceMap.remove("uniqueId");           // 接口方法 getUniqueId() 生成的字段
                        sourceMap.remove("indexName");          // 接口方法 getIndexName() 生成的字段
                        sourceMap.remove("distributionState");   // 接口方法 getDistributionState() 生成的字段
                            
                        // ========== 特殊处理：extra_info 字段需要序列化为 JSON 字符串 ==========
                        // ES mapping 中 extra_info 是 text 类型，不能直接存储 Map 对象
                        // 参考 fusion 模块的处理方式，将 extra_info Map 序列化为 JSON 字符串
                        Object extraInfoObj = sourceMap.get("extra_info");
                        if (extraInfoObj instanceof Map) {
                            @SuppressWarnings("unchecked")
                            Map<String, String> extraInfoMap = (Map<String, String>) extraInfoObj;
                            String extraInfoJson = GsonUtil.BeanToJson(extraInfoMap);
                            sourceMap.put("extra_info", extraInfoJson);
                        }
                        IndexRequest indexRequest = Requests.indexRequest(indexName)
                        .id(docId)          // 指定文档ID（避免ES自动生成）
                        .source(sourceMap);   // 使用 Map 方式，ES 会自动序列化为 JSON
                        indexer.add(indexRequest);
                        //}

                    } catch (Exception e) {
                        // 通用异常：兜底捕获，避免任务崩溃
                        String docId = element.getUniqueId() == null ? "未知" : element.getUniqueId();
                        String errorMsg = String.format("ES写入失败，docId=%s", docId);
                        throw new RuntimeException(errorMsg, e);
                    }
                }
            }
    );

    // ========== 批量配置 ==========
    esSinkBuilder.setBulkFlushMaxActions(synchronousConfig.getBulk_flush_max_actions()); // 批量最大操作数
    esSinkBuilder.setBulkFlushInterval(synchronousConfig.getBulk_flush_interval());       // 批量刷新间隔（毫秒）
    esSinkBuilder.setBulkFlushMaxSizeMb(synchronousConfig.getBulk_flush_max_size_mb());   // 批量最大大小（MB）

    // ========== ES认证 ==========
    if (synchronousConfig.getEs_username() != null && !synchronousConfig.getEs_username().isEmpty()
            && synchronousConfig.getEs_password() != null && !synchronousConfig.getEs_password().isEmpty()) {
        esSinkBuilder.setRestClientFactory((RestClientBuilder builder) -> {
            CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
            credentialsProvider.setCredentials(
                    AuthScope.ANY,
                    new UsernamePasswordCredentials(
                            synchronousConfig.getEs_username(),
                            synchronousConfig.getEs_password()
                    )
            );
            builder.setHttpClientConfigCallback(new RestClientBuilder.HttpClientConfigCallback() {
                @Override
                public HttpAsyncClientBuilder customizeHttpClient(HttpAsyncClientBuilder httpClientBuilder) {
                    // 构建超时配置
                    RequestConfig requestConfig = RequestConfig.custom()
                            .setConnectTimeout(10000)        // 连接建立超时10秒
                            .setSocketTimeout(60000)         // 数据读写超时60秒
                            .setConnectionRequestTimeout(5000)// 连接池获取超时5秒
                            .build();
    
                    // 配置并返回builder
                    return httpClientBuilder
                            .setDefaultCredentialsProvider(credentialsProvider)
                            .setMaxConnTotal(100)
                            .setMaxConnPerRoute(20)
                            .setDefaultRequestConfig(requestConfig);
                }
            });
        });
    }

    // ========== 返回构建好的Sink ==========
    return esSinkBuilder.build();
}
}
