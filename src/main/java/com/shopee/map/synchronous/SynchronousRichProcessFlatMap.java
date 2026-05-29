package com.shopee.map.synchronous;

import com.shopee.map.fusion.HbaseUtil;
import com.shopee.map.schema.DistributionSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.SynIndexSchema;
import com.shopee.map.schema.SynPpSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.stream.Collectors;

/**
 * 同步模块核心算子：
 * - 输入：Kafka 中 Distribute 模块输出的 DistributionSchema 原始 JSON 字符串
 * - 处理：
 *   1）查询 ES 获取旧 routing，组装 SynIndexSchema，输出到 index 侧输出流；
 *   2）查询 HBase 获取相关 PP，再逐条查询 ES 获取旧 routing，组装 SynPpSchema，输出到 pp 侧输出流。
 * - 输出：主输出流暂不使用，通过 SynchronousConst 中定义的 OutputTag 输出 index/pp 侧流。
 */
public class SynchronousRichProcessFlatMap extends ProcessFunction<String, Object> {

    private static final Logger LOGGER = LoggerFactory.getLogger(SynchronousRichProcessFlatMap.class);

    private final SynchronousConfig synchronousConfig;
    private final boolean isTestEnv;

    // HBase 工具类，复用 Fusion 模块已封装的连接管理能力
    private transient HbaseUtil hbaseUtil;

    // 北京时区与日期格式化器（用于生成 grass_date）
    private static final ZoneId BEIJING_ZONE_ID = ZoneId.of("Asia/Shanghai");
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    public SynchronousRichProcessFlatMap(SynchronousConfig synchronousConfig, boolean isTestEnv) {
        this.synchronousConfig = synchronousConfig;
        this.isTestEnv = isTestEnv;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        // 初始化 HBase 客户端，复用 Fusion 模块中的 HbaseUtil（不修改该模块，仅调用）
        this.hbaseUtil = new HbaseUtil(synchronousConfig.getHbase_password(), isTestEnv);
        LOGGER.info("SynchronousRichProcessFlatMap open, isTestEnv={}", isTestEnv);
    }

    @Override
    public void close() throws Exception {
        super.close();
        // HBase 连接需要显式关闭，ES 客户端由底层连接池管理，可不强制关闭
        if (hbaseUtil != null) {
            try {
                hbaseUtil.close();
            } catch (Exception e) {
                LOGGER.warn("close hbaseUtil failed, ignore. msg={}", CommonUtil.getStackTrace(e));
            }
        }
    }

    // 为何使用Object作为输出类型？
    // 因为需要输出两个侧输出流，一个是SynIndexSchema，一个是SynPpSchema，所以需要使用Object作为输出类型
    // 兼容两种不同的输出类型
    @Override
    public void processElement(String value, Context ctx, Collector<Object> out) {
        // 为当前同步模块初始化 TraceMsg，方便链路排查
        TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_SYNCHRONOUS);
        traceMsg.raw_message = value;
        traceMsg.priority = SynchronousConst.LABEL;
        traceMsg.is_test_env = this.isTestEnv;

        DistributionSchema distribution;
        
        try {
            // 反序列化 Distribute 输出的 JSON（DistributionSchema）
            distribution = GsonUtil.GsonToBean(value, DistributionSchema.class);
        } catch (Exception e) {
            // 解析失败视为单条坏数据，写 trace 并跳过
            SynchronousConst.traceLog(traceMsg,
                    "parse_distribution_failed",
                    CommonUtil.getStackTrace(e),
                    SynchronousConst.JSON_PARSE_ERROR);
            LOGGER.error("parse DistributionSchema failed, rawMsg={}", value, e);
            return;
        }
        String indexId = safeString(distribution.getIndex_id());
        String source = safeString(distribution.getCommon_info().getSource_name());
        DistributionSchema.DebugInfo debugInfo = distribution.getDebug_info();
        DistributionSchema.AdminInfo adminInfo = distribution.getAdmin_info();
        DistributionSchema.CommonInfo commonInfo = distribution.getCommon_info();
        String region = adminInfo != null && adminInfo.getAdmin_division() != null
                ? safeString(adminInfo.getAdmin_division().getRegion())
                : "";

        // 获取traceId
        String traceId = null;
        if (debugInfo != null && debugInfo.getTrace_id() != null && !debugInfo.getTrace_id().isEmpty()) {
            // Gson 反序列化可能返回 ArrayList，不能强制转换为 LinkedList
            // 使用 List 接口的通用方法获取最后一个元素
            List<String> traceIdList = debugInfo.getTrace_id();
            traceId = traceIdList.get(traceIdList.size() - 1);
        }
        if (traceId == null) {
            traceId = indexId + "SynchronousRichProcessFlatMap_Mod";
        }
        // 获取version
        String version = null;
        if (commonInfo != null && commonInfo.getSource_version() != null && !commonInfo.getSource_version().isEmpty()) {
            version = commonInfo.getSource_version();
        } else {
            version = indexId + "SynchronousRichProcessFlatMap_Version";
        }
        traceMsg.trace_id = traceId;
        traceMsg.index_id = indexId;
        traceMsg.region = region;
        traceMsg.version = version;
        traceMsg.source = source;

        // ========== 根据 distributionstate 判断是删除还是更新 ==========
        DistributionSchema.DistributionState state = distribution.getDistributionstate();
        if (state == null) {
            // 如果 distributionstate 为空，默认视为 UPDATE
            state = DistributionSchema.DistributionState.UPDATE;
        }

        // ========== 1. Index 路径：根据状态构建 SynIndexSchema → 侧输出 ==========
        try {
            SynIndexSchema synIndex;
            // if (state == DistributionSchema.DistributionState.DELETE) {
            //    // DELETE 场景：构建最小化的 SynIndexSchema（只包含必要信息用于删除）
            //    synIndex = buildDeleteSynIndexFromDistribution(distribution, region, state);
            //} else {
            // UPDATE 场景：正常构建完整的 SynIndexSchema
            synIndex = buildSynIndexFromDistribution(distribution, region, traceMsg, state);
            //}
            SynchronousConst.traceIndexSuccess(traceMsg, 
                "syn_index_success", 
                GsonUtil.BeanToJson(synIndex));
            ctx.output(SynchronousConst.getIndexOutputTag(), synIndex);
        } catch (Exception e) {
            // Index 路径出现异常，记录 trace 并抛出 RuntimeException 交由 Flink 重启（系统性异常）
            SynchronousConst.traceLog(traceMsg,
                    "build_syn_index_failed",
                    CommonUtil.getStackTrace(e),
                    SynchronousConst.BUILD_SYN_ERROR);
            LOGGER.error("build SynIndexSchema failed, indexId={}, distributionState={}", indexId, state, e);
            throw new RuntimeException("build SynIndexSchema failed, indexId=" + indexId, e);
        }

        // ========== 2. PP 路径：根据状态构建 SynPpSchema 列表 → 侧输出 ==========
        try {
            List<SynPpSchema> synPpList;
            //if (state == DistributionSchema.DistributionState.DELETE) {
            //    // DELETE 场景：从 extra_info.pp_ids 提取所有 pp_id，构建最小化的 SynPpSchema（只包含必要信息用于删除）
            //    synPpList = buildDeleteSynPpListFromDistribution(distribution, region, state);
            //} else {
            // UPDATE 场景：正常构建完整的 SynPpSchema 列表
            synPpList = buildSynPpListFromDistribution(distribution, region, traceMsg, state);
            //}
            SynchronousConst.tracePpSuccess(traceMsg, 
                "syn_pp_list_success", 
                GsonUtil.BeanToJson(synPpList));
            for (SynPpSchema synPp : synPpList) {
                ctx.output(SynchronousConst.getPpOutputTag(), synPp);
            }
        } catch (Exception e) {
            // PP 路径异常：记录 trace 并抛出 RuntimeException，让任务根据重启策略处理
            SynchronousConst.traceLog(traceMsg,
                    "build_syn_pp_failed",
                    CommonUtil.getStackTrace(e),
                    SynchronousConst.BUILD_SYN_ERROR);
            LOGGER.error("build SynPpSchema list failed, indexId={}, distributionState={}", indexId, state, e);
            throw new RuntimeException("build SynPpSchema list failed, indexId=" + indexId, e);
        }
    }

    /**
     * DELETE 场景：构建最小化的 SynIndexSchema（只包含必要信息用于删除）
     */
    private SynIndexSchema buildDeleteSynIndexFromDistribution(DistributionSchema distribution,
                                                               String region,
                                                               DistributionSchema.DistributionState state) {
        SynIndexSchema synIndex = new SynIndexSchema();
        synIndex.setIndex_id(safeString(distribution.getIndex_id()));
        synIndex.setRegion(safeString(region));
        synIndex.setDistribution_state(state); // 标记为删除操作
        return synIndex;
    }

    /**
     * DELETE 场景：从 extra_info.pp_ids 提取所有 pp_id，构建最小化的 SynPpSchema 列表（只包含必要信息用于删除）
     */
    private List<SynPpSchema> buildDeleteSynPpListFromDistribution(DistributionSchema distribution,
                                                                   String region,
                                                                   DistributionSchema.DistributionState state) {
        Map<String, String> extraInfo = distribution.getExtra_info() != null
                ? distribution.getExtra_info() : new HashMap<>();
        String ppIdsRaw = extraInfo.getOrDefault("pp_ids", "");
        if (StringUtils.isBlank(ppIdsRaw)) {
            // 没有 pp_ids，直接返回空列表
            return Collections.emptyList();
        }

        // pp_ids 形如 "pp1_src1,pp2_src2"，取出所有唯一的 pp_id
        List<String> ppIdList = Arrays.stream(ppIdsRaw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(s -> {
                    String[] parts = s.split("_", 2);
                    return parts[0];
                })
                .filter(s -> !s.isEmpty())
                .distinct()
                .collect(Collectors.toList());

        if (ppIdList.isEmpty()) {
            return Collections.emptyList();
        }

        // 为每个 pp_id 构建最小化的 SynPpSchema（只包含必要信息用于删除）
        List<SynPpSchema> result = new ArrayList<>();
        for (String ppId : ppIdList) {
            SynPpSchema synPp = new SynPpSchema();
            synPp.setPp_id(ppId);
            synPp.setIndex_id(safeString(distribution.getIndex_id()));
            synPp.setRegion(safeString(region));
            synPp.setDistribution_state(state); // 标记为删除操作
            result.add(synPp);
        }
        return result;
    }

    /**
     * 从 DistributionSchema 构造 SynIndexSchema，包括：
     * - 按字段映射规则填充业务字段
     * - grassDate/jsonDetail/ppIds 特殊处理
     */
    private SynIndexSchema buildSynIndexFromDistribution(DistributionSchema distribution,
                                                         String region,
                                                         TraceMsg traceMsg,
                                                         DistributionSchema.DistributionState state) throws Exception {
        SynIndexSchema synIndex = new SynIndexSchema();

        String indexId = safeString(distribution.getIndex_id());
        synIndex.setIndex_id(indexId);
        synIndex.setRegion(safeString(region));

        // admin_division_1~4
        DistributionSchema.AdminInfo adminInfo = distribution.getAdmin_info();
        if (adminInfo != null && adminInfo.getAdmin_division() != null) {
            DistributionSchema.AdminInfo.AdminDivision ad = adminInfo.getAdmin_division();
            synIndex.setAdmin_division_1(safeString(ad.getAdmin_division_1().getValue()));
            synIndex.setAdmin_division_2(safeString(ad.getAdmin_division_2().getValue()));
            synIndex.setAdmin_division_3(safeString(ad.getAdmin_division_3().getValue()));
            synIndex.setAdmin_division_4(safeString(ad.getAdmin_division_4().getValue()));
        } else {
            synIndex.setAdmin_division_1("");
            synIndex.setAdmin_division_2("");
            synIndex.setAdmin_division_3("");
            synIndex.setAdmin_division_4("");
        }

        // completeness_type / raw_address / master* / pp_ids 等来自 extra_info
        Map<String, String> extraInfo = distribution.getExtra_info() != null
                ? distribution.getExtra_info() : new HashMap<>();
        synIndex.setCompleteness_type(extraInfo.getOrDefault("completeness_type", ""));

        // 处理 formatted_address / partial_formatted_address，按区域映射到 langCode
        String langCode = Region.getLangCode(region);
        if (langCode == null) {
            // region 未映射时，尝试直接用小写 region 作为 langCode
            langCode = region == null ? "" : Region.region_lang_code_mapping.get(region);
        }
        
        DistributionSchema.AddressInfo addrInfo = distribution.getAddress_info();
        if (addrInfo != null) {
            String fmt = addrInfo.getFormatted_address().get(langCode);
            String pfmt = addrInfo.getPartial_formatted_address().get(langCode);
            synIndex.setFormatted_address(fmt);
            synIndex.setPartial_formatted_address(pfmt);
            String raw = extraInfo.getOrDefault("raw_address", "");
            synIndex.setRaw_address(raw);
        } else {
            synIndex.setFormatted_address("");
            synIndex.setPartial_formatted_address("");
            synIndex.setRaw_address("");
        }

        // location
        SynIndexSchema.Location location = new SynIndexSchema.Location();
        DistributionSchema.LocationInfo locInfo = distribution.getLocation_info();
        if (locInfo != null && locInfo.getCenter() != null) {
            location.setLat((float) locInfo.getCenter().getLat());
            location.setLon((float) locInfo.getCenter().getLon());
            location.setLocation_confidence(locInfo.getCenter().getConfidence());
        } else {
            location.setLat(0F);
            location.setLon(0F);
            location.setLocation_confidence(0);
        }
        synIndex.setLocation(location);

        // master / ppIds / is_deleted / modification_time 等（同名字段 + 取不到置空）
        synIndex.setMaster_address_pp_source(extraInfo.getOrDefault("master_address_pp_source", ""));
        synIndex.setMaster_address_pp_id(extraInfo.getOrDefault("master_address_pp_id", ""));
        synIndex.setMaster_location_pp_id(extraInfo.getOrDefault("master_pp_id", ""));
        synIndex.setMaster_location_pp_source(extraInfo.getOrDefault("master_pp_source", ""));

        // pp_ids 按长度截断到 999 字符
        String ppIdsRaw = extraInfo.getOrDefault("pp_ids", "");
        String ppIdsLimited = ppIdsRaw;
        if (StringUtils.isNotEmpty(ppIdsRaw) && ppIdsRaw.length() > 1000) {
            ppIdsLimited = ppIdsRaw.substring(0, 999);
        }
        synIndex.setPp_ids(ppIdsLimited);

        // extra_info
        // 将pp_ids截断到999字符后，再放入extra_info
        extraInfo.put("pp_ids", ppIdsLimited);
        synIndex.setExtra_info(extraInfo);

        // pp_id_list，由pp_ids中每个pp_id在第一个下划线截取后组成，用逗号分隔，如若长于1000字符，则截断到999字符
        // 将ppIdsRaw字符串按逗号分割，得到每个pp_id，然后处理每一个pp_id，取第一个下划线前的内容，再去重、过滤空字符串，收集为List
        List<String> ppIdList = Arrays
                // 1. 按逗号分割ppIdsRaw，得到pp_id字符串数组
                .stream(ppIdsRaw.split(","))
                // 2. 去除每个pp_id的首尾空格
                .map(String::trim)
                // 3. 过滤掉空字符串
                .filter(s -> !s.isEmpty())
                // 4. 提取每个pp_id第一个下划线前的部分（如果没有下划线就是整个字符串）
                .map(s -> {
                    String[] parts = s.split("_", 2);
                    return parts[0];
                })
                // 5. 再次过滤，防止提取后为空字符串
                .filter(s -> !s.isEmpty())
                // 6. 去重，避免出现重复的pp_id
                .distinct()
                // 7. 收集到List中
                .collect(Collectors.toList());
        String ppIdListLimited = String.join(",", ppIdList);
        if (StringUtils.isNotEmpty(ppIdListLimited) && ppIdListLimited.length() > 1000) {
            ppIdListLimited = ppIdListLimited.substring(0, 999);
        }
        synIndex.setPp_id_list(ppIdListLimited);
        // is_deleted
        synIndex.setIs_deleted(distribution.is_deleted());
        
        // modification_time
        if (distribution.getDebug_info() != null) {
            synIndex.setModification_time(String.valueOf(distribution.getDebug_info().getMtime()));
        } else {
            synIndex.setModification_time("");
        }

        // grass_date：由业务时间戳（优先 debug.mtime，其次 processtime，兜底当前时间）按北京时间 yyyy-MM-dd 生成字符串
        long ts = 0L;
        if (distribution.getDebug_info() != null) {
            ts = distribution.getDebug_info().getMtime();
            if (ts <= 0 && distribution.getDebug_info().getCtime() > 0) {
                ts = distribution.getDebug_info().getCtime();
            }
        }
        if (ts <= 0 && distribution.getProcesstime() != null) {
            ts = distribution.getProcesstime();
        }
        if (ts <= 0) {
            // System.currentTimeMillis() 仅仅获取当前JVM机器本地的毫秒时间戳，这个操作很快，不是同步阻塞操作，也不会成为性能瓶颈。
            // 在分布式场景下，各台机器的本地时间可能稍有差异，但通常这种轻微误差对于 grass_date（日期级别）不是影响问题。
            ts = System.currentTimeMillis();
        }
        synIndex.setGrass_date(formatGrassDate(ts));

        // json_detail：按 Python 逻辑在 Java 重写
        synIndex.setJson_detail(buildJsonDetailFromDistribution(distribution, extraInfo));

        // distribution_state：设置分发状态
        synIndex.setDistribution_state(state);

        return synIndex;
    }

    /**
     * 根据 Distribution + extraInfo 构造 json_detail 字段，逻辑参考用户提供的 Python 代码。
     */
    // 这是一个注解，用于在编译时抑制关于未检查的类型转换的警告，常见于需要类型擦除的泛型操作，比如将Object强转为Map等，因为底层类型信息已被擦除。
    @SuppressWarnings("unchecked")
    private String buildJsonDetailFromDistribution(DistributionSchema distribution,
                                                   Map<String, String> extraInfo) {
        try {
            Map<String, Object> d = new HashMap<>();
            d.put("index_id", safeString(distribution.getIndex_id()));
            d.put("common_info", distribution.getCommon_info());
            d.put("poi_info", distribution.getPoi_info());
            d.put("address_info", distribution.getAddress_info());
            // 先将 admin_info 按原结构转成 Map，以便只删除空的 admin_division_x，而保留其他字段（如 zipcode）
            Map<String, Object> adminInfoMap = null;
            if (distribution.getAdmin_info() != null) {
                String adminInfoJson = GsonUtil.BeanToJson(distribution.getAdmin_info());
                adminInfoMap = GsonUtil.GsonToBean(adminInfoJson, Map.class);
            }
            if (adminInfoMap != null && adminInfoMap.containsKey("admin_division")) {
                Object adminDivisionObj = adminInfoMap.get("admin_division");
                if (adminDivisionObj instanceof Map) {
                    Map<String, Object> adminDivisionMap = (Map<String, Object>) adminDivisionObj;
                    // 遍历 admin_division_1~8，删除 value == "" 的键
                    String[] keys = new String[]{
                            "admin_division_1", "admin_division_2", "admin_division_3", "admin_division_4",
                            "admin_division_5", "admin_division_6", "admin_division_7", "admin_division_8"
                    };
                    for (String key : keys) {
                        Object vObj = adminDivisionMap.get(key);
                        if (vObj instanceof Map) {
                            Object valueField = ((Map<?, ?>) vObj).get("value");
                            if (valueField == null || "".equals(valueField.toString())) {
                                adminDivisionMap.remove(key);
                            }
                        }
                    }
                }
            }
            if (adminInfoMap != null) {
                d.put("admin_info", adminInfoMap);
            } else {
                d.put("admin_info", distribution.getAdmin_info());
            }

            // hot_num 目前流程无法获得，统一置为 -1（字符串）
            d.put("hot_num", "-1");

            // ner_result：从 extra_info.ner_result_json 反序列化，失败则置为空对象
            Map<String, Object> nerInfo = new HashMap<>();
            String nerJson = extraInfo.get("ner_result_json");
            if (StringUtils.isNotBlank(nerJson)) {
                try {
                    nerInfo = GsonUtil.GsonToBean(nerJson, Map.class);
                    if (nerInfo == null) {
                        nerInfo = new HashMap<>();
                    }
                } catch (Exception e) {
                    nerInfo = new HashMap<>();
                }
            }
            d.put("ner_result", nerInfo);

            return GsonUtil.BeanToJson(d);
        } catch (Exception e) {
            // 构造 json_detail 异常时，返回空字符串，不影响主流程
            LOGGER.warn("build json_detail failed, use empty. msg={}", CommonUtil.getStackTrace(e));
            return "";
        }
    }

    /**
     * PP 路径：
     * - 从 extra_info.pp_ids 中拆出所有 pp_id
     * - 通过 HBase 读取 PPSchema 列表
     * - 对每条 PP 构造 SynPpSchema
     */
    private List<SynPpSchema> buildSynPpListFromDistribution(DistributionSchema distribution,
                                                             String region,
                                                             TraceMsg traceMsg,
                                                             DistributionSchema.DistributionState state) throws Exception {
        Map<String, String> extraInfo = distribution.getExtra_info() != null
                ? distribution.getExtra_info() : new HashMap<>();
        String ppIdsRaw = extraInfo.getOrDefault("pp_ids", "");
        if (StringUtils.isBlank(ppIdsRaw)) {
            // 没有 pp_ids，直接返回空列表
            return Collections.emptyList();
        }

        // pp_ids 形如 "pp1_src1,pp2_src2"，取出所有唯一的 pp_id
        List<String> ppIdList = Arrays.stream(ppIdsRaw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(s -> {
                    String[] parts = s.split("_", 2);
                    return parts[0];
                })
                .filter(s -> !s.isEmpty())
                .distinct()
                .collect(Collectors.toList());

        if (ppIdList.isEmpty()) {
            return Collections.emptyList();
        }

        // 从 HBase 读取 PPSchema 列表
        List<PPSchema> ppSchemas = hbaseUtil.readListFromPPTable(ppIdList, region, traceMsg);
        if (ppSchemas == null) {
            ppSchemas = Collections.emptyList();
        }

        List<SynPpSchema> result = new ArrayList<>();
        for (PPSchema pp : ppSchemas) {
            if (pp == null) {
                continue;
            }
            try {
                SynPpSchema synPp = buildSingleSynPp(distribution, pp, region, traceMsg, state);
                result.add(synPp);
            } catch (Exception e) {
                // 单条 PP 构造异常：记录日志并跳过该 PP，不影响其他 PP
                SynchronousConst.traceLog(traceMsg,
                        "build_single_syn_pp_failed",
                        CommonUtil.getStackTrace(e),
                        SynchronousConst.BUILD_SYN_ERROR);
                LOGGER.error("build SynPpSchema failed, ppId={}", pp.getPp_id(), e);
            }
        }
        return result;
    }

    /**
     * 从 PPSchema + DistributionSchema 构造单个 SynPpSchema。
     */
    private SynPpSchema buildSingleSynPp(DistributionSchema distribution,
                                         PPSchema pp,
                                         String region,
                                         TraceMsg traceMsg,
                                         DistributionSchema.DistributionState state) throws Exception {
        SynPpSchema synPp = new SynPpSchema();

        synPp.setPp_id(safeString(pp.getPp_id()));
        synPp.setIndex_id(safeString(distribution.getIndex_id()));

        String ppRegion = safeString(pp.getRegion());
        if (ppRegion.isEmpty()) {
            ppRegion = region;
        }
        synPp.setRegion(safeString(ppRegion));

        // admin_division_1~4
        synPp.setAdmin_division_1(safeString(pp.getAdmin1()));
        synPp.setAdmin_division_2(safeString(pp.getAdmin2()));
        synPp.setAdmin_division_3(safeString(pp.getAdmin3()));
        synPp.setAdmin_division_4(safeString(pp.getAdmin4()));

        // is_deleted
        synPp.setIs_deleted(pp.is_deleted());

        // completeness_type
        synPp.setCompleteness_type(safeString(pp.getCompletenessType()));

        // 根据地区获取语言编码
        String langCode = Region.getLangCode(ppRegion);
        if (langCode == null) {
            langCode = ppRegion == null ? "" : ppRegion.toLowerCase(Locale.ROOT);
        }
        synPp.setFormatted_address(safeString(pp.getFormattedAddress(langCode)));
        synPp.setPartial_formatted_address(safeString(pp.getPartialFormattedAddress(langCode)));
        synPp.setRaw_address(safeString(pp.getRawAddress()));

        // original_xxx 以及 ods_id/health_check/ner_json 等统一从 extra_info 同名字段中读取
        Map<String, String> extraInfo = pp.getExtra_info() != null
                ? pp.getExtra_info() : new HashMap<>();
        synPp.setExtra_info(extraInfo);
        synPp.setOriginal_raw_address(extraInfo.getOrDefault("original_raw_address", ""));
        synPp.setOriginal_ad1(extraInfo.getOrDefault("original_ad1", ""));
        synPp.setOriginal_ad2(extraInfo.getOrDefault("original_ad2", ""));
        synPp.setOriginal_ad3(extraInfo.getOrDefault("original_ad3", ""));
        synPp.setOriginal_ad4(extraInfo.getOrDefault("original_ad4", ""));
        synPp.setOds_id(extraInfo.getOrDefault("ods_id", ""));

        // health_check：debug_info.health_check 列表拼接
        String healthCheck = "";
        if (pp.getDebug_info() != null && pp.getDebug_info().getHealth_check() != null 
        && !pp.getDebug_info().getHealth_check().isEmpty()) {
            healthCheck = String.join(",", pp.getDebug_info().getHealth_check());
        }
        synPp.setHealth_check(healthCheck);

        synPp.setNer_json(extraInfo.getOrDefault("ner_result_json", ""));

        synPp.setPlace_type(String.valueOf(pp.GetPlaceType()));

        // location
        SynPpSchema.Location location = new SynPpSchema.Location();
        if (pp.getLocation_info() != null && pp.getLocation_info().getCenter() != null) {
            location.setLat((float) pp.getLocation_info().getCenter().getLat());
            location.setLon((float) pp.getLocation_info().getCenter().getLon());
            location.setLocation_confidence(pp.getLocation_info().getCenter().getConfidence());
        } else {
            location.setLat(0F);
            location.setLon(0F);
            location.setLocation_confidence(0);
        }
        synPp.setLocation(location);

        // grass_date：优先使用 PP 的 debug.mtime，其次 ctime，兜底当前时间，按北京时间 yyyy-MM-dd 格式化
        long ts = 0L;
        if (pp.getDebug_info() != null) {
            ts = pp.getDebug_info().getMtime();
            if (ts <= 0 && pp.getDebug_info().getCtime() > 0) {
                ts = pp.getDebug_info().getCtime();
            }
        }
        if (ts <= 0) {
            ts = System.currentTimeMillis();
        }
        synPp.setGrass_date(formatGrassDate(ts));

        // modification_time：直接使用 debug.mtime
        if (pp.getDebug_info() != null) {
            synPp.setModification_time(String.valueOf(pp.getDebug_info().getMtime()));
        } else {
            synPp.setModification_time("");
        }

        // source
        if (pp.getCommon_info() != null) {
            synPp.setSource(safeString(pp.getCommon_info().getSource_name()));
        } else {
            synPp.setSource("");
        }

        // distribution_state：设置分发状态
        synPp.setDistribution_state(state);

        return synPp;
    }

    /**
     * 将时间戳（毫秒）转换为北京时间 yyyy-MM-dd 字符串，用于 grass_date。
     */
    private String formatGrassDate(long tsMillis) {
        try {
            ZonedDateTime zdt = Instant.ofEpochMilli(tsMillis).atZone(BEIJING_ZONE_ID);
            return DATE_FORMATTER.format(zdt);
        } catch (Exception e) {
            // 理论上不会异常，兜底返回空字符串
            return "";
        }
    }

    /**
     * 工具方法：null 安全地返回字符串，null → ""
     */
    private String safeString(String s) {
        return s == null ? "" : s;
    }
}


