package com.shopee.map.fusion;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.shopee.map.control.ControlMessage;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.RgcUtil.RgcInput;
import com.shopee.map.standardization.UnivasalOperator.GenerateFmt;
import com.shopee.map.utils.*;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import scala.Int;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Array;
import java.lang.reflect.Type;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.shopee.map.filter.filterUtils.isNotNull;
import static com.shopee.map.schema.Region.region_lang_code_mapping;
import static com.shopee.map.schema.TraceMsg.InitTrace;
import static com.shopee.map.schema.TraceMsg.MODULE_FUSION;
import static com.shopee.map.standardization.RgcUtil.*;


public class FusionRichMapFunction extends RichFlatMapFunction<Tuple2<ControlMessage,String>, Tuple4<Boolean,ControlMessage,String,Boolean>> {
    private static DynamicConfig priority = S3Util.getDynamicConfig();
    private HbaseUtil hbase;
    private Timer timer;
    
    private FusionConfig fusionConfig;
    private long period = 60000L;
    // 定义各种报错类型
    private static final String DEL_MERGED_INDEX_ERROR = "DEL_MERGED_INDEX_ERROR";
    private static final String READ_OLD_INDEX_ERROR = "READ_OLD_INDEX_ERROR";
    private static final String FIND_NO_PP_ERROR = "FIND_NO_PP_ERROR";
    private static final String NOT_FIND_SOME_PP = "NOT_FIND_SOME_PP";
    private static final String READ_PP_IO_ERROR = "READ_PP_IO_ERROR";
    private static final String WRITE_TO_INDEX_OR_ES_ERROR = "WRITE_TO_INDEX_OR_ES_ERROR";
    private static final String MERGE_INTO_EXIST = "MERGE_INTO_EXIST";
    private static final String BECOME_INDEX_ITSELF = "BECOME_INDEX_ITSELF";
    private static final String INDEX_ID_EXIST = "INDEX_ID_EXIST";
    // 密钥
    private static final String secret_key = "1qYevsICJePB";

    private static final Comparator<InfoSchema> VNAddressComparator = new Comparator<InfoSchema>() {
        // 越南地址比较器
        @Override
        public int compare(InfoSchema p1, InfoSchema p2) {
            if (Integer.parseInt(p1.getExtra_info().get("completeness_type")) !=  Integer.parseInt(p2.getExtra_info().get("completeness_type")))
                // 先看地址完整度，地址完整度为选取地址的第一优先参考因素
                return Integer.compare(Integer.parseInt(p1.getExtra_info().get("completeness_type")),Integer.parseInt(p2.getExtra_info().get("completeness_type")));
            // VN 不同点 在 增加admin_division_3置信度
            if (Double.parseDouble(p1.getExtra_info().getOrDefault("admin_division_3_confidence","-1.0")) != Double.parseDouble(p2.getExtra_info().getOrDefault("admin_division_3_confidence","-1.0")))
                // 地址完整度相同，比较ad3置信度，作为选取地址的第二优先参考因素
                return Double.compare(Double.parseDouble(p1.getExtra_info().getOrDefault("admin_division_3_confidence","-1.0")),Double.parseDouble(p2.getExtra_info().getOrDefault("admin_division_3_confidence","-1.0")));
            if (p1.getCommon_info().getConfidence() != p2.getCommon_info().getConfidence())
                // 地址完整度和ad3置信度都相同，比较整体置信度，作为选取地址的第三优先参考因素
                return Integer.compare(p1.getCommon_info().getConfidence(),p2.getCommon_info().getConfidence());
            if (p2.getExtra_info().containsKey("master_address_pp_id"))
                // 前面的比较结果都相同，pp数据和index数据比较，此时需要找到index数据的主pp进行比较
                return p1.getId().compareTo(p2.getExtra_info().get("master_address_pp_id"));
            // 前面的几条都相等的话，最后返回id的比较结果，实际为一个字符串的比较结果，作用是保证比较结果的一致性，id是唯一的，排序也是唯一的，防止在多个相同数据中比较后每次产生的结果都不相同
            return p1.getId().compareTo(p2.getId());
        }
    };

    private static final Comparator<InfoSchema> AddressComparator = new Comparator<InfoSchema>() {
        // 通用地址比较器
        @Override
        public int compare(InfoSchema p1, InfoSchema p2) {
            // 首先判断PP的地址完整度
            if (Integer.parseInt(p1.getExtra_info().get("completeness_type")) !=  Integer.parseInt(p2.getExtra_info().get("completeness_type")))
                return Integer.compare(Integer.parseInt(p1.getExtra_info().get("completeness_type")),Integer.parseInt(p2.getExtra_info().get("completeness_type")));
            // 地址完整度相同，判断坐标置信度
            if (p1.getCommon_info().getConfidence() != p2.getCommon_info().getConfidence() ){
                return Integer.compare(p1.getCommon_info().getConfidence(),p2.getCommon_info().getConfidence());
            }
            // 最后判断pp_id字典序,为了保持稳定
            if (p2.getExtra_info().containsKey("master_address_pp_id"))
                return p1.getId().compareTo(p2.getExtra_info().get("master_address_pp_id"));
            else
                return p1.getId().compareTo(p2.getId());
        }
    };
    
    public static final Comparator<InfoSchema> LocationComparator = new Comparator<InfoSchema>() {
        // 坐标比较器
        @Override
        public int compare(InfoSchema p1, InfoSchema p2) {
            if (p1.getCommon_info().getConfidence() != p2.getCommon_info().getConfidence()){
                // 置信度为第一优先级
                return Integer.compare(p1.getCommon_info().getConfidence(),p2.getCommon_info().getConfidence());
            }
            // 如果是index和pp之间的比较,index放到p2,判断标准是p2的extra_info有master_pp_id
            if (p2.getExtra_info().containsKey("master_pp_id"))
                return p1.getId().compareTo(p2.getExtra_info().get("master_pp_id"));
            return p1.getId().compareTo(p2.getId());
        }
    };

    private boolean is_test_env;
    private ESUtil esUtil;

    private static Set<String> must_fusion_source = new HashSet<String>(){{
        // 必须要经过融合的数据集合
        add(AccessUtil.AddressStd);
        add(AccessUtil.Operation);
        add(AccessUtil.DataMining);
        add(AccessUtil.HotFix);
        add(AccessUtil.UpdateNoAggregate);
        add(AccessUtil.ZipcodeStd);
        add(AccessUtil.ParentChild);
        add(AccessUtil.OperartionMultiMerge);
        add(AccessUtil.VipMining);
        add(AccessUtil.PoiPlatform);
    }};
    // 地址优先级映射
    private static  Map<String, Integer> address_priority ;
    // 位置优先级映射
    private static  Map<String, Integer> location_priority ;
    // 数据优先级映射
    private static Map<String,Map<String,Map<String,Integer>>> data_priority;
    // 父子点相关的键的集合
    private static final Set<String> parent_child_keys = new HashSet<String>(){{
        add("child_ids");
        add("parent_id");
        add("data_tp");
        add("description");
        add("short_name");
    }};
    // 构造函数，初始化是否为测试环境的标志
    public FusionRichMapFunction(boolean is_test_env){
        this.is_test_env = is_test_env;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 初始化融合配置
        fusionConfig = new FusionConfig(is_test_env);
        // 获取从S3读取配置的周期，并转化为毫秒
        this.period = Long.parseLong(fusionConfig.getConfig("read_from_S3_period")) * 60L * 1000L ;
        // 初始化es配置
        esUtil = new ESUtil(is_test_env);
        // 初始化hbase配置
        hbase = new HbaseUtil(secret_key,is_test_env);
        // 创建Gson实例
        Gson gson = new Gson();
        // 从类路径下读取数据优先级配置文件
        InputStream is = Thread.currentThread().getContextClassLoader().getResourceAsStream("data_priority.json");
        // 解析配置文件为数据优先级映射
        data_priority = gson.fromJson(new InputStreamReader(is), new TypeToken<Map<String,Map<String,Map<String,Integer>>>>() {
        }.getType());
        // 初始化日志
        InitTrace(this.is_test_env);
    }
    // 关闭函数时关闭hbase和es的连接
    @Override
    public void close() throws Exception {
        hbase.close();
        esUtil.close();
        //timer.cancel(); //用于取消定时器
    }

    private TraceMsg getLoggerMsg(String index_id,String pp_id,String trace_id,String priority,MQSchema mq,String region){
        // 获取日志消息对象
        TraceMsg msg = new TraceMsg();
        msg.trace_id = trace_id;
        msg.version = mq.getDebug_info().getVersion();
        msg.pp_id = pp_id;
        // has_error默认为false
        msg.has_error = false;
        msg.producer = MODULE_FUSION;
        msg.priority = priority;
        msg.raw_message = GsonUtil.BeanToJson(mq);
        msg.index_id = index_id;
        msg.region = region;
        msg.is_test_env = this.is_test_env;
        return msg;
    }
    // 处理标签数据，包括更新和删除标签
    private Tuple4<Boolean, ControlMessage, String,Boolean> processLabel(Tuple2<ControlMessage, String> MqSchema){
        // 获取控制队列中的MQ信息
        ControlMQSchema controlMQSchema = MqSchema.f0.getMqInfo().getControl_info();
        // 融合使用，需要保留的index信息
        ControlMQSchema.ControlFusionSchema savedFusionCandidate = controlMQSchema.getFirstControlFusionSchema();
        // 获取indexID
        String index_id = savedFusionCandidate.getIndex_id();
        // 获取traceID
        String trace_id = MqSchema.f0.getMqInfo().getDebug_info().getTrace_id();
        // 获取region
        String region = MqSchema.f0.getMqInfo().getRegion();
        // 获取日志对象消息
        TraceMsg loggerMsg = getLoggerMsg(index_id, "", trace_id,MqSchema.f1,MqSchema.f0.getMqInfo(),region);
        IndexSchema index;

        try {
            // 从HBase中读取index
            index = hbase.readFromIndexTable(index_id, region, loggerMsg);
        } catch (Exception e) {
            // 读取失败则记录到日志中
            loggerMsg.has_error = true;
            loggerMsg.addEvent("read old index error", CommonUtil.getStackTrace(e));
            loggerMsg.addErrorCode(READ_OLD_INDEX_ERROR);
            loggerMsg.writeEvents();
            return Tuple4.of(Boolean.FALSE, MqSchema.f0, MqSchema.f1,Boolean.FALSE);
        }

        if (savedFusionCandidate.getOperationType() == OperationType.UPDATE){
            // 更新标签
            // 更新操作，将savedFusionCandidate中的标签映射Label_map全部添加到index的extra_info中
            // 即如果index的extra_info存在某些键值对，这些键的值会被Label_map中的新值覆盖
            // 不存在则添加新的键值对
            index.getExtra_info().putAll(savedFusionCandidate.getLabel_map());
        }else if (savedFusionCandidate.getOperationType() == OperationType.DELETE){
            // 删除标签
            // 遍历savedFusionCandidate的标签映射Label_map的所有键
            for (String s : savedFusionCandidate.getLabel_map().keySet())
                index.getExtra_info().remove(s);
        }

        try {
            // 将更新的index信息写入Hbase
            hbase.writeToIndexTable(index, region, loggerMsg);
        } catch (Exception e) {
            // 若是写入HBase或es时出错，记在日志中
            loggerMsg.has_error = true;
            loggerMsg.addEvent("write res to hbase or es error" + index,CommonUtil.getStackTrace(e));
            loggerMsg.addErrorCode(WRITE_TO_INDEX_OR_ES_ERROR);
            loggerMsg.writeEvents();
            return Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE);
        }
        // 添加错误码和事件信息
        loggerMsg.addErrorCode("LABEL");
        loggerMsg.addEvent(savedFusionCandidate.getOperationType() == OperationType.UPDATE?"UPDATE":"DELETE",index_id + " label " + savedFusionCandidate.getLabel_map());
        // 写入日志信息
        loggerMsg.writeEvents();
        return Tuple4.of(Boolean.TRUE, MqSchema.f0, MqSchema.f1,Boolean.FALSE);
    }
    // 标签继承方法，根据不同的条件决定是否继承旧index的标签

    private void parentwithchild_inherit(IndexSchema oldIndex,IndexSchema index,String lang_code,String message_type,String add_pp_id,TraceMsg traceMsg){
        // 仅当当前新index仍为ParentChild时，才继承旧index的ParentChild相关标签
        for (Map.Entry<String, String> entry : oldIndex.getExtra_info().entrySet()) {
            // key为data_mining开头或者key在父子点相关的键集合parent_child_keys中，并且新的index的数据源名称为ParentChild
            if (parent_child_keys.contains(entry.getKey()) && index.getCommon_info().getSource_name().equals(AccessUtil.ParentChild))
                // 若满足条件，则将旧index中该键值对添加到新index对extra_info中
                index.getExtra_info().put(entry.getKey(),entry.getValue());
        }

    }

    private void label_inherit(IndexSchema oldIndex, IndexSchema index,String lang_code,String message_type,String add_pp_id,TraceMsg traceMsg) {
        // 只要lang_code或lat或lon有一个发生变化，则不继承标签
        if (!oldIndex.getFormattedAddress(lang_code).equals(index.getFormattedAddress(lang_code))  ||
                oldIndex.getLocation_info().getCenter().getLat() != index.getLocation_info().getCenter().getLat() ||
                oldIndex.getLocation_info().getCenter().getLon() != index.getLocation_info().getCenter().getLon()){
            return;
        }
        // 情况一：消息类型为OperationMerge或者OperationMultiMerge，即合并操作
        // 情况二：消息类型为四种拆分操作之一（OperationSplit、OperationSplitNoReverse、OperationSplitIndependentCluster、OperationSplitSpecifiedCluster）
        // 且add_pp_id为空字符串或者为null
        if (message_type.equals(AccessUtil.OperationMerge) || message_type.equals(AccessUtil.OperartionMultiMerge) ||
                ((message_type.equals(AccessUtil.OperationSplit) || message_type.equals(AccessUtil.OperationSplitNoReverse) ||
                        message_type.equals(AccessUtil.OperationSplitIndependentCluster) || message_type.equals(AccessUtil.OperationSplitSpecifiedCluster))  &&
                        StringUtils.isBlank(add_pp_id))){
            // index中不包含挖掘信息？
            // 用于记录移除的以"data_mining"为开头的标签数量
            int cnt = 0;
            // 遍历旧index中的extra_info中的每一个键值对
            for (Map.Entry<String, String> entry : oldIndex.getExtra_info().entrySet()) {
                // 检查键是否以"data_mining"开头
                if (entry.getKey().startsWith("data_mining")){
                    // 如果以"data_mining"开头，则从新index的extra_info中移除该键对应的键值对
                    index.getExtra_info().remove(entry.getKey());
                    // 移除成功后标签计数器加1
                    cnt ++;
                }
            }
            // 添加错误码和时间信息
            traceMsg.addErrorCode("REMOVE LABEL");
            traceMsg.addEvent("remove label",index.getIndex_id() + " remove " + cnt + " labels");
            // merge场景 正常index合并到父子index，父子点关系需继承
            // split四种场景 非父子零件从父子index拆除，父子点关系需继承
            // 遍历旧index的extra_info中的每个键值对
//            for (Map.Entry<String, String> entry : oldIndex.getExtra_info().entrySet()) {
//                // 检查当前键是否在父子点相关的键集合parent_child_keys中
//                if (parent_child_keys.contains(entry.getKey()) && index.getCommon_info().getSource_name().equals(AccessUtil.ParentChild)){
//                    // 新index仍为父子点，则将旧index中该父子点相关键值对添加到新index的extra_info中
//                    index.getExtra_info().put(entry.getKey(),entry.getValue());
//                }
//            }
            // 执行完后直接返回，不再执行后续代码
            return;
        }
        // 仅当当前新index仍为ParentChild时，才继承旧index的ParentChild相关标签
        for (Map.Entry<String, String> entry : oldIndex.getExtra_info().entrySet()) {
            // key为data_mining开头或者key在父子点相关的键集合parent_child_keys中，并且新的index的数据源名称为ParentChild
            if (entry.getKey().startsWith("data_mining"))
                // 若满足条件，则将旧index中该键值对添加到新index对extra_info中
                index.getExtra_info().put(entry.getKey(),entry.getValue());
        }
    }
    // 比较新增addPp和旧index，判断是否满足特定条件
    // 如果地址比较结果和位置比较结果都满足条件，则返回True，否则返回False
    private boolean compareAddPPAndOldIndex(InfoSchema addPp,InfoSchema oldIndex){
        String region = addPp.getRegion();
        // 根据区域选择合适的地址比较器
        // VN有专门的地址比较器，实际上就是抬高了Ad3的优先级
        Comparator<InfoSchema> addressComparator = region.equals(Region.VN) ? VNAddressComparator : AddressComparator;
        // 比较地址，返回值小于0表示addPp的地址优先级小于旧index，等于0优先级表示相同
        int address = addressComparator.compare(addPp, oldIndex);
        // 比较坐标，返回值小于0表示addPp的地址优先级小于旧index，等于0优先级表示相同
        // int location = LocationComparator.compare(addPp, oldIndex); // 废弃策略，不应该是和旧index的坐标置信度比较，应该是和主源pp的坐标置信度比较
        int location = 0;
        // 如果旧index的extra_info中包含ods_confidence，则比较addPp的坐标置信度和ods_confidence
        try {
            int ods_confidence = Integer.parseInt(oldIndex.getExtra_info().get("ods_confidence"));
            location = Integer.compare(addPp.getCommon_info().getConfidence(),ods_confidence);
        }
        catch (Exception e) {
            location = 0;
        }
        // 只有地址信息和坐标信息都小于等于0时，才认为新增Pp在地址和坐标上都不优于index（如果Pp数据的优先级高于index，会使该Pp成为新的index？）
        // 只有此时返回true，否则返回false
        return address <= 0 && location <= 0 ;
    }

    private Tuple4<Boolean, ControlMessage, String, Boolean> processParentChildRelation(Tuple2<ControlMessage, String> MqSchema) {
        // 获取控制队列中的MQ信息
        ControlMQSchema controlMQSchema = MqSchema.f0.getMqInfo().getControl_info();
        // 融合使用，需要保留的index信息
        ControlMQSchema.ControlAddParentchildRelationSchema controlAddParentchildRelationCandidate = controlMQSchema.getControlAddParentchildRelationSchema();
        ControlMQSchema.ControlFusionSchema savedFusionCandidate = controlMQSchema.getFirstControlFusionSchema();
        // 获取indexID
        String index_id = controlAddParentchildRelationCandidate.getIndex_id();
        String node_tp = controlAddParentchildRelationCandidate.getNode_tp();
        // 获取traceID
        String trace_id = MqSchema.f0.getMqInfo().getDebug_info().getTrace_id();
        // 获取region
        String region = MqSchema.f0.getMqInfo().getRegion();
        // 获取日志对象消息
        TraceMsg loggerMsg = getLoggerMsg(index_id, "", trace_id,MqSchema.f1,MqSchema.f0.getMqInfo(),region);
        IndexSchema index;

        try {
            // 从HBase中读取index
            index = hbase.readFromIndexTable(index_id, region, loggerMsg);
        } catch (Exception e) {
            // 读取失败则记录到日志中
            loggerMsg.has_error = true;
            loggerMsg.addEvent("read index error", CommonUtil.getStackTrace(e));
            loggerMsg.addErrorCode(READ_OLD_INDEX_ERROR);
            loggerMsg.writeEvents();
            return Tuple4.of(Boolean.FALSE, MqSchema.f0, MqSchema.f1,Boolean.FALSE);
        }

        if (node_tp.equals("parent")){
            loggerMsg.addEvent("node_tp is parent","");
            HashMap<String, String> parentInfo = controlAddParentchildRelationCandidate.getParentInfo();
            String childIdsInfo = index.getExtra_info().get("child_ids");
            if (childIdsInfo != null){
                loggerMsg.addEvent("history parent relationship",childIdsInfo);
                Type type = new TypeToken<ArrayList<ArrayList<String>>>(){}.getType();
                ArrayList<ArrayList<String>> child_ids = new Gson().fromJson(childIdsInfo, type);
                for (ArrayList<String> child_id:child_ids){
                    if (!parentInfo.containsKey(child_id.get(0))){
                        parentInfo.put(child_id.get(0),child_id.get(1));
                    }
                }
            }
            ArrayList<ArrayList<String>> resParentInfo = new ArrayList<>();
            for (Map.Entry<String,String> parentInfoele : parentInfo.entrySet()) {
                resParentInfo.add(new ArrayList<>(Arrays.asList(parentInfoele.getKey(),parentInfoele.getValue())));
            }
            String resParentInfoStr = GsonUtil.BeanToJson(resParentInfo);
            index.getExtra_info().put("child_ids",resParentInfoStr);
            loggerMsg.addEvent("current parent relationship",resParentInfoStr);
        }
        else{
            loggerMsg.addEvent("node_tp is child","");
            ArrayList<String> childInfo = controlAddParentchildRelationCandidate.getChildInfo();
            loggerMsg.addEvent("current child relationship","parent_id:"+childInfo.get(0)+", short_name:"+childInfo.get(1));
            index.getExtra_info().put("parent_id",childInfo.get(0));
            index.getExtra_info().put("short_name",childInfo.get(1));
        }
        try {
            // 将更新的index信息写入Hbase
            hbase.writeToIndexTable(index, region, loggerMsg);
            // 将更新的index信息写入Es
            // 没有旧index，直接写入Es
            esUtil.putIntoESWithTrace(index, region, loggerMsg);
        } catch (Exception e) {
            // 若是写入HBase或es时出错，记在日志中
            loggerMsg.has_error = true;
            loggerMsg.addEvent("write res to hbase or es error" + index,CommonUtil.getStackTrace(e));
            loggerMsg.addErrorCode(WRITE_TO_INDEX_OR_ES_ERROR);
            loggerMsg.writeEvents();
            return Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE);
        }
        // 添加错误码和事件信息
        loggerMsg.addErrorCode("POI_PLATFORM ADD RELATION");
        // 写入日志信息
        loggerMsg.writeEvents();
        return Tuple4.of(Boolean.TRUE, MqSchema.f0, MqSchema.f1,Boolean.TRUE);

    }

    @Override
    public void flatMap(Tuple2<ControlMessage, String> MqSchema, Collector<Tuple4<Boolean, ControlMessage, String,Boolean>> collector){
        ControlMQSchema controlMQSchema = MqSchema.f0.getMqInfo().getControl_info();

        ControlMQSchema.ControlFusionSchema savedFusionCandidate = controlMQSchema.getFirstControlFusionSchema(); // 需要做融合的pp
        ControlMQSchema.ControlFusionSchema deletedFusionCandidate = controlMQSchema.getSecondControlFusionSchema(); // 需要删除的index
        ControlMQSchema.ControlMultiFusionSchema multiFusionCandidate = controlMQSchema.getControlMultiFusionSchema();// 多个index融合
        ControlMQSchema.ControlAddParentchildRelationSchema addParentchildRelFusionCandidate = controlMQSchema.getControlAddParentchildRelationSchema(); // poi_platform运营平台增加父子点关系

        // poi_platform运营平台增加父子点关系
        if (addParentchildRelFusionCandidate != null){
            collector.collect(processParentChildRelation(MqSchema));
            return;
        }

        //打标签
        if (savedFusionCandidate != null && savedFusionCandidate.getLabel_map() != null){
            // 需要做融合的Pp和标签映射label_map均不为null
            // processLabel方法会根据需要做融合的Pp的操作类型（更新或者删除）来对index的extra_info进行相应的标签操作
            collector.collect(processLabel(MqSchema));
            // 处理完标签操作后直接返回不再执行后续代码逻辑
            return;
        }
        String region = MqSchema.f0.getMqInfo().getRegion();
        String lang_code = region_lang_code_mapping.get(region);
        String source = MqSchema.f0.getMqInfo().getStandard_info().getSource();
        String message_type = MqSchema.f0.getMqInfo().getStandard_info().getMessage_type();
        String current_pp_id = MqSchema.f0.getMqInfo().getPp_id();

        Comparator<InfoSchema> finalComparator =  region.equals(Region.VN) ? VNAddressComparator: AddressComparator; // VN地址完整度判断不同于其他地区

        /*-------获取index_id--------*/
        // 处理两种情况  1、挂靠 2、独立成簇
        boolean is_index_id_null = savedFusionCandidate == null || savedFusionCandidate.getIndex_id() == null;
        // 获取不到index_id  生成新的index_id
        // 需要独立成簇的数据不存在index_id，需要生成
        // 需要挂靠的数据则可以直接getIndex_id
        String index_id = is_index_id_null ? GenerateID.generateIndexId(region) : savedFusionCandidate.getIndex_id();
        /*-------获取index_id--------*/

        /*-------产生TraceMsg--------*/
        // 产生日志信息
        String trace_id = MqSchema.f0.getMqInfo().getDebug_info().getTrace_id();
        String pp_id = MqSchema.f0.getMqInfo().getStandard_info().getPp_id();
        TraceMsg loggerMsg = getLoggerMsg(index_id, pp_id, trace_id,MqSchema.f1,MqSchema.f0.getMqInfo(),region);
        loggerMsg.source = MqSchema.f0.getMqInfo().getStandard_info().getSource();
        /*-------产生TraceMsg--------*/

        /*-------获取pp_ids--------处理合并情况--------处理热修删除------*/
        // 有被合并或者热修删除的index通过软删除成为黑洞
        if (deletedFusionCandidate != null || multiFusionCandidate !=  null) {
            // 需要删除的index列表
            ArrayList<String> delIds = new ArrayList<>();
            //pp_ids.addAll(deletedFusionCandidate.getPp_ids());
            // 判断是否为多index融合删除场景
            if (multiFusionCandidate != null){
                // 添加所有多index候选到待删除列表
                delIds.addAll(multiFusionCandidate.getIndex_ids());
                loggerMsg.addErrorCode("DELETE MULTIPLE INDEX");
                loggerMsg.addEvent("multiple index delete",delIds.toString());
            }else{
                // 单index删除场景：添加单个候选的index到列表
                delIds.add(deletedFusionCandidate.getIndex_id());
            }
            // 遍历每个待删除的index
            for (String delId : delIds) {
                IndexSchema delIndex = null;
                try {
                    // 从HBase读取待删除的index
                    delIndex = hbase.readFromIndexTable(delId, region, loggerMsg);
                    // 标记为已经删除状态
                    delIndex.set_deleted(true);
                    // index下面如果只有一个pp或者数据源为operation则需要从es里删除
                    if(delIndex.getExtra_info().get("pp_ids").split(",").length == 1 ||
                            source.equals(AccessUtil.Operation) || source.equals(AccessUtil.OperationMerge) ||source.equals(AccessUtil.OperartionMultiMerge)) {
                        esUtil.deleteByIndex(delIndex);
//                        MilvusUtil.delete(region, delIndex.getIndex_id(), loggerMsg, this.is_test_env);
//                        loggerMsg.addEvent("milvus_index_delete_success", "");
                    }
                    // 将删除状态的index写回HBase
                    hbase.writeToIndexTable(delIndex, region, loggerMsg);
                    // esUtil.putIntoESWithTrace(delIndex, region, loggerMsg);
                    // 添加日志信息
                    loggerMsg.addErrorCode("DELETE INDEX");
                    loggerMsg.addEvent("DELETE INDEX","index = " + delIndex.getIndex_id() + " which made of " + delIndex.getExtra_info().get("pp_ids"));
                } catch (Exception e) {
                    // 处理HBase读写异常，并添加到日志信息中
                    loggerMsg.has_error = true;
                    loggerMsg.addEvent("read or write hbase error",CommonUtil.getStackTrace(e));
                    loggerMsg.addErrorCode(DEL_MERGED_INDEX_ERROR);
                    loggerMsg.writeEvents();
                    collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                    return;
                }
                // 父子点下线
                // 处理父子关系，如果删除的是子点，需要从父点的子点列表中删除
                if (delIndex.getCommon_info().getSource_name().equals(AccessUtil.ParentChild) && delIndex.getExtra_info().containsKey("parent_id") ){
                    loggerMsg.addEvent("remove child,need to change parent","parent index_id:"+delIndex.getExtra_info().get("parent_id"));
                    String parent_poi_id = delIndex.getExtra_info().get("parent_id"); // 父点index
                    IndexSchema parent_poi;
                    String del_index_id = delIndex.getIndex_id(); // 需要删除的子点的index
                    try {
                        // 读取父点index信息
                        parent_poi = hbase.readFromIndexTable(parent_poi_id,region,loggerMsg);
                    } catch (Exception e) {
                        // 若出现异常则记录进入日志
                        loggerMsg.has_error = true;
                        loggerMsg.addEvent("read or write hbase error",CommonUtil.getStackTrace(e));
                        loggerMsg.addErrorCode("READ PARENT POI INDEX ERROR");
                        loggerMsg.writeEvents();
                        collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                        return;
                    }
                    // 更新父点的子点列表：从列表中移除当前删除的子点
                    if(parent_poi.getExtra_info().containsKey("child_ids") ){
                        loggerMsg.addEvent("origin child_ids",parent_poi.getExtra_info().get("child_ids"));
                        Type type = new TypeToken<ArrayList<ArrayList<String>>>(){}.getType();
                        ArrayList<ArrayList<String>> child_ids = new Gson().fromJson(parent_poi.getExtra_info().get("child_ids"), type);
                        List<ArrayList<String>> filter_child_ids = child_ids.stream().filter(ele -> !ele.get(0).equals(del_index_id)).collect(Collectors.toList());
                        if (filter_child_ids.size() == 0) parent_poi.getExtra_info().remove("child_ids");
                        else parent_poi.getExtra_info().put("child_ids",GsonUtil.BeanToJson(filter_child_ids));

                        loggerMsg.addEvent("current child_ids",parent_poi.getExtra_info().get("child_ids"));
                        try {
                            // 将修改后的父点index重新写入HBase
                            // 将更新的index信息写入Es
                            // 没有旧index，直接写入Es
                            esUtil.putIntoESWithTrace(parent_poi, region, loggerMsg);
                            hbase.writeToIndexTable(parent_poi, region, loggerMsg);
                            ControlMessage clonecontrolMessage = MqSchema.f0.clone();
                            clonecontrolMessage.getMqInfo().setControl_info(new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(parent_poi_id)));
                            collector.collect(Tuple4.of(Boolean.TRUE,clonecontrolMessage,MqSchema.f1,Boolean.TRUE));
                        } catch (Exception e) {
                            // 处理写入异常
                            loggerMsg.has_error = true;
                            loggerMsg.addEvent("write res to hbase or es error" + parent_poi.getIndex_id(), CommonUtil.getStackTrace(e));
                            loggerMsg.addErrorCode(WRITE_TO_INDEX_OR_ES_ERROR);
                            loggerMsg.writeEvents();
                            collector.collect(Tuple4.of(Boolean.FALSE, MqSchema.f0, MqSchema.f1, Boolean.FALSE));
                            return;
                        }
                    }
                }
                //如果saved为null，说明本次操作纯删除
                if (savedFusionCandidate == null){
                    loggerMsg.event_list.clear(); // 清理临时事件（避免重复记录）
                    loggerMsg.addErrorCode("DELETE INDEX");
                    loggerMsg.addEvent("DELETE INDEX","index = " + delIndex.getIndex_id() + " which made of " + delIndex.getExtra_info().get("pp_ids"));
                    loggerMsg.writeEvents();
                    collector.collect(Tuple4.of(Boolean.TRUE,MqSchema.f0,MqSchema.f1,Boolean.TRUE));
                }
            }
            // 若当前操作仅删除（无新增融合），处理结束后直接返回
            if (savedFusionCandidate == null)
                return;
        }

        List<String> pp_ids = new ArrayList<>(savedFusionCandidate.getPp_ids());
        String add_pp_id1 = savedFusionCandidate.getAdd_pp_id();
        /*-------获取pp_ids--------处理合并情况--------处理热修删除------*/

        /*---------------一条pp_ids成为index-------------*/
        // 处理单个pp独立成簇的场景（index为空或者只包含一个pp，且非refresh_delete操作）
        if ((is_index_id_null || pp_ids.size() == 1) && !message_type.equals("refresh_delete")){
            PPSchema single_pp;
            try {
                // 从HBase读取单个pp的信息（pp_ids的第一个元素）
                single_pp = hbase.readFromPPTable(pp_ids.get(0), region, loggerMsg);
            } catch (Exception e) {
                // 处理pp读取异常
                loggerMsg.has_error = true;
                loggerMsg.addEvent("read pp error", CommonUtil.getStackTrace(e));
                loggerMsg.addErrorCode(READ_PP_IO_ERROR); // 错误码：读取PP IO错误
                loggerMsg.writeEvents();
                collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                return;
            }
            // DataMining源/AddressStd源/ZipcodeStd源不能独立成簇（没有实际含义），需要删除
            if (single_pp.getCommon_info().getSource_name().equals(AccessUtil.DataMining)
                    || single_pp.getCommon_info().getSource_name().equals(AccessUtil.AddressStd)
                    || single_pp.getCommon_info().getSource_name().equals(AccessUtil.ZipcodeStd)){
                IndexSchema delIndex = null;
                if (!is_index_id_null){ // 存在已有index时执行删除
                    try {
                        delIndex = hbase.readFromIndexTable(index_id, region, loggerMsg);
                        delIndex.set_deleted(true);// 标记index为删除状态
                        esUtil.deleteByIndex(delIndex);// 从ES删除index
//                        MilvusUtil.delete(region, delIndex.getIndex_id(), loggerMsg, this.is_test_env);
//                        loggerMsg.addEvent("milvus_index_delete_success", "");
                        hbase.writeToIndexTable(delIndex, region, loggerMsg);// 标记为删除后写回HBase
                    } catch (Exception e) {
                        loggerMsg.has_error = true;
                        loggerMsg.addEvent("read or write hbase error",CommonUtil.getStackTrace(e));
                        loggerMsg.addErrorCode("DELETE INDEX OR ES ERROR"); // 错误码：删除时异常
                        loggerMsg.writeEvents();
                        collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                        return;
                    }
                }
                // 日志记录删除操作
                loggerMsg.addErrorCode("DATAMINING DELETE");// 错误码：挖掘源独立成簇需删除
                ControlMQSchema.ControlFusionSchema del = new ControlMQSchema.ControlFusionSchema();
                // 将待删除的index复制到临时变量中
                del.setIndex_id(index_id);
                del.setDel_pp_id(savedFusionCandidate.getDel_pp_id());
                del.setAdd_pp_id(savedFusionCandidate.getAdd_pp_id());
                del.setReverse_no_relatioship_pp_id(savedFusionCandidate.getReverse_no_relatioship_pp_id());
                del.setReverse_pp_id(savedFusionCandidate.getReverse_pp_id());
                del.setPp_ids(pp_ids);
                // 更新控制信息队列：清除融合队列，将所需删除元素加入删除队列
                MqSchema.f0.getMqInfo().getControl_info().setFirstControlFusionSchema(null);
                MqSchema.f0.getMqInfo().getControl_info().setSecondControlFusionSchema(del);
                if (!is_index_id_null)// 输出删除成功结果
                    collector.collect(Tuple4.of(Boolean.TRUE,MqSchema.f0,MqSchema.f1,Boolean.TRUE));
                else// 记录独立挖掘源PP日志（无index时）
                    loggerMsg.addEvent("independent data_mining pp","pp_id = " + single_pp.getPp_id() + " source = " + single_pp.getCommon_info().getSource_name());
                loggerMsg.writeEvents();
                return;
            }
            // 合法场景：单个PP创建新index（单个PP独立成簇）
            IndexSchema single_index = new IndexSchema();
            // 初始化index基础信息（从PP复制）
            single_index.setIndex_id(index_id);
            single_index.set_deleted(single_pp.is_deleted());// 删除状态同步
            single_index.setCommon_info(single_pp.getCommon_info());// 公共信息
            single_index.setPlace_type(single_pp.getPlace_type());// 地点类型
            single_index.setLocation_info(single_pp.getLocation_info());// 坐标信息
            single_index.setAdmin_info(single_pp.getAdmin_info());// 行政区信息
            single_index.setAddress_info(single_pp.getAddress_info());// 地址信息
            single_index.setPoi_info(single_pp.getPoi_info());// POI信息
            // 将PP的formatted_address写入index的alias_formatted_address字段（index下的每个pp的formatted_address都应是该index的alias_formatted_address）
            Map<String, String> formatted_address = single_pp.getAddress_info().getFormatted_address();
            formatted_address.forEach((key, value) -> single_index.getAddress_info().getAlias_formatted_address().add(new InfoSchema.AddressInfo.Value(value, key)));
            // 当地址为POI时，需处理POI别名
            if (single_pp.getPlace_type() == 0){
                Map<String, String> poiName = single_pp.getPoi_info().getName_info().getName();
                poiName.forEach((key, value) -> single_index.getPoi_info().getName_info().getAlias_name().add(new InfoSchema.PoiInfo.NameInfo.Value(value, key)));
            }
            // 设置index中extra_info的pp_ids字段
            single_index.getExtra_info().put("pp_ids",single_pp.getPp_id() + "_" + single_pp.getCommon_info().getSource_name());
            // 处理邮编相关坐标（如果存在）
            if (single_pp.getExtra_info().containsKey("latlng_from_zipcode")){
                single_index.getExtra_info().put("latlng_from_zipcode",single_pp.getExtra_info().get("latlng_from_zipcode"));
                single_index.getExtra_info().put("lat_from_zipcode",single_pp.getExtra_info().get("lat_from_zipcode"));
                single_index.getExtra_info().put("lng_from_zipcode",single_pp.getExtra_info().get("lng_from_zipcode"));
            }
            // 地址主源的extra_info中包含zipcode_std_updated字段
            if (single_pp.getExtra_info().containsKey("zipcode_std_updated")){
                single_index.getExtra_info().put("zipcode_std_updated",single_pp.getExtra_info().get("zipcode_std_updated"));
            }
            // 初始化行政区置信度（默认为-1.0）
            single_index.getExtra_info().put("admin_division_1_confidence",single_pp.getExtra_info().getOrDefault("admin_division_1_confidence","-1.0"));
            single_index.getExtra_info().put("admin_division_2_confidence",single_pp.getExtra_info().getOrDefault("admin_division_2_confidence","-1.0"));
            single_index.getExtra_info().put("admin_division_3_confidence",single_pp.getExtra_info().getOrDefault("admin_division_3_confidence","-1.0"));
            // 设置坐标主pp
            single_index.getExtra_info().put("master_pp_id",pp_ids.get(0));
            single_index.getExtra_info().put("master_pp_source",single_pp.getCommon_info().getSource_name());
            // 设置地址主pp
            single_index.getExtra_info().put("master_address_pp_id",pp_ids.get(0));
            single_index.getExtra_info().put("master_address_pp_source",single_pp.getCommon_info().getSource_name());
            // 设置extra_info其他信息
            single_index.getExtra_info().put("describe",single_pp.getExtra_info().getOrDefault("describe",""));
            single_index.getExtra_info().put("completeness_type",LabelCompletenessType.label(single_index));
            single_index.getExtra_info().put("raw_address",single_pp.getRawAddress());
            single_index.getExtra_info().put("ner_result_json",single_pp.getExtra_info().getOrDefault("ner_result_json",""));
            single_index.getExtra_info().put("is_desc", single_pp.getExtra_info().getOrDefault("is_desc",""));
            single_index.getExtra_info().put("desc_detail",  single_pp.getExtra_info().getOrDefault("desc_detail",""));
            // 设置extra_info的polygon信息（单个PP时直接使用该PP的polygon）
            String singlePolygon = single_pp.getExtra_info().getOrDefault("polygon","");
            single_index.getExtra_info().put("polygon", singlePolygon);
            if (StringUtils.isNotBlank(singlePolygon)) {
                loggerMsg.addEvent("single_pp_polygon", "pp_id: " + single_pp.getPp_id() + ", source: " + single_pp.getCommon_info().getSource_name());
            }
            // 初始化index调试信息（时间戳和trace）
            single_index.getDebug_info().setCtime(System.currentTimeMillis());
            single_index.getDebug_info().setMtime(System.currentTimeMillis());
            single_index.getDebug_info().getTrace_id().add(0,trace_id);
            // 处理旧index（如果存在）：继承标签
            IndexSchema oldIndex = null;
            if (!is_index_id_null) {
                try {
                    oldIndex = hbase.readFromIndexTable(index_id, region, loggerMsg);
                } catch (Exception e) {
                    loggerMsg.has_error = true;
                    loggerMsg.addEvent("read or write hbase error",CommonUtil.getStackTrace(e));
                    loggerMsg.addErrorCode("DELETE INDEX OR ES ERROR");
                    loggerMsg.writeEvents();
                    collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                    return;
                }
                // 调用标签继承逻辑（地址/坐标未变时继承旧index的部分标签，父子点及挖掘源标签继承机制等）
                try {
                    label_inherit(oldIndex,single_index,lang_code,message_type,add_pp_id1,loggerMsg);
                    parentwithchild_inherit(oldIndex,single_index,lang_code,message_type,add_pp_id1,loggerMsg); // 继承父子点
                } catch (NullPointerException e) {
                    loggerMsg.has_error = true;
                    loggerMsg.addEvent("label inherit error: null pointer exception", CommonUtil.getStackTrace(e));
                    loggerMsg.addErrorCode("LABEL_INHERIT_NPE_ERROR");
                    loggerMsg.addEvent("oldIndex", GsonUtil.BeanToJson(oldIndex));
                    loggerMsg.addEvent("single_index", GsonUtil.BeanToJson(single_index));
                    loggerMsg.writeEvents();
                    collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                    return;
                } catch (Exception e) {
                    loggerMsg.has_error = true;
                    loggerMsg.addEvent("label inherit error: unexpected exception", CommonUtil.getStackTrace(e));
                    loggerMsg.addErrorCode("LABEL_INHERIT_ERROR");
                    loggerMsg.addEvent("oldIndex", GsonUtil.BeanToJson(oldIndex));
                    loggerMsg.addEvent("single_index", GsonUtil.BeanToJson(single_index));
                    loggerMsg.writeEvents();
                    collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                    return;
                }
            }
            // 写入index的外部存储系统（ES和HBase）
            try {
                // 仅当index未删除或者数据为POiPlatform时写入ES
                if (!single_index.is_deleted() || single_index.getCommon_info().getSource_name().equals(AccessUtil.PoiPlatform)) {
                    esUtil.putIntoES(single_index,region,oldIndex);// 写入ES，支持增量更新
                    /*-------------    更新milvus        ------------*/
                    // pp中未缓存向量则不更新milvus
                    // 存在向量数据时需要更新Milvus向量库
                    if (single_index.getExtra_info().containsKey("pp_vector_list_json")) {
                        loggerMsg.addEvent("milvus_do_update", "");// 记录Milvus更新事件
                        List<Float> vector = GsonUtil.GsonToBean(single_index.getExtra_info().get("pp_vector_list_json"), List.class);
                        MilvusUtil.upsert(region, single_index.getIndex_id(), vector, "", loggerMsg, this.is_test_env);// 插入或者更新向量
                    } else {
                        loggerMsg.addEvent("milvus_no_update", "because pp_vector_list_json is empty");// 无向量更新时记录日志
                    }
                    /*-------------    更新milvus        ------------*/
                }
                // 写入HBase
                hbase.writeToIndexTable(single_index, region, loggerMsg);
            } catch (Exception e) {
                // 处理写入异常
                loggerMsg.has_error = true;
                loggerMsg.addEvent("write res to hbase or es error" + index_id,CommonUtil.getStackTrace(e));
                loggerMsg.addErrorCode(WRITE_TO_INDEX_OR_ES_ERROR);
                loggerMsg.writeEvents();
                collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                return;
            }
            // 记录融合成功日志
            loggerMsg.addEvent("fusion_type",single_pp.getPp_id() + "_" + single_pp.getCommon_info().getSource_name()
                                    + " becomes index itself :" + index_id + "_" +single_index.getCommon_info().getSource_name());
            // 日志：XX数据源的PP独立成为index
            loggerMsg.addEvent("master_pp_id",pp_ids.get(0));
            loggerMsg.addEvent("master_pp_source",single_index.getCommon_info().getSource_name());
            loggerMsg.addErrorCode(is_index_id_null ? "ONE_PP_BECOME_INDEX":"BECOME INDEX ONE MORE TIME");// 错误码：单pp成为index/再次成为index
            loggerMsg.formatted_address = single_index.getFormattedAddress(region_lang_code_mapping.get(single_index.getRegion()));
            loggerMsg.raw_address = single_pp.getRawAddress();
            loggerMsg.writeEvents();
            // 设置控制信息并输出结果
            MqSchema.f0.getMqInfo().getControl_info().getFirstControlFusionSchema().setIndex_id(index_id);
            collector.collect(Tuple4.of(Boolean.TRUE,MqSchema.f0,MqSchema.f1,Boolean.TRUE));
            return;
        }
        /*---------------一条pp_ids成为index-------------*/

        /*-------预备融合结果--------*/
        IndexSchema index = new IndexSchema();
        IndexSchema oldIndex = null;
        try {
            oldIndex = hbase.readFromIndexTable(index_id, region, loggerMsg);
        } catch (Exception e) {
            loggerMsg.has_error = true;
            loggerMsg.addEvent("read old index error", CommonUtil.getStackTrace(e));
            loggerMsg.addErrorCode(READ_OLD_INDEX_ERROR);
            loggerMsg.writeEvents();
            collector.collect(Tuple4.of(Boolean.FALSE, MqSchema.f0, MqSchema.f1,Boolean.FALSE));
            return;
        }
        /*-------预备融合结果--------*/

        /*----------- 处理不需要融合情况-------------*/   //废弃
        if (savedFusionCandidate.getAdd_pp_id() != null && oldIndex != null && !must_fusion_source.contains(source) ){
            // 获取待添加的pp_id
            String add_pp_id = savedFusionCandidate.getAdd_pp_id();
            PPSchema add_pp;
            try {
                // 从HBase读取待添加的pp信息
                add_pp = hbase.readFromPPTable(add_pp_id, region,loggerMsg);
            } catch (Exception e) {
                // 处理pp读取异常
                loggerMsg.has_error = true;
                loggerMsg.addEvent("read pp error", CommonUtil.getStackTrace(e));
                loggerMsg.addErrorCode(READ_PP_IO_ERROR);
                loggerMsg.writeEvents();
                collector.collect(Tuple4.of(Boolean.FALSE, MqSchema.f0, MqSchema.f1,Boolean.FALSE));
                return;
            }
            // 获取坐标主源的ppid和地址主源的ppid
            String master_pp_id = oldIndex.getExtra_info().get("master_pp_id");
            String master_address_pp_id = oldIndex.getExtra_info().getOrDefault("master_address_pp_id","");
            // 条件：新增的pp的地址优先级和坐标优先级均不高于旧index且非别的index的地址主源或者坐标主源
            if (compareAddPPAndOldIndex(add_pp,oldIndex) && !add_pp_id.equals(master_pp_id) && !add_pp_id.equals(master_address_pp_id)){
                // add_pp为null，说明当前index已经包含current_pp_id
                // 未启用
                if(false &&( add_pp_id.equals(master_pp_id) || add_pp_id.equals(master_address_pp_id))){
                    // 主源pp改动，修改index（地址主源或坐标主源）
                    // 同步旧index的地址和POI别名信息到新增PP
                    add_pp.getAddress_info().setRaw_address(oldIndex.getAddress_info().getRaw_address());
                    add_pp.getAddress_info().setAlias_formatted_address(oldIndex.getAddress_info().getAlias_formatted_address());
                    add_pp.getPoi_info().getName_info().setAlias_name(oldIndex.getPoi_info().getName_info().getAlias_name());
                    // 根据主PP类型更新index信息
                    if(add_pp_id.equals(master_pp_id)){
                        // 更新坐标主源
                        oldIndex.setLocation_info(add_pp.getLocation_info());
                        oldIndex.getCommon_info().setConfidence(add_pp.getLocation_info().getCenter().getConfidence());
                        // 同步zipcode相关坐标（如果存在）
                        if (add_pp.getExtra_info().containsKey("zipcode_latlng_mapping_exists")){
                            oldIndex.getExtra_info().put("zipcode_latlng_mapping_exists",add_pp.getExtra_info().get("zipcode_latlng_mapping_exists"));
                            oldIndex.getExtra_info().put("lat_from_zipcode",add_pp.getExtra_info().get("lat_from_zipcode"));
                            oldIndex.getExtra_info().put("lon_from_zipcode",add_pp.getExtra_info().get("lon_from_zipcode"));
                        }
                    }
                    if (add_pp_id.equals(master_address_pp_id)){
                        // 更新地址主源
                        oldIndex.setPoi_info(add_pp.getPoi_info());
                        oldIndex.setAdmin_info(add_pp.getAdmin_info());
                        oldIndex.setAddress_info(add_pp.getAddress_info());
                        oldIndex.setCommon_info(add_pp.getCommon_info());
                        // 同步原始地址和ner结果
                        oldIndex.getExtra_info().put("raw_address",add_pp.getRawAddress());
                        oldIndex.getExtra_info().put("ner_result_json",add_pp.getExtra_info().getOrDefault("ner_result_json",""));
                    }
                    // 更新index调试信息
                    oldIndex.getDebug_info().setMtime(System.currentTimeMillis());
                    oldIndex.getDebug_info().getTrace_id().add(0,trace_id);
                    oldIndex.getExtra_info().put("describe",add_pp.getExtra_info().getOrDefault("describe",""));
                    oldIndex.getExtra_info().put("completeness_type",LabelCompletenessType.label(oldIndex));
                    // 写入更新到ES和HBase
                    try {
                        if (!index.is_deleted()) {
                            esUtil.putIntoES(oldIndex,region,oldIndex); // 写入ES（传入旧index本身，可能用于版本控制）
                            /*-------------    更新milvus        ------------*/
                            // pp中未缓存向量则不更新milvus（仅当存在向量数据时）
                            if (index.getExtra_info().containsKey("pp_vector_list_json")) {
                                loggerMsg.addEvent("milvus_do_update", "");
                                List<Float> vector = GsonUtil.GsonToBean(index.getExtra_info().get("pp_vector_list_json"), List.class);
                                MilvusUtil.upsert(region, index.getIndex_id(), vector, "", loggerMsg, this.is_test_env);
                            } else {
                                loggerMsg.addEvent("milvus_no_update", "because pp_vector_list_json is empty");
                            }
                            /*-------------    更新milvus        ------------*/
                        }

                        hbase.writeToIndexTable(oldIndex, region, loggerMsg);

                    } catch (Exception e) {
                        loggerMsg.has_error = true;
                        loggerMsg.addEvent("write res to hbase or es error" + oldIndex,CommonUtil.getStackTrace(e));
                        loggerMsg.addErrorCode(WRITE_TO_INDEX_OR_ES_ERROR);
                        loggerMsg.writeEvents();
                        collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                        return;
                    }
                    // 记录主pp变更日志
                    loggerMsg.addErrorCode("MASTER_PP_CHANGED");
                    loggerMsg.addEvent("master_pp_id",add_pp.getPp_id());
                    loggerMsg.addEvent("master_pp_source",add_pp.getCommon_info().getSource_name());
                    loggerMsg.addEvent("fusion_type" , "master pp "+ add_pp_id + "_" + add_pp.getCommon_info().getSource_name()
                            + " changed " + oldIndex.getIndex_id() + "_" + oldIndex.getCommon_info().getSource_name()
                            + " which made of " + oldIndex.getExtra_info().get("pp_ids"));
                    loggerMsg.formatted_address = oldIndex.getFormattedAddress(region_lang_code_mapping.get(oldIndex.getRegion()));
                    loggerMsg.raw_address = oldIndex.getExtra_info().get("raw_address");
                    loggerMsg.writeEvents();
                    MqSchema.f0.getMqInfo().getControl_info().getFirstControlFusionSchema().setIndex_id(index_id);
                    collector.collect(Tuple4.of(Boolean.TRUE,MqSchema.f0,MqSchema.f1,Boolean.TRUE));
                    return;
                }else{
                    // 只增加别名
                    Map<String, String> formatted_address = add_pp.getAddress_info().getFormatted_address();
                    for (Map.Entry<String, String> fmt : formatted_address.entrySet()) {
                        oldIndex.getAddress_info().getAlias_formatted_address().add(new InfoSchema.AddressInfo.Value(fmt.getValue(),fmt.getKey()));
                    }
                    // poi才会添加poi别名
                    if (oldIndex.getPlace_type() == 0){
                        Map<String, String> poiName = add_pp.getPoi_info().getName_info().getName();
                        for (Map.Entry<String, String> poi : poiName.entrySet()) {
                            oldIndex.getPoi_info().getName_info().getAlias_name().add(new InfoSchema.PoiInfo.NameInfo.Value(poi.getValue(),poi.getKey()));
                        }
                    }
                    // 添加原始地址：合并新增pp的原始地址到旧index
                    oldIndex.getAddress_info().getRaw_address().addAll(add_pp.getAddress_info().getRaw_address());
                    // 更新pp_ids
                    Set<String> s = new HashSet<>(Arrays.asList(oldIndex.getExtra_info().get("pp_ids").split(",")));
                    s.add(add_pp_id + "_" + add_pp.getCommon_info().getSource_name());
                    // 更新debug_info
                    oldIndex.getExtra_info().put("pp_ids",String.join(",",s));
                    oldIndex.getDebug_info().setMtime(System.currentTimeMillis());
                    oldIndex.getDebug_info().getTrace_id().add(0,trace_id);
                    // 处理polygon字段：轻量化融合时保留polygon信息
                    String newPolygon = add_pp.getExtra_info().getOrDefault("polygon", "");
                    String oldPolygon = oldIndex.getExtra_info().getOrDefault("polygon", "");
                    Boolean is_polygon_updated = false;
                    if (StringUtils.isNotBlank(newPolygon)) {
                        // 新PP有polygon，使用新polygon
                        oldIndex.getExtra_info().put("polygon", newPolygon);
                        loggerMsg.addEvent("polygon_updated", "new_polygon_from_" + add_pp.getPp_id() + "_" + add_pp.getCommon_info().getSource_name());
                        is_polygon_updated = true;
                    } else if (StringUtils.isNotBlank(oldPolygon)) {
                        // 新PP没有polygon，保留旧polygon
                        loggerMsg.addEvent("polygon_kept", "keep_old_polygon");
                        is_polygon_updated = false;
                    } else {
                        // 都没有polygon，设置为空字符串
                        oldIndex.getExtra_info().put("polygon", "");
                        loggerMsg.addEvent("polygon_empty", "no_polygon_available");
                    }
                    // 轻量化融合时处理zipcode：如果旧index是waze且没有zipcode，尝试从新PP获取zipcode
                    if (AccessUtil.Waze.equals(oldIndex.getCommon_info().getSource_name()) && 
                        (oldIndex.getAdmin_info().getZipcode() == null || oldIndex.getAdmin_info().getZipcode().isEmpty())) {
                        if (add_pp.getAdmin_info() != null && add_pp.getAdmin_info().getZipcode() != null) {
                            for (String zipcode : add_pp.getAdmin_info().getZipcode()) {
                                if (StringUtils.isNotBlank(zipcode)) {
                                    oldIndex.getAdmin_info().getZipcode().add(zipcode);
                                    loggerMsg.addEvent("waze_zipcode_fill", "added zipcode: " + zipcode + " from " + add_pp.getCommon_info().getSource_name());
                                    break; // 只添加第一个非空zipcode
                                }
                            }
                        }
                    }
                    // 写入HBase保存变更
                    try {
                        hbase.writeToIndexTable(oldIndex, region,loggerMsg);
                        if (is_polygon_updated) {
                            // 更新es
                            esUtil.putIntoESWithTrace(oldIndex, region, loggerMsg);
                        }
                    } catch (Exception e) {
                        loggerMsg.has_error = true;
                        loggerMsg.addEvent("write res to hbase or es error" + oldIndex,CommonUtil.getStackTrace(e));
                        loggerMsg.addErrorCode(WRITE_TO_INDEX_OR_ES_ERROR);
                        loggerMsg.writeEvents();
                        collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                        return;
                    }
                    // 记录日志
                    loggerMsg.addErrorCode("ONLY ONE ADD TO INDEX");
                    loggerMsg.addEvent("master_pp_id",oldIndex.getExtra_info().get("master_pp_id"));
                    loggerMsg.addEvent("master_pp_source",oldIndex.getCommon_info().getSource_name());
                    loggerMsg.addEvent("fusion_type" , "only one pp "+ add_pp_id + "_" + add_pp.getCommon_info().getSource_name()
                            + " add to " + oldIndex.getIndex_id() + "_" + oldIndex.getCommon_info().getSource_name()
                            + " which made of " + oldIndex.getExtra_info().get("pp_ids"));
                    loggerMsg.formatted_address = oldIndex.getFormattedAddress(region_lang_code_mapping.get(oldIndex.getRegion()));
                    loggerMsg.raw_address = oldIndex.getExtra_info().get("raw_address");
                    loggerMsg.writeEvents();
                    // 设置控制信息并输出结果（False表示未完成完整融合）
                    MqSchema.f0.getMqInfo().getControl_info().getFirstControlFusionSchema().setIndex_id(index_id);
                    collector.collect(Tuple4.of(Boolean.TRUE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                    return;
                }
            }
        }
        /*----------- 处理不需要融合情况-------------*/
        // 设置旧index为删除状态
        index.set_deleted(oldIndex.is_deleted());
        index.setDebug_info(oldIndex.getDebug_info());

        index.setIndex_id(index_id);
        index.getDebug_info().getTrace_id().add(0,trace_id);
        index.getDebug_info().setMtime(System.currentTimeMillis());
        /*-------预备融合结果--------*/

        Map<String,String> extra_info = new HashMap<>();
        /*
         * extra_info
         * key
         *  address_source
         *  location_source
         *  poi_source
         *  pp_ids
         *  completeness_type
         *  pp_not_exist
         */

        /*------------根据pp_ids获取待融合PPs-------------*/
        List<PPSchema> PPs = null;
        try {
            // 从HBase批量读取pp
            // 同时过滤掉返回过程中的null值（可能由pp不存在导致）
            PPs = hbase.readListFromPPTable(pp_ids, region, loggerMsg).stream().filter(Objects::nonNull).collect(Collectors.toList());
        } catch (IOException e) {
            loggerMsg.has_error = true;
            loggerMsg.addEvent("read PP ids error " + pp_ids,CommonUtil.getStackTrace(e));
            loggerMsg.addErrorCode(READ_PP_IO_ERROR);
            loggerMsg.writeEvents();
            collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
            return;
        }
        // 提取存在的pp集合（对比长度是否存在pp缺失）
        Set<String> exist_pp_ids = PPs.stream().map(PPSchema::getPp_id).collect(Collectors.toSet());
        // 检测是否有部分pp未找到（写入日志，流程继续）
        if (PPs.size() < pp_ids.size()){
            Collection not_exist_pp_ids = CollectionUtils.subtract(pp_ids, exist_pp_ids);
            extra_info.put("pp_not_exist",not_exist_pp_ids.toString());
            loggerMsg.addEvent("pp_not_exist",not_exist_pp_ids.toString());
            loggerMsg.addErrorCode(NOT_FIND_SOME_PP);
        }
        // 检查是否完全未找到任何pp（写入日志流程终止）
        if(PPs.size() == 0){
            loggerMsg.has_error = true;
            loggerMsg.addEvent("find no pp data of pp_id_list from pp_table",pp_ids.toString());
            loggerMsg.addErrorCode(FIND_NO_PP_ERROR);
            loggerMsg.writeEvents();
            collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
            return;
        }
        // 提取存在的pp标识
        exist_pp_ids = PPs.stream().map(pp -> pp.getPp_id() + "_" + pp.getCommon_info().getSource_name()).collect(Collectors.toSet());
        // 记录该index下存在的ppids
        extra_info.put("pp_ids",String.join(",",exist_pp_ids));
        loggerMsg.addEvent("fusion_type",extra_info.get("pp_ids") + " merge into " + index_id);
        /*------------根据pp_ids获取待融合PPs-------------*/

        /*------------根据字段-数据源优先级进行融合---------*/

        /*-------------所有都为挖掘源 删除--------------*/
        // 检查index下是否所有pp均为挖掘类数据源（ZipcodeStd/AddressStd/DataMining）
        if (PPs.stream().noneMatch(p -> !p.getCommon_info().getSource_name().equals(AccessUtil.ZipcodeStd) &&
                                !p.getCommon_info().getSource_name().equals(AccessUtil.AddressStd) &&
                                !p.getCommon_info().getSource_name().equals(AccessUtil.DataMining) && 
                                !p.getCommon_info().getSource_name().equals(AccessUtil.PolygonData) && 
                                !p.getCommon_info().getSource_name().equals(AccessUtil.PolygonFill))) {
            try {
                // 标记旧index为删除状态并从es删除
                oldIndex.set_deleted(true);
                esUtil.deleteByIndex(oldIndex);
//                MilvusUtil.delete(region, oldIndex.getIndex_id(), loggerMsg, this.is_test_env);
//                loggerMsg.addEvent("milvus_index_delete_success", "");
                hbase.writeToIndexTable(oldIndex, region, loggerMsg);
            } catch (Exception e) {
                loggerMsg.has_error = true;
                loggerMsg.addEvent("read or write hbase error",CommonUtil.getStackTrace(e));
                loggerMsg.addErrorCode("DELETE INDEX OR ES ERROR");
                loggerMsg.writeEvents();
                collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                return;
            }
            // 记录日志
            loggerMsg.addErrorCode("ALL DATA_MINING DELETE");
            loggerMsg.addEvent("independent data_mining pp","pp_ids = " + pp_ids);// 错误码：全挖掘源删除
            ControlMQSchema.ControlFusionSchema del = new ControlMQSchema.ControlFusionSchema();
            del.setIndex_id(index_id);
            del.setDel_pp_id(savedFusionCandidate.getDel_pp_id());
            del.setReverse_pp_id(savedFusionCandidate.getReverse_pp_id());
            del.setReverse_no_relatioship_pp_id(savedFusionCandidate.getReverse_no_relatioship_pp_id());
            del.setAdd_pp_id(savedFusionCandidate.getAdd_pp_id());
            del.setPp_ids(pp_ids);
            MqSchema.f0.getMqInfo().getControl_info().setFirstControlFusionSchema(null);
            MqSchema.f0.getMqInfo().getControl_info().setSecondControlFusionSchema(del);
            collector.collect(Tuple4.of(Boolean.TRUE,MqSchema.f0,MqSchema.f1,Boolean.TRUE));
            loggerMsg.writeEvents();
            return;
        }
        /*-------------所有都为挖掘源 删除--------------*/
        /*------------根据数据源优先级选择融合目标-------------*/
        // 选择坐标源目标（排除ZipcodeStd数据源，PolygonData数据源，PolygonFill数据源，按优先级排序）
        PPSchema locationTarget = PPs.stream()
                                     .filter(p -> !p.getCommon_info()
                                     .getSource_name()
                                     .equals(AccessUtil.ZipcodeStd) && !p.getCommon_info()
                                     .getSource_name().equals(AccessUtil.PolygonData) && !p.getCommon_info()
                                     .getSource_name().equals(AccessUtil.PolygonFill))
                                     .max(LocationComparator)
                                     .get();
        PPSchema addressTarget;
        // 选择地址源目标（优先排出挖掘类数据源,ZipcodeStd源,PolygonFill源,PolygonData源按优先级排序）（优先选择高质量地址源）
        if (PPs.stream().// 过滤条件：排除挖掘类数据源
                filter(p -> !p.getCommon_info().getSource_name().equals(AccessUtil.DataMining)
                            && !p.getCommon_info().getSource_name().equals(AccessUtil.ZipcodeStd)
                            && !p.getCommon_info().getSource_name().equals(AccessUtil.PolygonFill)
                            && !p.getCommon_info().getSource_name().equals(AccessUtil.PolygonData)
                        )
                    .max(finalComparator)
                    .isPresent()) {// 检查是否存在符合条件的pp（避免空指针）
            // 存在非挖掘源的pp，直接选取最高优先级的作为地址主源
            addressTarget = PPs.stream().filter(p -> !p.getCommon_info().getSource_name().equals(AccessUtil.DataMining)
                            && !p.getCommon_info().getSource_name().equals(AccessUtil.ZipcodeStd)
                            && !p.getCommon_info().getSource_name().equals(AccessUtil.PolygonFill)
                            && !p.getCommon_info().getSource_name().equals(AccessUtil.PolygonData)
                        )
                    .max(finalComparator)
                    .get();
        } else{
            // 无符合条件的pp，放宽条件：仅排除ZipcodeStd源,PolygonFill源（允许DataMining源参与地址主源竞选）
            addressTarget = PPs.stream().filter(p -> !p.getCommon_info().getSource_name().equals(AccessUtil.ZipcodeStd)
                            && !p.getCommon_info().getSource_name().equals(AccessUtil.PolygonFill)
                            && !p.getCommon_info().getSource_name().equals(AccessUtil.PolygonData)
        )
                    .max(finalComparator)
                    .get();
        }
        // 处理地址主源和坐标主源不一致且距离超过200m的情况（以地址源为准）
        if ( locationTarget != addressTarget && // 地址源和坐标源不一致
                !locationTarget.getCommon_info().getSource_name().equals(AccessUtil.DataMining) && // 地址源不是挖掘源
                CommonUtil.calculateDistance4PP(addressTarget,locationTarget) > 200.0) // 距离大于200m
        {
            // 记录错误码，表示地址和坐标源距离超过200米
            loggerMsg.addErrorCode("DISTANCE OVER 200");
            // 记录地址源的经纬度信息到日志
            loggerMsg.addEvent("address lat lon",addressTarget.getLat() + "," + addressTarget.getLng());
            // 记录坐标源的经纬度信息到日志
            loggerMsg.addEvent("location lat lon",locationTarget.getLat() + "," + locationTarget.getLng());
            // 当距离超过200米时，强制让坐标源和地址源统一，以地址源为准
            locationTarget = addressTarget;
        }

        // 合并特殊处理逻辑，一次遍历完成所有数据源类型的检查
        PPSchema zipcode_pp = null;
        PPSchema address_std_pp = null;
        PPSchema vip_mining_pp = null;
        PPSchema poi_platform_pp = null;
        PPSchema parent_child_pp = null;

        // 一次遍历收集所有需要的数据源
        for (PPSchema pp : PPs) {
            String sourceName = pp.getCommon_info().getSource_name();
            if (AccessUtil.ZipcodeStd.equals(sourceName)) {
                zipcode_pp = pp;
            } else if (AccessUtil.AddressStd.equals(sourceName)) {
                address_std_pp = pp;
            } else if (AccessUtil.VipMining.equals(sourceName)) {
                vip_mining_pp = pp;
            } else if (AccessUtil.PoiPlatform.equals(sourceName)) {
                poi_platform_pp = pp;
            } else if (AccessUtil.ParentChild.equals(sourceName)) {
                parent_child_pp = pp;
            }
        }

        // ZipcodeStd 特殊处理（更新邮编信息并重新生成格式化）
        if (zipcode_pp != null) {
            // 清空地址目标对象中的邮编信息
            addressTarget.getAdmin_info().getZipcode().clear();
            // 将找到的ZipcodeStd数据源的邮编信息添加到地址主源中
            addressTarget.getAdmin_info().getZipcode().add(zipcode_pp.getZipcode());
            // 调用方法，根据地址目标对象生成格式化地址和相关信息
            Tuple2<String, String> fmtTuple2 = GenerateFmt.generateFmt(addressTarget);
            // 将生成的格式化地址放入地址目标对象的格式化地址映射中，使用区域对应的预言代码作为键
            addressTarget.getAddress_info().getFormatted_address().put(region_lang_code_mapping.get(region), fmtTuple2.f0);
            // 记录错误码，表示进行了ZipCodeStd的数据源的特殊处理
            loggerMsg.addErrorCode("ZIPCODE STD");
            // 记录参与处理的ZipCodeStd数据源的PPSchema对象的ID到日志
            loggerMsg.addEvent("zipcode_pp", zipcode_pp.getPp_id());
            // 记录地址目标对象新生成的格式化地址到日志
            loggerMsg.addEvent("new_fmt", addressTarget.getFormattedAddress(region_lang_code_mapping.get(region)));
        }

        // Waze 特殊处理：如果主源PP是waze，遍历簇下的所有PP填充zipcode字段
        if (AccessUtil.Waze.equals(addressTarget.getCommon_info().getSource_name())) {
            // 清空地址目标对象中的邮编信息
            addressTarget.getAdmin_info().getZipcode().clear();
            // 一次遍历，优先选择GoogleCrawler的zipcode，否则选择字典序最小pp_id的zipcode
            String googleCrawlerZipcode = null;
            String googleCrawlerSource = null;
            String minPpId = null;
            String minZipcode = null;
            String minSource = null;
            for (PPSchema pp : PPs) {
                if (pp.getAdmin_info() != null && pp.getAdmin_info().getZipcode() != null) {
                    for (String zipcode : pp.getAdmin_info().getZipcode()) {
                        if (StringUtils.isNotBlank(zipcode)) {
                            // 记录GoogleCrawler
                            if (googleCrawlerZipcode == null && AccessUtil.GoogleCrawler.equals(pp.getCommon_info().getSource_name())) {
                                googleCrawlerZipcode = zipcode;
                                googleCrawlerSource = pp.getCommon_info().getSource_name();
                                break; // 找到GoogleCrawler的zipcode就可以终止内层循环
                            }
                            // 记录字典序最小
                            if (minPpId == null || pp.getPp_id().compareTo(minPpId) < 0) {
                                minPpId = pp.getPp_id();
                                minZipcode = zipcode;
                                minSource = pp.getCommon_info().getSource_name();
                            }
                        }
                    }
                    // 如果已经找到GoogleCrawler的zipcode，可以提前终止外层循环
                    if (googleCrawlerZipcode != null) {
                        break;
                    }
                }
            }
            String selectedZipcode = googleCrawlerZipcode != null ? googleCrawlerZipcode : minZipcode;
            String selectedSource = googleCrawlerZipcode != null ? googleCrawlerSource : minSource;
            // 如果找到了zipcode，添加到地址主源中
            if (selectedZipcode != null) {
                addressTarget.getAdmin_info().getZipcode().add(selectedZipcode);
                // 重新生成格式化地址
                Tuple2<String, String> fmtTuple2 = GenerateFmt.generateFmt(addressTarget);
                addressTarget.getAddress_info().getFormatted_address().put(region_lang_code_mapping.get(region), fmtTuple2.f0);
                // 记录错误码和日志信息
                loggerMsg.addErrorCode("WAZE ZIPCODE FILL");
                loggerMsg.addEvent("waze_zipcode_fill", "selected zipcode: " + selectedZipcode + " from " + selectedSource);
                loggerMsg.addEvent("new_fmt", addressTarget.getFormattedAddress(region_lang_code_mapping.get(region)));
            }
        }

        // address_std 特殊处理 ad3
        if (address_std_pp != null) {
            // 将找到的AddressStd数据源的Ad3信息设置到地址主源的对应位置
            addressTarget.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_std_pp.getAdmin3());
            // 调用方法生成格式化地址
            Tuple2<String, String> fmtTuple2 = GenerateFmt.generateFmt(addressTarget);
            // 同上
            addressTarget.getAddress_info().getFormatted_address().put(region_lang_code_mapping.get(region), fmtTuple2.f0);
            loggerMsg.addErrorCode("ADDRESS STD");
            loggerMsg.addEvent("address_std_pp", address_std_pp.getPp_id());
            loggerMsg.addEvent("new_fmt", addressTarget.getFormattedAddress(region_lang_code_mapping.get(region)));
        }

        // VipMining
        if (vip_mining_pp != null) {
            // 将地址主源设置为PPs中源为VipMining的任意一个PP对象
            addressTarget = vip_mining_pp;
            // 将坐标主源设置为PPs中源为VipMining的任意一个PP对象
            locationTarget = vip_mining_pp;
        }

        if (poi_platform_pp != null) {
            // 将地址主源设置为PPs中源为PoiPlatform的任意一个PP对象
            addressTarget = poi_platform_pp;
            // 将坐标主源设置为PPs中源为PoiPlatform的任意一个PP对象
            locationTarget = poi_platform_pp;
        }

        // 父子点特殊处理
        if (parent_child_pp != null) {
            // 将地址主源设置为PPs中源为父子点的任意一个PP对象
            addressTarget = parent_child_pp;
            // 将坐标主源设置为PPs中父子点的任意一个PP对象
            locationTarget = parent_child_pp;
        }
        // 此处实际为融合优先级，谁的处理靠后谁的优先级会更高（因为靠后的处理会覆盖靠前的）

        // 将坐标主源的位置信息设置到地址主源中
        addressTarget.setLocation_info(locationTarget.getLocation_info());
        // VN特殊处理
        if (region.equals(Region.VN) && locationTarget.getCommon_info().getSource_name().equals(AccessUtil.DataMining)) {
            addressTarget = processVNAdminSpecial(locationTarget, addressTarget, loggerMsg);
        }
        // 往extra_info中添加一堆信息
        extra_info.put("master_pp_id", locationTarget.getPp_id());
        extra_info.put("master_pp_source", locationTarget.getCommon_info().getSource_name());

        loggerMsg.addEvent("master_pp_id", locationTarget.getPp_id());
        loggerMsg.addEvent("master_pp_source", locationTarget.getCommon_info().getSource_name());

        extra_info.put("master_address_pp_id",addressTarget.getPp_id());
        extra_info.put("master_address_pp_source",addressTarget.getCommon_info().getSource_name());
        extra_info.put("is_desc", addressTarget.getExtra_info().getOrDefault("is_desc",""));
        extra_info.put("desc_detail", addressTarget.getExtra_info().getOrDefault("desc_detail",""));
        extra_info.put("admin_division_1_confidence",addressTarget.getExtra_info().getOrDefault("admin_division_1_confidence","-1.0"));
        extra_info.put("admin_division_2_confidence",addressTarget.getExtra_info().getOrDefault("admin_division_2_confidence","-1.0"));
        extra_info.put("admin_division_3_confidence",addressTarget.getExtra_info().getOrDefault("admin_division_3_confidence","-1.0"));

        loggerMsg.addEvent("master_address_pp_id", addressTarget.getPp_id());
        loggerMsg.addEvent("master_address_pp_source", addressTarget.getCommon_info().getSource_name());

        extra_info.put("raw_address", addressTarget.getRawAddress());
        extra_info.put("ner_result_json", addressTarget.getExtra_info().getOrDefault("ner_result_json",""));
        // 将地址主源的坐标置信度放入extra_info中
        extra_info.put("ods_confidence", String.valueOf(addressTarget.getCommon_info().getConfidence()));

        // 修改polygon处理逻辑：遍历整个簇，找到polygon字段并确定唯一性
        String selectedPolygon = selectBestPolygonFromCluster(PPs, addressTarget, loggerMsg);
        extra_info.put("polygon", selectedPolygon);

        // 坐标主源的extra_info中包含latlng_from_zipcode字段
        if (locationTarget.getExtra_info().containsKey("latlng_from_zipcode")){
            // 取出对应信息放入extra_info中
            extra_info.put("latlng_from_zipcode",locationTarget.getExtra_info().get("latlng_from_zipcode"));
            extra_info.put("lat_from_zipcode",locationTarget.getExtra_info().get("lat_from_zipcode"));
            extra_info.put("lng_from_zipcode",locationTarget.getExtra_info().get("lng_from_zipcode"));
        }
        // 地址主源的extra_info中包含zipcode_std_updated字段
        if (addressTarget.getExtra_info().containsKey("zipcode_std_updated")){
            // 取出对应信息放入extra_info中
            extra_info.put("zipcode_std_updated",addressTarget.getExtra_info().get("zipcode_std_updated"));
        }
        /*------------根据字段-数据源优先级进行融合---------*/

        /*------------     添加alias依赖     -----------*/
        // 初始化alias_formatted_address、alias_poi_name、raw_addresses列表
        Set<InfoSchema.AddressInfo.Value> alias_formatted_address = new HashSet<>();
        Set<InfoSchema.PoiInfo.NameInfo.Value> alias_poi_name = new HashSet<>();
        Set<InfoSchema.AddressInfo.Value> raw_addresses = new HashSet<>();
        // 遍历PPs列表中的每个PP对象
        PPs.forEach(pp -> {
            // 获取当前PP的格式化地址
            Map<String, String> formatted_address = pp.getAddress_info().getFormatted_address();
            // 非主源PP将各项指标加入别名列表中
            formatted_address.forEach((key, value) -> alias_formatted_address.add(new InfoSchema.AddressInfo.Value(value, key)));
            if (pp.getPlace_type() == 0){
                Map<String, String> poiName = pp.getPoi_info().getName_info().getName();
                poiName.forEach((key, value) -> alias_poi_name.add(new InfoSchema.PoiInfo.NameInfo.Value(value, key)));
            }
            // 将PP的raw_address添加到raw_address集合中
            raw_addresses.addAll(pp.getAddress_info().getRaw_address());
        });
        // set各个别名列表
        addressTarget.getAddress_info().setAlias_formatted_address(alias_formatted_address);
        addressTarget.getPoi_info().getName_info().setAlias_name(alias_poi_name);
        addressTarget.getAddress_info().setRaw_address(raw_addresses);
        /*------------     添加alias依赖     -----------*/

        /*-------------    根据target设置index数据 -----------*/
        // 根据各主源设置index信息
        index.set_deleted(addressTarget.is_deleted());
        index.setAddress_info(addressTarget.getAddress_info());
        index.setAdmin_info(addressTarget.getAdmin_info());
        index.setCommon_info(addressTarget.getCommon_info());
        index.setLocation_info(addressTarget.getLocation_info());
        index.setPoi_info(addressTarget.getPoi_info());
        index.setPlace_type(addressTarget.getPlace_type());
        index.setExtra_info(extra_info);
        //confidence 是坐标置信度
        index.getCommon_info().setConfidence(locationTarget.getCommon_info().getConfidence());
        /*-------------    根据target设置index数据 -----------*/

        /*-------------    地址完整度重新打标     ------------*/
        // 设置describe字段
        index.getExtra_info().put("describe",addressTarget.getExtra_info().getOrDefault("describe",""));
        // 对index的置信度重新打标
        index.getExtra_info().put("completeness_type",LabelCompletenessType.label(index));
        /*-------------    地址完整度重新打标     -----------*/

        /*-------------    向量缓存写入     -----------*/
        // 如果存在向量缓存
        if (addressTarget.getExtra_info().containsKey("pp_vector_list_json")){
            // 写入index的extra_info中
            index.getExtra_info().put("pp_vector_list_json", addressTarget.getExtra_info().get("pp_vector_list_json"));
        }
        loggerMsg.addEvent("pp_vector_list_json_not_exist", "");
        /*-------------    向量缓存写入     -----------*/

        // 说明拆除的是子poi，需要处理父poi index
        // 如果index对象的数据源不是ParentChild，而旧index对象的数据源是ParentChild，并且旧index对象的额外信息中包含parent_id字段
        // 实际未运行？
        if (!index.getCommon_info().getSource_name().equals(AccessUtil.ParentChild)
                &&  oldIndex.getCommon_info().getSource_name().equals(AccessUtil.ParentChild)
                && oldIndex.getExtra_info().containsKey("parent_id")){
            // 从旧index的extra_info字段获取父POI的ID
            loggerMsg.addEvent("remove child,need to change parent","parent index_id:"+oldIndex.getExtra_info().get("parent_id"));
            String parent_poi_id = oldIndex.getExtra_info().get("parent_id");
            IndexSchema parent_poi;
            try {
                // 从HBase中读取父POI的index
                parent_poi = hbase.readFromIndexTable(parent_poi_id,region,loggerMsg);
            } catch (Exception e) {
                // 日志记录
                loggerMsg.has_error = true;
                loggerMsg.addEvent("read or write hbase error",CommonUtil.getStackTrace(e));
                loggerMsg.addErrorCode("READ PARENT POI INDEX ERROR");
                loggerMsg.writeEvents();
                // 收集处理结果标记为失败，并返回
                collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                return;
            }
            // 如果父POI的extra_info的额外信息中包含child_ids字段
            if (parent_poi.getExtra_info().containsKey("child_ids")){
                loggerMsg.addEvent("origin child_ids",parent_poi.getExtra_info().get("child_ids"));
                Type type = new TypeToken<ArrayList<ArrayList<String>>>(){}.getType();
                ArrayList<ArrayList<String>> child_ids = new Gson().fromJson(parent_poi.getExtra_info().get("child_ids"), type);
                List<ArrayList<String>> filter_child_ids = child_ids.stream().filter(ele -> !ele.get(0).equals(index_id)).collect(Collectors.toList());
                if (filter_child_ids.size() == 0) parent_poi.getExtra_info().remove("child_ids");
                else parent_poi.getExtra_info().put("child_ids",GsonUtil.BeanToJson(filter_child_ids));
                loggerMsg.addEvent("current child_ids",parent_poi.getExtra_info().get("child_ids"));
                try {
                    // 将更新后的父POI信息写入HBase
                    hbase.writeToIndexTable(parent_poi, region, loggerMsg);
                    ControlMessage clonecontrolMessage = MqSchema.f0.clone();
                    clonecontrolMessage.getMqInfo().setControl_info(new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(parent_poi_id)));
                    collector.collect(Tuple4.of(Boolean.TRUE,clonecontrolMessage,MqSchema.f1,Boolean.TRUE));
                } catch (Exception e) {
                    // 日志记录
                    loggerMsg.has_error = true;
                    loggerMsg.addEvent("write res to hbase or es error" + parent_poi.getIndex_id(),CommonUtil.getStackTrace(e));
                    loggerMsg.addErrorCode(WRITE_TO_INDEX_OR_ES_ERROR);
                    loggerMsg.writeEvents();
                    collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
                    return;
                }
            }
        }

        /*-------------    更新hbase、es        ------------*/
        // 调用方法，让新index继承旧index的标记信息
        try {
            label_inherit(oldIndex,index,lang_code,message_type,add_pp_id1,loggerMsg);//继承旧标记
            parentwithchild_inherit(oldIndex,index,lang_code,message_type,add_pp_id1,loggerMsg); // 继承父子点
        } catch (NullPointerException e) {
            loggerMsg.has_error = true;
            loggerMsg.addEvent("label inherit error: null pointer exception", CommonUtil.getStackTrace(e));
            loggerMsg.addErrorCode("LABEL_INHERIT_NPE_ERROR");
            loggerMsg.addEvent("oldIndex", GsonUtil.BeanToJson(oldIndex));
            loggerMsg.addEvent("index", GsonUtil.BeanToJson(index));
            loggerMsg.writeEvents();
            collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
            return;
        } catch (Exception e) {
            loggerMsg.has_error = true;
            loggerMsg.addEvent("label inherit error: unexpected exception", CommonUtil.getStackTrace(e));
            loggerMsg.addErrorCode("LABEL_INHERIT_ERROR");
            loggerMsg.addEvent("oldIndex", GsonUtil.BeanToJson(oldIndex));
            loggerMsg.addEvent("index", GsonUtil.BeanToJson(index));
            loggerMsg.writeEvents();
            collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
            return;
        }
        boolean is_update_parent_child_relation = false;
        // 如果修改的是子点的short_name，则需要再次覆盖防止继承旧的short_name
        if (index.getCommon_info().getSource_name().equals(AccessUtil.ParentChild) && index.getExtra_info().containsKey("short_name")){
            index.getExtra_info().put("short_name",addressTarget.getExtra_info().get("short_name"));
        }
        // 针对父子点修改的处理：如若修改的是子点extra_info中的short_name字段，则需要更新父点extra_info中的child_name字段
        if (index.getCommon_info().getSource_name().equals(AccessUtil.ParentChild) && index.getExtra_info().containsKey("short_name")){
            // 提取子点extra_info中的short_name字段
            String short_name = index.getExtra_info().getOrDefault("short_name","");
            // 提取子点index_id
            String child_index_id = index.getIndex_id();
            // 提取父点index_id中的parent_id字段
            String parent_id = index.getExtra_info().getOrDefault("parent_id","");
            try {
                IndexSchema parent_poi = hbase.readFromIndexTable(parent_id,region,loggerMsg);
                // 提取父点extra_info中的child_ids字段
                if (parent_poi.getExtra_info().containsKey("child_ids")){
                    // 提取父点extra_info中的child_ids字段
                    String child_ids = parent_poi.getExtra_info().get("child_ids");
                    // 为什么不使用GsonUtil.GsonToBean(child_ids, List.class)？
                    // ArrayList<ArrayList<String>> child_ids_list = GsonUtil.GsonToBean(child_ids, List.class);
                    // Java的泛型擦除会让编译器只知道List,会解析成List<Object>,而不知道具体的泛型类型ArrayList<ArrayList<String>>
                    // 此时虽然不会报错，但是运行时会报错，因为List<Object>无法转换为ArrayList<ArrayList<String>>
                    // 因此需要使用TypeToken来获取具体的泛型类型
                    Type type = new TypeToken<ArrayList<ArrayList<String>>>(){}.getType();
                    ArrayList<ArrayList<String>> child_ids_list = new Gson().fromJson(child_ids, type);
                    for (ArrayList<String> child_id : child_ids_list){
                        // 找出列表中子点对应的short_name,如果和更新后的子点的short_name不一致，则对列表进行更新
                        // 不使用！=，！=是比较地址对象，而不是内容
                        if (child_id.get(0).equals(child_index_id)&&(!child_id.get(1).equals(short_name))){
                            child_id.set(1,short_name);
                            break;
                        }
                    }
                    String new_child_ids = new Gson().toJson(child_ids_list);
                    parent_poi.getExtra_info().put("child_ids",new_child_ids);
                    try {
                        // 更新父点的index信息到HBase和ES
                        hbase.writeToIndexTable(parent_poi,region,loggerMsg);
                        esUtil.putIntoESWithTrace(parent_poi,region,loggerMsg);
                        loggerMsg.addEvent("update parent_poi child_ids success","parent_id:"+parent_id);
                        loggerMsg.addEvent("new_child_ids",new_child_ids);
                        loggerMsg.writeEvents();
                    } catch (Exception e) {
                        if(!is_update_parent_child_relation){
                            is_update_parent_child_relation = true;
                            loggerMsg.notifyPoiPlatformPipelineFusionFailed("update failed");
                        }
                        loggerMsg.has_error = true;
                        loggerMsg.addEvent("write to es or hbase error",CommonUtil.getStackTrace(e));
                        loggerMsg.addErrorCode("WRITE PARENT POI INDEX ERROR");
                        loggerMsg.writeEvents();
                    }
                }
            } catch (Exception e) {
                if(!is_update_parent_child_relation){
                    is_update_parent_child_relation = true;
                    loggerMsg.notifyPoiPlatformPipelineFusionFailed("update failed");
                }
                loggerMsg.has_error = true;
                loggerMsg.addEvent("read or write hbase error",CommonUtil.getStackTrace(e));
                loggerMsg.addErrorCode("READ PARENT POI INDEX ERROR");
                loggerMsg.writeEvents();
            }
        }
        try {
            // 如果index未被标记为删除，或者其数据源为PoiPlatform
            if (!index.is_deleted() || index.getCommon_info().getSource_name().equals(AccessUtil.PoiPlatform)) {
                // 将index对象信息写入ES
                esUtil.putIntoES(index,region,oldIndex);
                /*-------------    更新milvus        ------------*/
                // pp中未缓存向量则不更新milvus
                if (index.getExtra_info().containsKey("pp_vector_list_json")) {
                    loggerMsg.addEvent("milvus_do_update", "");
                    List<Float> vector = GsonUtil.GsonToBean(index.getExtra_info().get("pp_vector_list_json"), List.class);
                    MilvusUtil.upsert(region, index.getIndex_id(), vector, "", loggerMsg, this.is_test_env);
                } else {
                    loggerMsg.addEvent("milvus_no_update", "because pp_vector_list_json is empty");
                }
                /*-------------    更新milvus        ------------*/
            }
            // 将index信息写入HBase
            hbase.writeToIndexTable(index, region, loggerMsg);
            if (!is_update_parent_child_relation){
                loggerMsg.notifyPoiPlatformPipelineFusionSucceed("update success");
            }
        } catch (Exception e) {
            if(!is_update_parent_child_relation){
                is_update_parent_child_relation = true;
                loggerMsg.notifyPoiPlatformPipelineFusionFailed("update failed");
            }
            loggerMsg.has_error = true;
            loggerMsg.addEvent("write res to hbase or es error" + index.getIndex_id(),CommonUtil.getStackTrace(e));
            loggerMsg.addErrorCode(WRITE_TO_INDEX_OR_ES_ERROR);
            loggerMsg.writeEvents();
            collector.collect(Tuple4.of(Boolean.FALSE,MqSchema.f0,MqSchema.f1,Boolean.FALSE));
            return;
        }
        /*-------------    更新hbase、es        ------------*/
        // 融合完成写入日志
        loggerMsg.addErrorCode("NORMAL FUSION");
        loggerMsg.formatted_address = index.getFormattedAddress(region_lang_code_mapping.get(oldIndex.getRegion()));
        loggerMsg.raw_address = addressTarget.getRawAddress();
        loggerMsg.writeEvents();
        MqSchema.f0.getMqInfo().getControl_info().getFirstControlFusionSchema().setIndex_id(index_id);
        collector.collect(Tuple4.of(Boolean.TRUE,MqSchema.f0,MqSchema.f1,Boolean.TRUE));
    }
    
    /**
     * 从整个簇中选择最佳的polygon字段
     * 优先级策略：
     * 1. 优先选择非空且非空字符串的polygon
     * 2. 优先选择来自高质量数据源的polygon（如PoiPlatform）
     * 3. 如果多个PP都有polygon，优先选择addressTarget的polygon
     * 4. 如果都没有，返回空字符串
     */
    private String selectBestPolygonFromCluster(List<PPSchema> PPs, PPSchema addressTarget, TraceMsg loggerMsg) {
        // 收集所有非空的polygon
        List<String> validPolygons = new ArrayList<>();
        
        for (PPSchema pp : PPs) {
            String polygon = pp.getExtra_info().getOrDefault("polygon", "");
            if (StringUtils.isNotBlank(polygon)) {
                validPolygons.add(polygon);
            }
        }
        
        // 如果没有找到任何polygon，返回空字符串
        if (validPolygons.isEmpty()) {
            loggerMsg.addEvent("selected_polygon", "no_polygon_found_in_cluster");
            return "";
        }
        // 记录找到的polygon信息
        loggerMsg.addEvent("found_polygons_count", String.valueOf(validPolygons.size()));
        
        // 如果只有一个polygon，直接返回
        if (validPolygons.size() == 1) {
            // 找到对应的PP来记录来源信息
            for (PPSchema pp : PPs) {
                String polygon = pp.getExtra_info().getOrDefault("polygon", "");
                if (StringUtils.isNotBlank(polygon)) {
                    loggerMsg.addEvent("selected_polygon", "single polygon from " + pp.getPp_id() + "_" + pp.getCommon_info().getSource_name());
                    break;
                }
            }
            return validPolygons.get(0);
        }
        
        // 多个polygon时，优先选择addressTarget的polygon
        String addressTargetPolygon = addressTarget.getExtra_info().getOrDefault("polygon", "");
        if (StringUtils.isNotBlank(addressTargetPolygon)) {
            loggerMsg.addEvent("selected_polygon", "addressTarget polygon selected");
            return addressTargetPolygon;
        }
        
        // 如果addressTarget没有polygon，优先选择来自高质量数据源的polygon
        for (int i = 0; i < PPs.size(); i++) {
            PPSchema pp = PPs.get(i);
            String polygon = pp.getExtra_info().getOrDefault("polygon", "");
            if (StringUtils.isNotBlank(polygon)) {
                String sourceName = pp.getCommon_info().getSource_name();
                // 优先选择指定数据源
                if (AccessUtil.PolygonFill.equals(sourceName)) {
                    loggerMsg.addEvent("selected_polygon", "high_priority_source " + pp.getPp_id() + "_" + sourceName);
                    return polygon;
                }
                if (AccessUtil.PolygonData.equals(sourceName)) {
                    loggerMsg.addEvent("selected_polygon", "high_priority_source " + pp.getPp_id() + "_" + sourceName);
                    return polygon;
                }
            }
        }
        
        // 如果都没有高质量数据源，按pp_id字典序选择polygon
        // 找到字典序最小的pp_id对应的polygon
        // 此时selectedPP一定不为null，因为前面已经确认validPolygons不为空
        PPSchema selectedPP = null;
        for (PPSchema pp : PPs) {
            String polygon = pp.getExtra_info().getOrDefault("polygon", "");
            if (StringUtils.isNotBlank(polygon)) {
                if (selectedPP == null || pp.getPp_id().compareTo(selectedPP.getPp_id()) < 0) {
                    selectedPP = pp;
                }
            }
        }
        
        // 此时selectedPP一定不为null，因为前面已经确认validPolygons不为空
        loggerMsg.addEvent("selected_polygon", "lexicographic_order " + selectedPP.getPp_id() + "_" + selectedPP.getCommon_info().getSource_name());
        return selectedPP.getExtra_info().get("polygon");
    }

    // VNAdmin特殊处理
    /**
    * VNAdmin特殊处理
    * 如果该Index的坐标主源为Datamining
    * 使用Dataming的坐标进行Rgc
    * 使用Rgc结果更新地址主源
    * 包括重新生成fmt、admins等
    */
    private PPSchema processVNAdminSpecial(PPSchema locationTarget, PPSchema addressTarget, TraceMsg loggerMsg) {
        PPSchema modifiedAddressTarget = addressTarget;
        // 如果地址主源不是VN地区或者坐标主源不是Datamining，直接返回原地址主源
        if ((!modifiedAddressTarget.getRegion().equals(Region.VN))||(!locationTarget.getCommon_info().getSource_name().equals(AccessUtil.DataMining))) {
            return modifiedAddressTarget;
        }
        // 使用Datamining的坐标进行Rgc

        // 先检查坐标是否为空
        try{
            if ("0.0".equals(locationTarget.getLat()) || "0.0".equals(locationTarget.getLng())) {
                loggerMsg.addErrorCode("VN SPECIAL PROCESS LATITUDE OR LONGITUDE IS NULL");
                loggerMsg.addEvent("VN SPECIAL PROCESS LATITUDE OR LONGITUDE IS NULL", GsonUtil.BeanToJson(locationTarget));
                loggerMsg.writeEvents();
                return modifiedAddressTarget;
            }
        }catch (Exception e){
            loggerMsg.has_error = true;
            loggerMsg.addEvent("error msg", CommonUtil.getStackTrace(e));
            loggerMsg.writeEvents();
            return modifiedAddressTarget;
        }

        // 调用RgcUtil.Rgc对Datamining的坐标进行Rgc
        double lat;
        double lon;
        try {
            lat = Double.parseDouble(locationTarget.getLat());
            lon = Double.parseDouble(locationTarget.getLng());
        } catch (NumberFormatException e) {
            loggerMsg.has_error = true;
            loggerMsg.addErrorCode("VN SPECIAL PROCESS INVALID COORDINATE FORMAT");
            loggerMsg.addEvent("VN SPECIAL PROCESS INVALID COORDINATE FORMAT", CommonUtil.getStackTrace(e));
            loggerMsg.addEvent("coordinate", "latitude = " + locationTarget.getLat() + " longitude = " + locationTarget.getLng());
            loggerMsg.writeEvents();
            return modifiedAddressTarget;
        }
        // 准备Rgc入参（此处写死为VN地区）
        RgcInput rgcInput = new RgcInput(lon, lat, Region.VN, "en", 4);
        RgcOutPut rgcOutPut = null;
        try {
            rgcOutPut = Rgc(rgcInput);
            loggerMsg.addEvent("VN SPECIAL PROCESS CALL RGC RESULT", GsonUtil.BeanToJson(rgcOutPut));
            if (rgcOutPut != null && rgcOutPut.hasError) {
                loggerMsg.has_error = true;
                loggerMsg.addErrorCode("VN SPECIAL PROCESS CALL RGC ERROR");
                loggerMsg.addEvent("coordinate", "latitude = " + lat + " longitude = " + lon);
                return modifiedAddressTarget;
            }
        } catch (Exception e) {
            loggerMsg.has_error = true;
            loggerMsg.addErrorCode("VN SPECIAL PROCESS CALL RGC ERROR");
            loggerMsg.addEvent("VN SPECIAL PROCESS CALL RGC ERROR",e.toString());
            loggerMsg.addEvent("coordinate","latitude = " + lat + " longitude = " + lon);
            return modifiedAddressTarget;
        }
        String admin_division_1_rgc = "";
        String admin_division_2_rgc = "";
        String admin_division_3_rgc = "";// 无脑置为空
        // 获取Rgc结果
        if (rgcOutPut != null && rgcOutPut.getDivision_info_list() != null 
                && rgcOutPut.getDivision_info_list().size() > 2) {
            RgcOutPut.Division division1 = rgcOutPut.getDivision_info_list().get(1);
            RgcOutPut.Division division2 = rgcOutPut.getDivision_info_list().get(2);
            if (division1 != null && division1.getDivision_name() != null) {
                admin_division_1_rgc = division1.getDivision_name();
            }
            if (division2 != null && division2.getDivision_name() != null) {
                admin_division_2_rgc = division2.getDivision_name();
            }
        }
        // 判断Rgc结果是否有效
        if ("".equals(admin_division_1_rgc) || "".equals(admin_division_2_rgc)) {
            return modifiedAddressTarget;
        }
        // 使用Rgc结果更新地址主源（相同的话相当于没更新，不相同直接覆盖）
        modifiedAddressTarget.getExtra_info().put("admin_division_1", admin_division_1_rgc);
        modifiedAddressTarget.getExtra_info().put("admin_division_2", admin_division_2_rgc);
        modifiedAddressTarget.getExtra_info().put("admin_division_3", admin_division_3_rgc);
        // 同时更新admin_info中的admin信息，保持数据一致性
        modifiedAddressTarget.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(admin_division_1_rgc);
        modifiedAddressTarget.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(admin_division_2_rgc);
        modifiedAddressTarget.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(admin_division_3_rgc);
        // 更新fmt和pfmt
        Tuple2<String, String> fmtTuple2 = GenerateFmt.generateFmt(modifiedAddressTarget);
        modifiedAddressTarget.getAddress_info().getFormatted_address().put(Region.VN, fmtTuple2.f0);
        modifiedAddressTarget.getAddress_info().getPartial_formatted_address().put(Region.VN, fmtTuple2.f1);
        loggerMsg.addEvent("VN SPECIAL PROCESS UPDATE FMT AND PFM SUCCESS", GsonUtil.BeanToJson(modifiedAddressTarget));
        return modifiedAddressTarget;
    }
}
