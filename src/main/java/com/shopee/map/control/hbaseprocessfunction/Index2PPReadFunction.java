package com.shopee.map.control.hbaseprocessfunction;

import com.shopee.map.control.Control;
import com.shopee.map.control.ControlConfig;
import com.shopee.map.control.ControlConst;
import com.shopee.map.control.ControlMessage;
import com.shopee.map.schema.*;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import com.shopee.map.utils.HbaseUtil;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Table;

import java.io.IOException;
import java.sql.Array;
import java.util.*;
import java.util.stream.Collectors;

import static com.shopee.map.control.Control.LOGGER;

public class Index2PPReadFunction extends ProcessFunction<Tuple3<ControlMessage, String,String>, Tuple3<ControlMessage, String, String>> {
    private Connection con;
    private Table table;
    private String tableName;
    private Map<String, String> hbaseIndex2ppTableNameForRegion;

    private Boolean hbaseSplitTableEnable;

    private String columnFamily;

    private String column;

    @Override
    public void processElement(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, ProcessFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>>.Context context, Collector<Tuple3<ControlMessage, String, String>> collector) throws Exception {
        Tuple3<ControlMessage, String, String> res;
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        String controlType = controlMessageStringStringTuple3.f2;

        String region = traceMsg.getRegion();
        Tuple2<Table, String> createTableRes = HbaseUtil.createTable(hbaseIndex2ppTableNameForRegion, tableName, hbaseSplitTableEnable, region, con);
        table = createTableRes.f0;
        traceMsg.addEvent("hbase_index2pps_table_name",createTableRes.f1);

        switch (controlType){
            case "update_no_aggregate":
                res = processElementUpdateNoAggregate(controlMessageStringStringTuple3);
                if (res != null) {collector.collect(res);}
                break;
            case "hot_fix_update":
            case "hot_fix_delete":
            case "split":
                // split场景和hot_fix_update场景处理逻辑基本一致（读取关系流程中）
                // hot_fix_delete场景和hot_fix_update场景处理逻辑基本一致（读取关系流程中）
                res = processElementHotFixUpdate(controlMessageStringStringTuple3,controlType);
                if (res != null) collector.collect(res);
                break;
            case "merge":
                res = processElementMerge(controlMessageStringStringTuple3);
                if (res != null) collector.collect(res);
                break;
            case "aggregate_without_indexid_relation_first":
                // 聚合无index_id输出，且在关系库中检索不到，初次聚合
                res = processElementAggregateWithoutIndexidAggregateFirst(controlMessageStringStringTuple3);
                if (res != null) collector.collect(res);
                break;
            case "aggregate_without_indexid_relation_before":
                // 聚合无index_id输出，但在关系库中可以检索到，需要依据关系库的关系确认继承关系or拆删关系
                ArrayList<Tuple3<ControlMessage, String, String>> resT = processElementAggregateWithoutIndexidAggregateBefore(controlMessageStringStringTuple3);
                if (resT != null){
                    for(Tuple3<ControlMessage, String, String> ele:resT){
                        if (ele != null){
                            collector.collect(ele);
                        }
                    }
                }
                break;

            case "aggregate_with_same_index":
                res = processElementAggregateWithSameIndex(controlMessageStringStringTuple3);
                if (res != null){
                    collector.collect(res);
                }
                break;
            case "aggregate_first":
                res = processElementAggregatefirst(controlMessageStringStringTuple3);
                if (res != null){
                    collector.collect(res);
                }
                break;
            case "aggregate_with_diff_index":
                //处理逻辑：聚合后的indexid增加新pp->融合，关系中的index_id踢出pp->融合
                ControlMQSchema controlMQInfo;
                String priority = controlMessageStringStringTuple3.f1;
                String rawMsg = GsonUtil.BeanToJson(mqInfo);
                String ppId = mqInfo.getAggregate_info().getPp_id();
                String aggregateindexId = mqInfo.getAggregate_info().getIndex_id();
                String relationindexId = mqInfo.getControl_info().getFirstControlFusionSchema().getIndex_id();
                String aggregatehbaseInfo;
                try{
                    aggregatehbaseInfo = HbaseUtil.getRowkey(table, aggregateindexId, columnFamily, column);
                }
                catch (Exception e){
                    ControlConst.traceLog(traceMsg,"aggregate_with_diff_index read index error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
                    return;
                }
                traceMsg.addEvent("aggregate aggregate_with_diff_index Index2PPReadFunction","aggregatehbaseInfo:"+aggregatehbaseInfo);
                String relationhbaseInfo;
                try {
                    relationhbaseInfo = HbaseUtil.getRowkey(table, relationindexId, columnFamily, column);
                }
                catch (Exception e){
                    ControlConst.traceLog(traceMsg,"aggregate_with_diff_index read index error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
                    return;
                }
                traceMsg.addEvent("aggregate aggregate_with_diff_index Index2PPReadFunction","relationhbaseInfo:"+relationhbaseInfo);
                if (relationhbaseInfo == null){
                    //relationhbaseInfo==null为异常
                    ControlConst.traceLog(traceMsg,"aggregate aggregate_with_diff_index Index2PPReadFunction error","relationhbaseInfo is null",ControlConst.AGGREGATE_FIND_PPIDS_ERROR);
                }
                else {
                    // relation index_id处理逻辑
                    Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(relationhbaseInfo, Index2PPSchema.class);
                    List<String> ppIdList = index2PPInfo.getPp_id_list();

                    if (ppId.endsWith(AccessUtil.ParentChild)){
                        traceMsg.addEvent("ppid endwith parentwithchild,inherit the original relationship","ppid:"+ppId);
                        controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(relationindexId,ppIdList,null,null,ppId));
                        mqInfo.setControl_info(controlMQInfo);
                        controlMessage.setMqInfo(mqInfo);
                        controlMessage.setTraceMsg(traceMsg);
                        collector.collect(new Tuple3<>(controlMessage, priority, relationhbaseInfo));
                    }
                    else {
                        ppIdList.remove(ppId);
                        if (ppIdList.size() >0){
                            //移除后ppIdList仍有ppid，发给融合重融；
                            controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(relationindexId,ppIdList,ppId,null,null));
                        }
                        else {
                            //移除后ppIdList不存在ppid，删除关系库中index_id
                            controlMQInfo = new ControlMQSchema(null,new ControlMQSchema.ControlFusionSchema(relationindexId,ppIdList,ppId,null,null));
                        }
                        mqInfo.setControl_info(controlMQInfo);
                        controlMessage.setMqInfo(mqInfo);
                        controlMessage.setTraceMsg(traceMsg);
                        collector.collect(new Tuple3<>(controlMessage, priority, relationhbaseInfo));
                        // aggregate indexid处理逻辑
                        if (aggregatehbaseInfo == null){
                            ppIdList = new ArrayList<>(Arrays.asList(ppId));
                            controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(aggregateindexId,ppIdList,null,null,ppId));
                            mqInfo.setControl_info(controlMQInfo);
                            controlMessage.setMqInfo(mqInfo);
                            controlMessage.setTraceMsg(traceMsg);
                            collector.collect(new Tuple3<>(controlMessage, priority, aggregatehbaseInfo));
                        }
                        else {
                            index2PPInfo = GsonUtil.GsonToBean(aggregatehbaseInfo, Index2PPSchema.class);
                            ppIdList = index2PPInfo.getPp_id_list();
                            ppIdList.add(ppId);
                            List<String> res1 = ppIdList.stream().distinct().collect(Collectors.toList());
                            controlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(aggregateindexId,res1,null,null,ppId));
                            mqInfo.setControl_info(controlMQInfo);
                            controlMessage.setMqInfo(mqInfo);
                            controlMessage.setTraceMsg(traceMsg);
                            collector.collect(new Tuple3<>(controlMessage, priority, aggregatehbaseInfo));
                        }
                    }
                }
                break;
            case "split-specified-cluster":
                // todo: 补齐split-specified-cluster读取hbase index逻辑
                // 拆关系，并且分拆后的ppid指定了融合的簇，不需要重新聚合
                ArrayList<Tuple3<ControlMessage, String, String>> tuple3s = processElementSplitSpecifiedCluster(controlMessageStringStringTuple3);
                if (tuple3s != null){
                    for (Tuple3<ControlMessage, String, String> ele : tuple3s) {
                        if (ele != null){
                            collector.collect(ele);
                        }
                    }
                }
                break;
            case "split-independent-cluster":
                // todo: 补齐split-independent-cluster读取hbase index逻辑
                // 拆关系，并且分拆后的ppid强制独立成簇，不需要重新聚合
                ArrayList<Tuple3<ControlMessage, String, String>> tuple3s1 = processElementSplitIndependentCluster(controlMessageStringStringTuple3);
                if (tuple3s1 != null){
                    for (Tuple3<ControlMessage, String, String> ele : tuple3s1) {
                        if (ele != null){
                            collector.collect(ele);
                        }
                    }
                }
                break;
            case "split-no-reverse":
                //todo:补齐split-no-reverse读取hbase 逻辑
                //拆关系，分拆后的ppid不需要写反关系，但需要重新聚合。
                res = processElementSplitNoReverse(controlMessageStringStringTuple3);
                if (res != null){
                    collector.collect(res);
                }
                break;
            case ControlConst.REFRESH_DELETE:
                // todo:补齐refresh_delete场景依据获取到的index_id读取pp_ids的逻辑
                res = processElementRefreshDelete(controlMessageStringStringTuple3);
                if (res != null){
                    collector.collect(res);
                }
                break;
            case ControlConst.MULTI_MERGE:
                 res = processElementMultiMerge(controlMessageStringStringTuple3);
                 if (res != null){
                     collector.collect(res);
                 }
                 break;
            default:
                ControlConst.traceLog(traceMsg,"Index2PPReadFunction invalid type",controlType,ControlConst.INDEX2PPREADFUNCTION_INVALID_TYPE_ERROR);
                break;
        }
        if (table != null){
            try {
                table.close();
            }catch (IOException ex){
                LOGGER.error("table close exception",CommonUtil.getStackTrace(ex));
            }
        }
    }




    // 优先级调整：分发>control
    private ArrayList<Tuple3<ControlMessage, String, String>> processElementAggregateWithoutIndexidAggregateBefore(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) throws IOException, CloneNotSupportedException {
        /*聚合无indexid输出，但在关系库中可以查询到历史关系，需要根据index2pps的关系判断是否需要继承关系or拆删关系
        * 继承关系：index下只有一个pp，直接继承，传给融合，关系库无需更新；
        * 拆删关系：index下有多个pp，将原pp移除并独立成簇，拆除pp后的pps重新融合。
        * */

        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;

        TraceMsg traceMsg = controlMessage.getTraceMsg();
        MQSchema mqInfo = controlMessage.getMqInfo();
        ControlMQSchema controlInfo = mqInfo.getControl_info();
        AggregateMQSchema aggregateInfo = mqInfo.getAggregate_info();
        String ppId = aggregateInfo.getPp_id();

        // 前一步中将关系库中获取到的index_id置于controlInfo中了
        String indexId = controlInfo.getFirstControlFusionSchema().getIndex_id();
        String index2ppInfo;
        try {
            index2ppInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
        }
        catch (Exception e){
            ControlConst.traceLog(traceMsg,"processElementAggregateWithoutIndexidAggregateBefore read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        if (index2ppInfo == null){
            ControlConst.traceLog(traceMsg,"aggregate aggregate_without_indexid_relation_before Index2PPReadFunction error","hbaseInfo is null",ControlConst.AGGREGATE_FIND_PPIDS_ERROR);
            return null;
        }
        else {
            ArrayList<Tuple3<ControlMessage, String, String>> res = new ArrayList<>();
            Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(index2ppInfo, Index2PPSchema.class);
            List<String> ppIdList = index2PPInfo.getPp_id_list();
            ControlMQSchema rescontrolInfo;
            if (ppIdList.size() == 1 || ppId.startsWith(AccessUtil.ParentChild)){
                if (ppId.startsWith(AccessUtil.ParentChild)){
                    traceMsg.addEvent("pp's source is parentwithchild","pp_id:"+ppId);
                }
                // index下无其他pp，则本pp直接继承之前的index,关系库更新下，避免由于重刷导致的数据异常。
                rescontrolInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId, ppIdList, null, null, ppId));
                traceMsg.addEvent("aggregate aggregate_without_indexid_relation_before inheritance relationship","controlInfo:"+GsonUtil.BeanToJson(rescontrolInfo));
                mqInfo.setControl_info(rescontrolInfo);
                controlMessage.setMqInfo(mqInfo);
                controlMessage.setTraceMsg(traceMsg);
                res.add(new Tuple3<>(controlMessage,priority,"aggregate_without_indexid_relation_before"));
                return res;
            }
            else {
                // index下有多个pp，将此pp拆离出来独立成簇，原indexid剔除ppid后重新融合
                traceMsg.addEvent("aggregate aggregate_without_indexid_relation_before update relationship","index2ppInfo:"+index2ppInfo);
                // 原ppidlist重融
                TraceMsg traceMsg1 = traceMsg.clone();
                MQSchema mqInfo1 = mqInfo.clone();
                ppIdList.remove(ppId);
                ControlMQSchema controlMQSchema1 = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId, ppIdList, ppId, null, null));
                mqInfo1.setControl_info(controlMQSchema1);
                traceMsg1.addEvent("aggregate aggregate_without_indexid_relation_before update relationship change old-index","mqInfo:"+GsonUtil.BeanToJson(mqInfo1));
                ControlMessage controlMessage1 = new ControlMessage(mqInfo1, traceMsg1);
                res.add(new Tuple3<>(controlMessage1,priority,"aggregate_without_indexid_relation_before"));
                // 现pp_id独立成簇
                TraceMsg traceMsg2 = traceMsg.clone();
                MQSchema mqInfo2 = mqInfo.clone();
                ArrayList<String> resppIdList = new ArrayList<>();
                resppIdList.add(ppId);
                ControlMQSchema controlMQSchema2 = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(null, resppIdList, null, null, ppId));
                mqInfo2.setControl_info(controlMQSchema2);
                traceMsg2.addEvent("aggregate aggregate_without_indexid_relation_before update relationship independent clustering","mqInfo:"+GsonUtil.BeanToJson(mqInfo2));
                ControlMessage controlMessage2 = new ControlMessage(mqInfo2, traceMsg2);
                res.add(new Tuple3<>(controlMessage2,priority,"aggregate_without_indexid_relation_before"));
                return res;
            }
        }
    }

    private Tuple3<ControlMessage, String, String> processElementAggregateWithoutIndexidAggregateFirst(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) {
        // 聚合无indexid输出且关系库中无记录，无法找到对应的indexid，直接新增
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        MQSchema mqInfo = controlMessage.getMqInfo();
        ControlMQSchema controlInfo = mqInfo.getControl_info();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        String ppId = mqInfo.getAggregate_info().getPp_id();
        ControlMQSchema.ControlFusionSchema controlFusionSchema = new ControlMQSchema.ControlFusionSchema(null, new ArrayList<>(Arrays.asList(ppId)), null, null, ppId);
        controlInfo.setFirstControlFusionSchema(controlFusionSchema);
        mqInfo.setControl_info(controlInfo);
        controlMessage.setMqInfo(mqInfo);
        return new Tuple3<>(controlMessage,controlMessageStringStringTuple3.f1,controlMessageStringStringTuple3.f2);

    }

    private Tuple3<ControlMessage, String, String> processElementAggregatefirst(Tuple3<ControlMessage, String, String> mqSchemaStringStringTuple3) throws IOException {
        ControlMQSchema.ControlFusionSchema controlFusionInfo;
        ControlMessage controlMessage = mqSchemaStringStringTuple3.f0;
        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        ControlMQSchema controlMQInfo = mqInfo.getControl_info();
        AggregateMQSchema aggregateInfo = mqInfo.getAggregate_info();
        String ppId = aggregateInfo.getPp_id();
        String indexId = aggregateInfo.getIndex_id();  // 聚合后有index_id输出，已此indexid为准
        String hbaseInfo;
        try{
            hbaseInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
        }
        catch (Exception e){
            ControlConst.traceLog(traceMsg,"processElementAggregatefirst read hbase error", CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        if (hbaseInfo != null){
            String messageType = "aggregate aggregate_first Index2PPReadFunction";
            traceMsg.addEvent(messageType,"hbaseInfo:"+hbaseInfo);

            Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(hbaseInfo, Index2PPSchema.class);
            List<String> ppIdList = index2PPInfo.getPp_id_list();
            if (ppIdList.contains(ppId)){
                // 将add_pp_id加上，避免重刷等场景导致的关系异常
                controlFusionInfo = new ControlMQSchema.ControlFusionSchema(indexId,ppIdList,null,null,ppId);
            }
            else {
                if (ppId.endsWith(AccessUtil.ParentChild)
                        &&
                        ppIdList.stream().anyMatch(pp->pp.endsWith(AccessUtil.ParentChild))){
                    traceMsg.addEvent("pp's source is parentwithchild,and aggregate's index has a parentwithchild pp already","ppid:"+ppId+" indexid:"+indexId+" ,the pp become independent cluster");
                    controlFusionInfo = new ControlMQSchema.ControlFusionSchema(null, Collections.singletonList(ppId),null,null,ppId);
                }
                else {
                    ppIdList.add(ppId);
                    controlFusionInfo = new ControlMQSchema.ControlFusionSchema(indexId,ppIdList,null,null,ppId);
                }
            }
            controlMQInfo.setFirstControlFusionSchema(controlFusionInfo);
            mqInfo.setControl_info(controlMQInfo);
            controlMessage.setMqInfo(mqInfo);
            controlMessage.setTraceMsg(traceMsg);
            return new Tuple3<>(controlMessage,mqSchemaStringStringTuple3.f1,hbaseInfo);
        }
        else {
            String messageType = "aggregate aggregate_first Index2PPReadFunction error";
            ControlConst.traceLog(traceMsg,messageType,"hbaseInfo is null",ControlConst.AGGREGATE_FIND_PPIDS_ERROR);
            return null;
        }
    }
    private Tuple3<ControlMessage, String, String> processElementAggregateWithSameIndex(Tuple3<ControlMessage, String, String> mqSchemaStringStringTuple3) throws IOException {
        ControlMQSchema.ControlFusionSchema controlFusionInfo;
        String messageType;
        ControlMessage controlMessage = mqSchemaStringStringTuple3.f0;
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        MQSchema mqInfo = controlMessage.getMqInfo();
        AggregateMQSchema aggregateInfo = mqInfo.getAggregate_info();
        ControlMQSchema controlMQInfo = mqInfo.getControl_info();
        String ppId = aggregateInfo.getPp_id();
        String indexId = aggregateInfo.getIndex_id();
        String hbaseInfo;
        try {
            hbaseInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
        }
        catch (Exception e){
            ControlConst.traceLog(traceMsg,"processElementAggregateWithSameIndex read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        if (hbaseInfo != null){
            Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(hbaseInfo, Index2PPSchema.class);
            List<String> ppIdList = index2PPInfo.getPp_id_list();
            if (ppIdList.contains(ppId)){
                // 将add_pp_id加上，避免重刷等场景导致的关系异常
                controlFusionInfo = new ControlMQSchema.ControlFusionSchema(indexId,ppIdList,null,null,ppId);
            }
            else {
                ppIdList.add(ppId);
                controlFusionInfo = new ControlMQSchema.ControlFusionSchema(indexId,ppIdList,null,null,ppId);
            }
            controlMQInfo.setFirstControlFusionSchema(controlFusionInfo);
            mqInfo.setControl_info(controlMQInfo);
            controlMessage.setMqInfo(mqInfo);
            messageType = "aggregate aggregate_with_same_index Index2PPReadFunction";
            traceMsg.addEvent(messageType,"hbaseInfo:"+hbaseInfo);
            return new Tuple3<>(controlMessage,mqSchemaStringStringTuple3.f1,hbaseInfo);
        }
        else {
            messageType = "aggregate aggregate_with_same_index Index2PPReadFunction error";
            ControlConst.traceLog(traceMsg,messageType,"hbaseInfo is null",ControlConst.AGGREGATE_FIND_PPIDS_ERROR);
            return null;
        }
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        ControlConfig globalJobParameters = (ControlConfig) getRuntimeContext().getExecutionConfig().getGlobalJobParameters();
//        ControlConfig globalJobParameters = ControlConfig.getInstance(true);
        tableName = globalJobParameters.getHbase_index2pp_table_name();
        hbaseIndex2ppTableNameForRegion = globalJobParameters.getHbase_index2pp_table_name_for_region();
        hbaseSplitTableEnable = globalJobParameters.getHbase_split_table_enable();
        String passWord = globalJobParameters.getHbase_password();
        columnFamily = globalJobParameters.getHbase_columnfamily();
        column = globalJobParameters.getHbase_column();
        String hbaseZookeeperQuorum = globalJobParameters.getHbase_zookeeper_quorum();
        String hbaseZookeeperZnodeParent = globalJobParameters.getHbase_zookeeper_znode_parent();
        String hbaseSecurityAuthentication = globalJobParameters.getHbase_security_authentication();
        con = HbaseUtil.hbaseInit(passWord, hbaseZookeeperQuorum, hbaseZookeeperZnodeParent, hbaseSecurityAuthentication);

    }

    @Override
    public void close() throws Exception {
        if (table != null){
            try {
                table.close();
            }catch (IOException ex){
                LOGGER.error("table close exception",CommonUtil.getStackTrace(ex));
            }
        }
        if (con != null && !con.isClosed()){
            try {
                con.close();
            }
            catch (IOException ex){
                LOGGER.error("con close exception",CommonUtil.getStackTrace(ex));
            }
        }
        super.close();
    }

    public Tuple3<ControlMessage, String, String> processElementUpdateNoAggregate(Tuple3<ControlMessage, String, String> mqSchemaStringStringTuple3) throws IOException {
        MQSchema originMq = mqSchemaStringStringTuple3.f0.getMqInfo();
        TraceMsg traceMsg = mqSchemaStringStringTuple3.f0.getTraceMsg();
        String priority = mqSchemaStringStringTuple3.f1;
        String indexId = originMq.getControl_info().getFirstControlFusionSchema().getIndex_id();
        String hbaseInfo;
        try {
            hbaseInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
        }
        catch (Exception e){
            ControlConst.traceLog(traceMsg,"processElementUpdateNoAggregate read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        if (hbaseInfo != null){
            traceMsg.addEvent("standard update_no_aggregate Index2PPReadFunction","hbaseInfo:"+hbaseInfo);
            return new Tuple3<>(mqSchemaStringStringTuple3.f0,priority,hbaseInfo);
        }
        else {
            ControlConst.traceLog(traceMsg,"standard update_no_aggregate Index2PPReadFunction error","hbaseInfo is null",ControlConst.UPDATE_AGGREGATE_FIND_PPIDS_ERROR);
            return null;
        }
    }

    public Tuple3<ControlMessage, String, String> processElementHotFixUpdate(Tuple3<ControlMessage, String, String> mqSchemaStringStringTuple3,String controlType) throws IOException {
        String errcode;
        if (Objects.equals(controlType, "hot_fix_update")) errcode = ControlConst.HOT_FIX_UPDATE_FIND_PPIDS_ERROR;
        else if (Objects.equals(controlType, "hot_fix_delete")) errcode = ControlConst.HOT_FIX_DELETE_FIND_PPIDS_ERROR;
        else errcode = ControlConst.SPLIT_FIND_PPIDS_ERROR;

        ControlMessage controlMessage = mqSchemaStringStringTuple3.f0;
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        MQSchema mqInfo = controlMessage.getMqInfo();
        String priority = mqSchemaStringStringTuple3.f1;
        String indexId = mqInfo.getStandard_info().getIndex_id();
        String hbaseInfo;
        try{
            hbaseInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
        }
        catch (Exception e){
            ControlConst.traceLog(traceMsg,"processElementHotFixUpdate read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        if (hbaseInfo != null){
            traceMsg.addEvent("standard "+controlType+" Index2PPReadFunction","hbaseInfo:"+hbaseInfo);
            return new Tuple3<>(controlMessage,priority,hbaseInfo);
        }
        else {
            ControlConst.traceLog(traceMsg,"standard "+controlType+" Index2PPReadFunction error","hbaseInfo is null",errcode);
            return null;
        }
    }

    public Tuple3<ControlMessage, String, String> processElementMerge(Tuple3<ControlMessage, String, String> mqSchemaStringStringTuple3) throws IOException {
        ControlMessage controlMessage = mqSchemaStringStringTuple3.f0;
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        MQSchema originMq = controlMessage.getMqInfo();
        String priority = mqSchemaStringStringTuple3.f1;
        /*
        index_id与other_index_id映射关系：other_index_id->index_id
         */
        String indexId = originMq.getStandard_info().getIndex_id();
        String otherIndexId = originMq.getStandard_info().getOther_index_id();
        traceMsg.index_id = indexId;
        traceMsg.other_index_id = otherIndexId;
        if (indexId != null && otherIndexId != null){
            String indexidHbaseInfo;
            String otherIndexidHbaseInfo;
            try {
                // 需要保留的index_id
                indexidHbaseInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
                traceMsg.addEvent("indexidHbaseInfo",indexidHbaseInfo);
                otherIndexidHbaseInfo = HbaseUtil.getRowkey(table, otherIndexId, columnFamily, column);
                traceMsg.addEvent("otherIndexidHbaseInfo",otherIndexidHbaseInfo);
            }
            catch (Exception e){
                ControlConst.traceLog(traceMsg,"processElementMerge read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
                return null;
            }
            if (indexidHbaseInfo != null && otherIndexidHbaseInfo != null){
                Index2PPSchema indexId2PPInfo = GsonUtil.GsonToBean(indexidHbaseInfo, Index2PPSchema.class);
                Index2PPSchema otherindex2PPInfo = GsonUtil.GsonToBean(otherIndexidHbaseInfo, Index2PPSchema.class);

                List<String> indexppIdList = indexId2PPInfo.getPp_id_list();
                List<String> otherindexppIdList = otherindex2PPInfo.getPp_id_list();

                if (otherindexppIdList.stream().anyMatch(ppid->ppid.endsWith(AccessUtil.ParentChild))){
                    String ppId = otherindexppIdList.stream().filter(ppid -> ppid.endsWith(AccessUtil.ParentChild)).findFirst().get();
                    traceMsg.addEvent("otherindexid is made of "+ AccessUtil.ParentChild + " pp,can't merge","otherindexid:"+otherIndexId+",ppid:"+ppId);
                    traceMsg.addErrorCode(ControlConst.UPDATE_RELATIONSHIP_FINISHED);
                    traceMsg.writeEvents();
                    return null;
                }

                indexppIdList.addAll(otherindexppIdList);
                List<String> unionList = indexppIdList.stream().distinct().collect(Collectors.toList());

                ControlMQSchema.ControlFusionSchema savedcontrolFusionInfo = new ControlMQSchema.ControlFusionSchema(indexId, unionList, null, null, null);
                ControlMQSchema.ControlFusionSchema delcontrolFusionInfo = new ControlMQSchema.ControlFusionSchema(otherIndexId, otherindexppIdList, null, null, null);
                ControlMQSchema controlMQInfo = new ControlMQSchema(savedcontrolFusionInfo, delcontrolFusionInfo);

                originMq.setControl_info(controlMQInfo);
                controlMessage.setMqInfo(originMq);

                return new Tuple3<>(controlMessage,priority,indexidHbaseInfo+"###"+otherIndexidHbaseInfo);
            }
            else {
                ControlConst.traceLog(traceMsg,"standard merge Index2PPReadFunction error","indexidHbaseInfo："+indexidHbaseInfo+" otherIndexidHbaseInfo："+otherIndexidHbaseInfo,ControlConst.MERGE_INDEXID_NOTEXIST_ERROR);
                return null;
            }
        }
        else {
            ControlConst.traceLog(traceMsg,"standard merge Index2PPReadFunction error","indexId"+indexId+" otherIndexId:"+otherIndexId,ControlConst.MERGE_INVALID_INDEXID_ERROR);
            return null;
        }


    }

    private Tuple3<ControlMessage, String, String> processElementMultiMerge(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) {
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;
        String messageType = controlMessageStringStringTuple3.f2;

        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();

        ControlMQSchema controlMqInfo = mqInfo.getControl_info();
        String mainIndexid = controlMqInfo.getFirstControlFusionSchema().getIndex_id();
        ArrayList<String> otherIndexids = controlMqInfo.getControlMultiFusionSchema().getIndex_ids();

        String mainIndexInfo;
        HashMap<String, String> otherIndexInfo = new HashMap<>();
        try {
            mainIndexInfo = HbaseUtil.getRowkey(table, mainIndexid, columnFamily, column);
        }
        catch (Exception ex){
            ControlConst.traceLog(traceMsg,"multi_merge read main_index_id error",CommonUtil.getStackTrace(ex),ControlConst.READ_INDEXID_ERROR);
            return null;
        }

        if (mainIndexInfo == null){
            ControlConst.traceLog(traceMsg,"multi_merge read main_index_id error","main_index_id index2pp is null",ControlConst.READ_INDEXID_ERROR);
            return null;
        }

        List<String> mainIndexidPPidlist = GsonUtil.GsonToBean(mainIndexInfo, Index2PPSchema.class).getPp_id_list();

        for (String otherIndexid:otherIndexids){
           try {
               String tmp = HbaseUtil.getRowkey(table, otherIndexid, columnFamily, column);
               otherIndexInfo.put(otherIndexid,tmp);
           }
           catch (Exception ex){
               otherIndexInfo.put(otherIndexid,null);
           }
        }
        ArrayList<String> ppids = new ArrayList<>();

        ArrayList<String> readErrIndexList = new ArrayList<>();
        ArrayList<String> refuseMergeList = new ArrayList<>();
        for (Map.Entry<String,String> ele:otherIndexInfo.entrySet()){
            if (ele.getValue() == null){
               readErrIndexList.add(ele.getKey());
               otherIndexids.remove(ele.getKey());
            }else {
                List<String> pp_id_list = GsonUtil.GsonToBean(ele.getValue(), Index2PPSchema.class).getPp_id_list();
                if (pp_id_list.stream().anyMatch(ppid->ppid.endsWith(AccessUtil.ParentChild))){
                    refuseMergeList.add(ele.getKey());
                    otherIndexids.remove(ele.getKey());
                } else ppids.addAll(pp_id_list);
            }

        }

        if (readErrIndexList.size()>0){
           traceMsg.addEvent("multi_merge read index2pps err",String.join(",",readErrIndexList));
        }
        if (refuseMergeList.size()>0){
           traceMsg.addEvent("multi_merge refuse merge",String.join(",",refuseMergeList));
        }
        if (otherIndexids.size() == 0){
           ControlConst.traceLog(traceMsg,"multi_merge none otherindexids exists error","otherIndexids size is 0",ControlConst.MULTI_MERGE_FAILED_ERROR);
           return null;
        }
        List<String> otherIndexPPids = ppids.stream().distinct().collect(Collectors.toList());
        otherIndexPPids.addAll(mainIndexidPPidlist);
        List<String> unionIndexPPids = otherIndexPPids.stream().distinct().collect(Collectors.toList());
        ControlMQSchema.ControlFusionSchema firstcontrolFusionSchema = new ControlMQSchema.ControlFusionSchema(mainIndexid, unionIndexPPids, null, null, null);
        ControlMQSchema.ControlMultiFusionSchema controlMultiFusionSchema = new ControlMQSchema.ControlMultiFusionSchema(otherIndexids, new ArrayList<>(ppids.stream().distinct().collect(Collectors.toList())));
        ControlMQSchema controlMQSchema = new ControlMQSchema(firstcontrolFusionSchema, controlMultiFusionSchema);
        mqInfo.setControl_info(controlMQSchema);

        return new Tuple3<>(controlMessage,priority,messageType);
    }


    private ArrayList<Tuple3<ControlMessage, String, String>> processElementSplitIndependentCluster(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) throws CloneNotSupportedException {
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;
        String messageType = controlMessageStringStringTuple3.f2;

        // 保存拆离ppid后对应indexid的相关数据
        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        // 保存拆离ppid后对应ppid的相关数据，要求独立成簇
        MQSchema mqInfoClone = mqInfo.clone();
        TraceMsg traceMsgClone = traceMsg.clone();


        String indexId = mqInfo.getStandard_info().getIndex_id();
        String ppId = mqInfo.getStandard_info().getPp_id();
        String indexRelInfo = null;

        ArrayList<Tuple3<ControlMessage, String, String>> res = new ArrayList<>();

        if (ppId.endsWith(AccessUtil.ParentChild)){
            traceMsg.addEvent("can't "+ messageType + " "+ AccessUtil.ParentChild+" ppid","ppid:"+ppId);
            traceMsg.addErrorCode(ControlConst.UPDATE_RELATIONSHIP_FINISHED);
            traceMsg.writeEvents();
            return null;
        }

        try {
            indexRelInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
        }
        catch (Exception e){
            ControlConst.traceLog(traceMsg,"processElementSplitIndependentCluster read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        if (indexRelInfo == null){
            ControlConst.traceLog(traceMsg,"split split-independent-cluster Index2PPReadFunction error","indexId:"+indexId,ControlConst.SPLIT_FIND_PPIDS_ERROR);
            return null;
        }
        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(indexRelInfo, Index2PPSchema.class);
        List<String> indexIdppIdList = index2PPInfo.getPp_id_list();
        if (indexIdppIdList.contains(ppId)){
            indexIdppIdList.remove(ppId);
            ControlMQSchema indexIdControlMqInfo;
            if (indexIdppIdList.size()>0){
                // 分拆pp_id后的index_id簇下，还存在其他pp_id，本index_id不需要删除，正常融合即可。
                indexIdControlMqInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId,indexIdppIdList,ppId,null,null));
            }
            else {
                indexIdControlMqInfo = new ControlMQSchema(null,new ControlMQSchema.ControlFusionSchema(indexId,indexIdppIdList,ppId,null,null));
            }
            traceMsg.addEvent("indexIdControlMqInfo","indexIdControlMqInfo:"+GsonUtil.BeanToJson(indexIdControlMqInfo));
            mqInfo.setControl_info(indexIdControlMqInfo);
            controlMessage.setMqInfo(mqInfo);
            controlMessage.setTraceMsg(traceMsg);
            res.add(new Tuple3<>(controlMessage,priority,messageType));

//        ArrayList<String> ppIdList = new ArrayList<String>() {{
//            add(ppId);
//        }};
            ArrayList<String> ppIdList = new ArrayList<>(Arrays.asList(ppId));

            ControlMQSchema ppIdcontrolMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(null, ppIdList, null, null, ppId));
            traceMsgClone.addEvent("ppIdcontrolMQInfo","ppIdcontrolMQInfo："+GsonUtil.BeanToJson(ppIdcontrolMQInfo));
            mqInfoClone.setControl_info(ppIdcontrolMQInfo);
            ControlMessage controlMessage1 = new ControlMessage(mqInfoClone, traceMsgClone);
            res.add(new Tuple3<>(controlMessage1,priority,messageType));
            return res;
        }
        else {
            ControlConst.traceLog(traceMsg,"standard split_independent_cluster pp_id error","pp_id:"+ppId,ControlConst.SPLIT_PPID_NOTEXIST_ERROR);
            return null;
        }

    }

    private void processElementSplitIndependentCluster(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple3<ControlMessage, String, String>> collector) throws CloneNotSupportedException {
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;
        String messageType = controlMessageStringStringTuple3.f2;

        // 保存拆离ppid后对应indexid的相关数据
        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        // 保存拆离ppid后对应ppid的相关数据，要求独立成簇
        MQSchema mqInfoClone = mqInfo.clone();
        TraceMsg traceMsgClone = traceMsg.clone();


        String indexId = mqInfo.getStandard_info().getIndex_id();
        String ppId = mqInfo.getStandard_info().getPp_id();
        String indexRelInfo = null;

        ArrayList<Tuple3<ControlMessage, String, String>> res = new ArrayList<>();

        try {
            indexRelInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
        }
        catch (Exception e){
            ControlConst.traceLog(traceMsg,"processElementSplitIndependentCluster read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return;
        }
        if (indexRelInfo == null){
            ControlConst.traceLog(traceMsg,"split split-independent-cluster Index2PPReadFunction error","indexId:"+indexId,ControlConst.SPLIT_FIND_PPIDS_ERROR);
            return;
        }
        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(indexRelInfo, Index2PPSchema.class);
        List<String> indexIdppIdList = index2PPInfo.getPp_id_list();
        indexIdppIdList.remove(ppId);
        ControlMQSchema indexIdControlMqInfo;
        if (indexIdppIdList.size()>0){
            // 分拆pp_id后的index_id簇下还留有pp_id，不需要删除，正常融合即可；
            indexIdControlMqInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId,indexIdppIdList,ppId,null,null));
        }
        else {
            // 分拆pp_id后的index_id簇下不存在pp_id，需要删除。
            indexIdControlMqInfo = new ControlMQSchema(null,new ControlMQSchema.ControlFusionSchema(indexId,indexIdppIdList,ppId,null,null));
        }
        traceMsg.addEvent("indexIdControlMqInfo","indexIdControlMqInfo:"+GsonUtil.BeanToJson(indexIdControlMqInfo));
        mqInfo.setControl_info(indexIdControlMqInfo);
        controlMessage.setMqInfo(mqInfo);
        controlMessage.setTraceMsg(traceMsg);
        collector.collect(new Tuple3<>(controlMessage,priority,messageType));
//        ArrayList<String> ppIdList = new ArrayList<String>() {{
//            add(ppId);
//        }};
        ArrayList ppIdList = new ArrayList<>(Arrays.asList(ppId));
        ControlMQSchema ppIdcontrolMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(null, ppIdList, null, null, ppId));
        traceMsgClone.addEvent("ppIdcontrolMQInfo","ppIdcontrolMQInfo："+GsonUtil.BeanToJson(ppIdcontrolMQInfo));
        mqInfoClone.setControl_info(ppIdcontrolMQInfo);
        controlMessage.setMqInfo(mqInfoClone);
        controlMessage.setTraceMsg(traceMsgClone);
        collector.collect(new Tuple3<>(controlMessage,priority,messageType));

    }
    private void processElementSplitSpecifiedCluster(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, Collector<Tuple3<ControlMessage, String, String>> collector) throws CloneNotSupportedException {
        /*split-specified-cluster：拆分关系，并融合到指定簇
         * index_id:pp_id要拆离的index_id
         * other_index_id:pp_id要合并的index_id
         * */
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;
        String messageType = controlMessageStringStringTuple3.f2;

        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        TraceMsg traceMsg1 = traceMsg.clone();

        String ppId = mqInfo.getStandard_info().getPp_id();
        String indexId = mqInfo.getStandard_info().getIndex_id();
        String otherIndexId = mqInfo.getStandard_info().getOther_index_id();
        String indexIdInfo,otherIndexIdInfo;

        try {
            indexIdInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
            otherIndexIdInfo = HbaseUtil.getRowkey(table, otherIndexId, columnFamily, column);
        } catch (IOException e) {
            ControlConst.traceLog(traceMsg,"processElementSplitSpecifiedCluster read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return;
        }
        if (indexIdInfo == null || otherIndexIdInfo == null){
            ControlConst.traceLog(traceMsg,"split split-specified-cluster Index2PPReadFunction error","hbaseInfo is null, indexIdInfo:"+indexIdInfo+" ,otherIndexIdInfo:"+otherIndexIdInfo,ControlConst.SPLIT_FIND_PPIDS_ERROR);
            return;
        }

        // indexIdInfo:要拆离的index_id信息，第一个要融合的index信息
        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(indexIdInfo, Index2PPSchema.class);
        List<String> index2PPInfoPpIdList = index2PPInfo.getPp_id_list();
        index2PPInfoPpIdList.remove(ppId);
        ControlMQSchema indexControlMQInfo;
        if (index2PPInfoPpIdList.size()>0){
            indexControlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId,index2PPInfoPpIdList,ppId,null,null));
        }
        else indexControlMQInfo = new ControlMQSchema(null,new ControlMQSchema.ControlFusionSchema(indexId,index2PPInfoPpIdList,ppId,null,null));
        traceMsg.addEvent("indexControlMQInfo",GsonUtil.BeanToJson(indexControlMQInfo));
        mqInfo.setControl_info(indexControlMQInfo);
        collector.collect(new Tuple3<>(controlMessage,priority,messageType));

        // otherindexIdInfo:要融合的index_id信息，第二个要融合的index信息
        Index2PPSchema otherindex2PPInfo = GsonUtil.GsonToBean(otherIndexIdInfo, Index2PPSchema.class);
        List<String> otherindex2PPInfoPpIdList = otherindex2PPInfo.getPp_id_list();
        otherindex2PPInfoPpIdList.add(ppId);
        List<String> disotherindex2PPInfoPpIdList = otherindex2PPInfoPpIdList.stream().distinct().collect(Collectors.toList());
        ControlMQSchema otherindexControlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(otherIndexId, disotherindex2PPInfoPpIdList, null, null, ppId));
        traceMsg1.addEvent("otherindexControlMQInfo",GsonUtil.BeanToJson(otherindexControlMQInfo));
        mqInfo.setControl_info(otherindexControlMQInfo);
        controlMessage.setTraceMsg(traceMsg1);
        collector.collect(new Tuple3<>(controlMessage,priority,messageType));
    }


    private ArrayList<Tuple3<ControlMessage, String, String>> processElementSplitSpecifiedCluster(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) throws CloneNotSupportedException {
        /*split-specified-cluster：拆分关系，并融合到指定簇
         * index_id:pp_id要拆离的index_id
         * other_index_id:pp_id要合并的index_id
         * */
        ArrayList<Tuple3<ControlMessage, String, String>> res = new ArrayList<>();
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;
        String messageType = controlMessageStringStringTuple3.f2;

        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        TraceMsg traceMsg1 = traceMsg.clone();

        String ppId = mqInfo.getStandard_info().getPp_id();
        String indexId = mqInfo.getStandard_info().getIndex_id();
        String otherIndexId = mqInfo.getStandard_info().getOther_index_id();
        String indexIdInfo,otherIndexIdInfo;

        if (ppId.endsWith(AccessUtil.ParentChild)){
            traceMsg.addEvent("can't "+ messageType + " "+ AccessUtil.ParentChild+" ppid","ppid:"+ppId);
            traceMsg.addErrorCode(ControlConst.UPDATE_RELATIONSHIP_FINISHED);
            traceMsg.writeEvents();
            return null;
        }

        try {
            indexIdInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
            otherIndexIdInfo = HbaseUtil.getRowkey(table, otherIndexId, columnFamily, column);
        } catch (IOException e) {
            ControlConst.traceLog(traceMsg,"processElementSplitSpecifiedCluster read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        if (indexIdInfo == null || otherIndexIdInfo == null){
            ControlConst.traceLog(traceMsg,"split split-specified-cluster Index2PPReadFunction error","hbaseInfo is null, indexIdInfo:"+indexIdInfo+" ,otherIndexIdInfo:"+otherIndexIdInfo,ControlConst.SPLIT_FIND_PPIDS_ERROR);
            return null;
        }

        // indexIdInfo:要拆离的index_id信息，第一个要融合的index信息
        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(indexIdInfo, Index2PPSchema.class);
        List<String> index2PPInfoPpIdList = index2PPInfo.getPp_id_list();
        index2PPInfoPpIdList.remove(ppId);
        ControlMQSchema indexControlMQInfo;
        if (index2PPInfoPpIdList.size()>0){
            indexControlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId,index2PPInfoPpIdList,ppId,null,null));
        }
        else indexControlMQInfo = new ControlMQSchema(null,new ControlMQSchema.ControlFusionSchema(indexId,index2PPInfoPpIdList,ppId,null,null));
        traceMsg.addEvent("indexControlMQInfo",GsonUtil.BeanToJson(indexControlMQInfo));
        mqInfo.setControl_info(indexControlMQInfo);
        res.add(new Tuple3<>(controlMessage,priority,messageType));

        // otherindexIdInfo:要融合的index_id信息，第二个要融合的index信息
        Index2PPSchema otherindex2PPInfo = GsonUtil.GsonToBean(otherIndexIdInfo, Index2PPSchema.class);
        List<String> otherindex2PPInfoPpIdList = otherindex2PPInfo.getPp_id_list();
        otherindex2PPInfoPpIdList.add(ppId);
        List<String> disotherindex2PPInfoPpIdList = otherindex2PPInfoPpIdList.stream().distinct().collect(Collectors.toList());
        ControlMQSchema otherindexControlMQInfo = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(otherIndexId, disotherindex2PPInfoPpIdList, null, null, ppId));
        traceMsg1.addEvent("otherindexControlMQInfo",GsonUtil.BeanToJson(otherindexControlMQInfo));
        MQSchema mqInfo1 = mqInfo.clone();
        mqInfo1.setControl_info(otherindexControlMQInfo);
        ControlMessage controlMessage1 = new ControlMessage(mqInfo1, traceMsg1);
        res.add(new Tuple3<>(controlMessage1,priority,messageType));

        return res;
    }


    private Tuple3<ControlMessage,String,String> processElementSplitNoReverse(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) {
        /*split-no-reverse:拆分关系，index_id重熔，拆分后的ppid不写反关系，重新聚合。
        *index_id:pp_id要拆离的index_id */

        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;
        String messageType = controlMessageStringStringTuple3.f2;

        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();

        String indexId = mqInfo.getStandard_info().getIndex_id();
        String ppId = mqInfo.getStandard_info().getPp_id();

        if (ppId.endsWith(AccessUtil.ParentChild)){
            traceMsg.addEvent("can't "+ messageType + " "+ AccessUtil.ParentChild+" ppid","ppid:"+ppId);
            traceMsg.addErrorCode(ControlConst.UPDATE_RELATIONSHIP_FINISHED);
            traceMsg.writeEvents();
            return null;
        }


        String indexIdInfo;
        try{
            indexIdInfo = HbaseUtil.getRowkey(table, indexId, columnFamily, column);
        }
        catch (Exception e){
            ControlConst.traceLog(traceMsg,"processElementSplitNoReverse read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        if (indexIdInfo == null){
            ControlConst.traceLog(traceMsg,"processElementSplitNoReverse get indexid error","indexIdInfo is null",ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(indexIdInfo, Index2PPSchema.class);
        List<String> ppIdList = index2PPInfo.getPp_id_list();
        ppIdList.remove(ppId);
        ControlMQSchema controlMQSchema;
        if (ppIdList.size()>0){
            controlMQSchema = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId,ppIdList,null,null,null,ppId));
        }
        else {
            controlMQSchema = new ControlMQSchema(null,new ControlMQSchema.ControlFusionSchema(indexId,ppIdList,null,null,null,ppId));
        }

        traceMsg.addEvent("controlMQSchema",GsonUtil.BeanToJson(controlMQSchema));
        mqInfo.setControl_info(controlMQSchema);
        return  new Tuple3<>(controlMessage,priority,messageType);
    }


    private Tuple3<ControlMessage, String, String> processElementRefreshDelete(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) {
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;
        String messageType = controlMessageStringStringTuple3.f2;

        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();

        // control在前置处理过程中将ppid对应的index_id塞在了FirstControlFusionSchema中，仅做内部使用
        String ppId = mqInfo.getStandard_info().getPp_id();
        String indexId = mqInfo.getControl_info().getFirstControlFusionSchema().getIndex_id();

        String hbaseInfo;
        try {
            hbaseInfo = HbaseUtil.getRowkey(table,indexId,columnFamily,column);
        } catch (IOException e) {
            ControlConst.traceLog(traceMsg,"processElementRefreshDelete read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        if (hbaseInfo == null){
            ControlConst.traceLog(traceMsg,"processElementRefreshDelete get indexid error","indexIdInfo is null",ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(hbaseInfo, Index2PPSchema.class);
        List<String> ppIdList = index2PPInfo.getPp_id_list();
        ppIdList.remove(ppId);
        ControlMQSchema controlMQSchema;
        if (ppIdList.size()>0){
            controlMQSchema = new ControlMQSchema(new ControlMQSchema.ControlFusionSchema(indexId,ppIdList,ppId,null,null,null));
        }
        else {
            controlMQSchema = new ControlMQSchema(null,new ControlMQSchema.ControlFusionSchema(indexId,ppIdList,ppId,null,null,null));
        }

        traceMsg.addEvent("controlMQSchema",GsonUtil.BeanToJson(controlMQSchema));
        mqInfo.setControl_info(controlMQSchema);
        return new Tuple3<>(controlMessage,priority,messageType);

    }

}
