package com.shopee.map.control.hbaseprocessfunction;

import com.shopee.map.control.ControlConfig;
import com.shopee.map.control.ControlConst;
import com.shopee.map.control.ControlMessage;
import com.shopee.map.schema.*;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import com.shopee.map.utils.HbaseUtil;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Table;

import java.io.IOException;
import java.util.*;

import static com.shopee.map.control.Control.LOGGER;

public class IndexReadFunction extends ProcessFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>> {
    private Connection con;
    private Table table;
    private String tableName;

    private Boolean hbaseSplitTableEnable;

    private Map<String, String> hbaseIndexTableNameForRegion;

    private String columnFamily;

    private String column;


    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        ControlConfig globalJobParameters = (ControlConfig) getRuntimeContext().getExecutionConfig().getGlobalJobParameters();
        tableName = globalJobParameters.getHbase_index_table_name();
        hbaseIndexTableNameForRegion = globalJobParameters.getHbase_index_table_name_for_region();
        hbaseSplitTableEnable = globalJobParameters.getHbase_split_table_enable();
        columnFamily = globalJobParameters.getHbase_index_columnfamily();
        column = globalJobParameters.getHbase_index_column();

        String passWord = globalJobParameters.getHbase_password();
        String hbaseZookeeperQuorum = globalJobParameters.getHbase_zookeeper_quorum();
        String hbaseZookeeperZnodeParent = globalJobParameters.getHbase_zookeeper_znode_parent();
        String hbaseSecurityAuthentication = globalJobParameters.getHbase_security_authentication();
        con = HbaseUtil.hbaseInit(passWord, hbaseZookeeperQuorum, hbaseZookeeperZnodeParent, hbaseSecurityAuthentication);


    }

    @Override
    public void processElement(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, ProcessFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>>.Context context, Collector<Tuple3<ControlMessage, String, String>> collector) throws Exception {
        Tuple3<ControlMessage, String, String> res;
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        String controlType = controlMessageStringStringTuple3.f2;

        String region = traceMsg.getRegion();
        Tuple2<Table, String> createTableRes = HbaseUtil.createTable(hbaseIndexTableNameForRegion, tableName, hbaseSplitTableEnable, region, con);
        table = createTableRes.f0;
        traceMsg.addEvent("hbase_index_table_name",createTableRes.f1);


        switch (controlType){
            case ControlConst.MERGE:
                res = processElementMerge(controlMessageStringStringTuple3);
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
                ControlConst.traceLog(traceMsg,"IndexReadFunction invalid type",controlType,ControlConst.INDEXREADFUNCTION_INVALID_TYPE_ERROR);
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

    private Tuple3<ControlMessage, String, String> processElementMultiMerge(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) {
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;
        String messageType = controlMessageStringStringTuple3.f2;
        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();

        StandardSchema standardInfo = mqInfo.getStandard_info();
        String mainIndexid = standardInfo.getIndex_id();
        ArrayList<String> otherIndexids = standardInfo.getOther_index_ids();
        HashMap<String,IndexSchema> otherIndexidInfos = new HashMap<>();
        if (otherIndexids.contains(mainIndexid)){
            otherIndexids.remove(mainIndexid);
            traceMsg.addEvent("other_indexs contain main_index,remove","");
        }
        for (String indexId:otherIndexids){
            try {
                IndexSchema indexSchema = GsonUtil.GsonToBean(HbaseUtil.getRowkey(table, indexId, columnFamily, column), IndexSchema.class);
                otherIndexidInfos.put(indexId,indexSchema);
            }
            catch (Exception ex){
                otherIndexidInfos.put(indexId,null);
            }
        }
        ArrayList<String> readErrIndexList = new ArrayList<>();
        ArrayList<String> refuseMergeList = new ArrayList<>();
        for (Map.Entry<String,IndexSchema> ele:otherIndexidInfos.entrySet()){
            if (ele.getValue() == null){
                readErrIndexList.add(ele.getKey());
                otherIndexids.remove(ele.getKey());
            }
            else if (ele.getValue().getCommon_info().getSource_name().equals(AccessUtil.ParentChild) ||
                    ele.getValue().getCommon_info().getSource_name().equals(AccessUtil.VipMining) ||
            ele.getValue().getCommon_info().getSource_name().equals(AccessUtil.PoiPlatform)){
                refuseMergeList.add(ele.getKey());
                otherIndexids.remove(ele.getKey());
            }
        }

        if (readErrIndexList.size()>0){
            traceMsg.addEvent("multi_merge read index err",String.join(",",readErrIndexList));
        }
        if (refuseMergeList.size()>0){
            traceMsg.addEvent("multi_merge refuse merge",String.join(",",refuseMergeList));
        }

        if (otherIndexids.size() == 0){
            ControlConst.traceLog(traceMsg,"multi_merge none otherindexids exists error","otherIndexids size is 0",ControlConst.MULTI_MERGE_FAILED_ERROR);
            return null;
        }

        ControlMQSchema.ControlFusionSchema firstControlFusionSchema = new ControlMQSchema.ControlFusionSchema(mainIndexid);
        ControlMQSchema.ControlMultiFusionSchema controlMultiFusionSchema = new ControlMQSchema.ControlMultiFusionSchema(otherIndexids,new ArrayList<>());
        ControlMQSchema controlMQSchema = new ControlMQSchema(firstControlFusionSchema,controlMultiFusionSchema);
        mqInfo.setControl_info(controlMQSchema);

        return new Tuple3<>(controlMessage,priority,messageType);
    }




    private Tuple3<ControlMessage, String, String> processElementMerge(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) {
        MQSchema mqInfo = controlMessageStringStringTuple3.f0.getMqInfo();
        TraceMsg traceMsg = controlMessageStringStringTuple3.f0.getTraceMsg();

        String indexId = mqInfo.getStandard_info().getIndex_id();
        String otherIndexId = mqInfo.getStandard_info().getOther_index_id();
        traceMsg.addEvent("merge indexid",String.format("main_index_id:%s,other_index_id:%s",indexId,otherIndexId));
        IndexSchema indexInfo,otherIndexInfo;
        try {
            indexInfo = GsonUtil.GsonToBean(HbaseUtil.getRowkey(table, indexId, columnFamily, column), IndexSchema.class);
            otherIndexInfo = GsonUtil.GsonToBean(HbaseUtil.getRowkey(table, otherIndexId, columnFamily, column), IndexSchema.class);
        }
        catch (IOException e) {
            ControlConst.traceLog(traceMsg,"merge error", CommonUtil.getStackTrace(e),ControlConst.READ_INDEXID_ERROR);
            return null;
        }
        String sourceName = otherIndexInfo.getCommon_info().getSource_name();
        if (sourceName.equals(AccessUtil.ParentChild) || sourceName.equals(AccessUtil.VipMining) || sourceName.equals(AccessUtil.PoiPlatform)){
            traceMsg.addEvent("merge refused",String.format("other_index_id's source is %s,which can't merge",sourceName));
            traceMsg.addErrorCode(ControlConst.MERGE_REFUSED);
            traceMsg.writeEvents();
            return null;
        }
        return controlMessageStringStringTuple3;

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
}
