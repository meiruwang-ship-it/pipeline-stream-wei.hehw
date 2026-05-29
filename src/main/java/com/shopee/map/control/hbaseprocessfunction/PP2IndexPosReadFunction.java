package com.shopee.map.control.hbaseprocessfunction;

import com.shopee.map.control.Control;
import com.shopee.map.control.ControlConfig;
import com.shopee.map.control.ControlConst;
import com.shopee.map.control.ControlMessage;
import com.shopee.map.schema.Index2PPSchema;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.PP2IndexPosRelSchema;
import com.shopee.map.schema.TraceMsg;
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
import java.util.Map;

import static com.shopee.map.control.Control.LOGGER;


public class PP2IndexPosReadFunction extends ProcessFunction<Tuple3<ControlMessage, String,String>, Tuple3<ControlMessage, String, String>> {
    private Connection con;
    private Table table;
    private String tableName;

    private Boolean hbaseSplitTableEnable;

    private Map<String, String> hbasePp2indexTableNameForRegion;

    private String columnFamily;

    private String column;


    @Override
    public void processElement(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3, ProcessFunction<Tuple3<ControlMessage, String, String>, Tuple3<ControlMessage, String, String>>.Context context, Collector<Tuple3<ControlMessage, String, String>> collector) throws Exception {
        TraceMsg traceMsg = controlMessageStringStringTuple3.f0.getTraceMsg();
        String region = traceMsg.getRegion();
        Tuple2<Table, String> createTableRes = HbaseUtil.createTable(hbasePp2indexTableNameForRegion, tableName, hbaseSplitTableEnable, region, con);
        table = createTableRes.f0;
        traceMsg.addEvent("hbase_pp2index_table_name",createTableRes.f1);

        String type = controlMessageStringStringTuple3.f2;
        Tuple3<ControlMessage, String, String> res;
        switch (type){
            case "update_no_aggregate":
                res = processElementUpdatenoaggregate(controlMessageStringStringTuple3);
                if (res != null){
                    collector.collect(res);
                }
                break;
            case "aggregate":
                res = processElementAggregate(controlMessageStringStringTuple3);
                if (res != null){
                    collector.collect(res);
                }
                break;
            case ControlConst.REFRESH_DELETE:
                res = processElementRefreshDelete(controlMessageStringStringTuple3);
                if (res != null){
                    collector.collect(res);
                }
                break;
            default:
                res = processElementHotFixUpdate(controlMessageStringStringTuple3);
                if (res != null){
                    collector.collect(res);
                }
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

    private Tuple3<ControlMessage, String, String> processElementHotFixUpdate(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) {
        // 运营平台父子点运营复用hot_fix_update处理逻辑，父子点pp需判断当前index_id与历史index_id是否一致；
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;

        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();

        String ppId = mqInfo.getStandard_info().getPp_id();
        String indexId = mqInfo.getStandard_info().getIndex_id();
        if (!ppId.endsWith(AccessUtil.ParentChild)){
            traceMsg.addEvent("normal hot_fix_update pp","ppid:"+ppId);
            return controlMessageStringStringTuple3;
        }
        else {
            traceMsg.addEvent("hot_fix_update parentwithchild pp","ppid:"+ppId);
            String hbaseInfo;
            try {
                hbaseInfo = HbaseUtil.getRowkey(table, ppId, columnFamily, column);
            }
            catch (IOException e){
                ControlConst.traceLog(traceMsg,"hot_fix_update parentwithchild read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_PPID_ERROR);
                return null;
            }
            if (hbaseInfo != null){
                PP2IndexPosRelSchema pp2IndexInfo = GsonUtil.GsonToBean(hbaseInfo, PP2IndexPosRelSchema.class);
                String relationIndexid = pp2IndexInfo.getIndex_id();
                if (!relationIndexid.equals(indexId)){
                    ControlConst.traceLog(traceMsg,"hot_fix_update index_id is different from relation index_id","hot_fix_update index_id："+indexId+",relation index_id:"+relationIndexid,ControlConst.HOT_FIX_UPDATE_PARENTWITHCHILD_ERROR);
                    return null;
                }
                else {
                    traceMsg.addEvent("hot_fix_update index_id is same with relation index_id","index_id:"+indexId);
                    return controlMessageStringStringTuple3;
                }
            }
            else {
                ControlConst.traceLog(traceMsg,"hot_fix_update parentwithchild:ppid not find in relationship","hot_fix_update pp_id:"+ppId,ControlConst.HOT_FIX_UPDATE_PARENTWITHCHILD_ERROR);
                return null;
            }
        }
    }

    private Tuple3<ControlMessage, String, String> processElementRefreshDelete(Tuple3<ControlMessage, String, String> controlMessageStringStringTuple3) {
        ControlMessage controlMessage = controlMessageStringStringTuple3.f0;
        String priority = controlMessageStringStringTuple3.f1;

        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();

        String ppId = mqInfo.getStandard_info().getPp_id();
        if (ppId.endsWith(AccessUtil.ParentChild)){
            traceMsg.addEvent("refresh_delete parentwithchild pp","ppid:"+ppId);
        }
        String hbaseInfo;
        try{
            hbaseInfo = HbaseUtil.getRowkey(table,ppId,columnFamily,column);
        } catch (IOException e) {
            ControlConst.traceLog(traceMsg,"processElementRefreshDelete read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_PPID_ERROR);
            return null;
        }
        if (hbaseInfo == null){
            // 由于重刷场景会将所有的ppid都推送过来，导致会出现之前准入失败+现在也准入失败的数据进来，而这样的数据在关系库中是检索不到的，这属于正常情况。
            traceMsg.addEvent("refresh_delete:ppid not find in relationship","ppid:"+ppId);
            traceMsg.addErrorCode(ControlConst.UPDATE_RELATIONSHIP_FINISHED);
            traceMsg.writeEvents();
            return null;
        }
        else {
            traceMsg.addEvent("refresh_delete processElementRefreshDelete","hbaseInfo:"+hbaseInfo);
            return new Tuple3<>(controlMessage,priority,hbaseInfo);

        }
    }


    public Tuple3<ControlMessage, String, String> processElementUpdatenoaggregate(Tuple3<ControlMessage, String, String> mqSchemaStringStringTuple3) throws IOException {
        //update_no_aggregate场景->从standard中获取ppid->不允许查不到ppid对应的indexid
        ControlMessage controlMessage = mqSchemaStringStringTuple3.f0;
        TraceMsg traceMsg = controlMessage.getTraceMsg();
        MQSchema mqInfo = controlMessage.getMqInfo();
        String pp_id = mqInfo.getStandard_info().getPp_id();
        if (pp_id == null){
            ControlConst.traceLog(traceMsg,"standard update_no_aggregate PP2IndexPosReadFunction error","invalid ppid",ControlConst.UPDATE_NO_AGGREGATE_INVALID_PPID_ERROR);
            return null;
        }
        else {
            String hbaseInfo;
            try {
                hbaseInfo = HbaseUtil.getRowkey(table, pp_id, columnFamily, column);
            }
            catch (Exception e){
                ControlConst.traceLog(traceMsg,"processElementUpdatenoaggregate read hbase error", CommonUtil.getStackTrace(e),ControlConst.READ_PPID_ERROR);
                return null;
            }
            if (hbaseInfo != null){
                traceMsg.addEvent("standard update_no_aggregate PP2IndexPosReadFunction","hbaseInfo:"+hbaseInfo);
                controlMessage.setTraceMsg(traceMsg);
                return new Tuple3<>(controlMessage, mqSchemaStringStringTuple3.f1,hbaseInfo);
            }
            else {
                //对于update_no_aggregate场景下无法获取有效关系数据，增加兜底逻辑，重新聚合融合。
                traceMsg.addEvent("standard update_no_aggregate PP2IndexPosReadFunction","can't find hbaseinfo,convert to aggregate");
//                兜底逻辑中不以null值返回
                return new Tuple3<>(controlMessage, mqSchemaStringStringTuple3.f1,hbaseInfo);
//                return null;
            }
        }

    }

    public Tuple3<ControlMessage, String, String> processElementAggregate(Tuple3<ControlMessage, String, String> mqSchemaStringStringTuple3) throws IOException {
        //aggregate处理场景->从aggregateinfo中获取ppid->允许查询不到ppid对应的indexid
        MQSchema mqInfo = mqSchemaStringStringTuple3.f0.getMqInfo();
        TraceMsg traceMsg = mqSchemaStringStringTuple3.f0.getTraceMsg();
        String ppId = mqInfo.getAggregate_info().getPp_id();
        String hbaseInfo;
        try {
            hbaseInfo = HbaseUtil.getRowkey(table, ppId, columnFamily, column);
        }
        catch (Exception e){
            ControlConst.traceLog(traceMsg,"processElementAggregate read hbase error",CommonUtil.getStackTrace(e),ControlConst.READ_PPID_ERROR);
            return null;
        }
        return new Tuple3<>(mqSchemaStringStringTuple3.f0, mqSchemaStringStringTuple3.f1,hbaseInfo);
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        ControlConfig globalJobParameters = (ControlConfig) getRuntimeContext().getExecutionConfig().getGlobalJobParameters();
//        ControlConfig globalJobParameters = ControlConfig.getInstance(true);
        tableName = globalJobParameters.getHbase_pp2index_table_name();
        hbaseSplitTableEnable = globalJobParameters.getHbase_split_table_enable();
        hbasePp2indexTableNameForRegion = globalJobParameters.getHbase_pp2index_table_name_for_region();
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

}