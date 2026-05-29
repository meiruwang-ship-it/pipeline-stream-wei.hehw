package com.shopee.map.distribute;

import com.shopee.map.control.ControlConfig;
import com.shopee.map.schema.*;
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
import org.apache.hadoop.mapred.lib.DelegatingInputFormat;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

import static com.shopee.map.control.Control.LOGGER;

public class IndexHbaseJoin extends ProcessFunction<Tuple3<MQSchema, String,TraceMsg>, Tuple3<DistributeSchema,String,TraceMsg>> {
    private Connection con;
    private Table indexTable;
    private String tableName;

    private Boolean hbaseSplitTableEnable;
    private Map<String, String> hbaseIndexTableNameForRegion;
    private  String columnFamily;
    private  String column;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        DistributeCofig globalJobParameters = (DistributeCofig) getRuntimeContext().getExecutionConfig().getGlobalJobParameters();
        tableName = globalJobParameters.getHbase_index_table_name();
        hbaseIndexTableNameForRegion = globalJobParameters.getHbase_index_table_name_for_region();
        hbaseSplitTableEnable = globalJobParameters.getHbase_split_table_enable();
        columnFamily = globalJobParameters.getHbase_columnfamily();
        column = globalJobParameters.getHbase_column();

        String passWord = globalJobParameters.getHbase_password();
        String hbaseZookeeperQuorum = globalJobParameters.getHbase_zookeeper_quorum();
        String hbaseZookeeperZnodeParent = globalJobParameters.getHbase_zookeeper_znode_parent();
        String hbaseSecurityAuthentication = globalJobParameters.getHbase_security_authentication();
        con = HbaseUtil.hbaseInit(passWord, hbaseZookeeperQuorum, hbaseZookeeperZnodeParent, hbaseSecurityAuthentication);

    }

    @Override
    public void processElement(Tuple3<MQSchema, String,TraceMsg> mqSchemaStringTuple2, ProcessFunction<Tuple3<MQSchema, String,TraceMsg>, Tuple3<DistributeSchema,String,TraceMsg>>.Context context, Collector<Tuple3<DistributeSchema,String,TraceMsg>> collector) throws Exception {
        MQSchema mqSchema = mqSchemaStringTuple2.f0;
        String priority = mqSchemaStringTuple2.f1;
        TraceMsg traceMsg = mqSchemaStringTuple2.f2;
        // mq info中带有原始的region信息
        String region = mqSchema.getRegion();
        Tuple2<Table, String> createTableRes = HbaseUtil.createTable(hbaseIndexTableNameForRegion, tableName, hbaseSplitTableEnable, region, con);
        indexTable = createTableRes.f0;
        traceMsg.addEvent("hbase_index_table_name",createTableRes.f1);
        // 无需考虑ControlMultiFusionSchema，前面模块已拦截
        ControlMQSchema controlInfo = mqSchema.getControl_info();
        // 融合使用，需要保留的index信息
        ControlMQSchema.ControlFusionSchema firstControlFusionSchema = controlInfo.getFirstControlFusionSchema();
        // 融合使用，需要删除的index信息
        ControlMQSchema.ControlFusionSchema secondControlFusionSchema = controlInfo.getSecondControlFusionSchema();
        // 运营平台，父子点数据实时下发
        ControlMQSchema.ControlAddParentchildRelationSchema controlAddParentchildRelationSchema = controlInfo.getControlAddParentchildRelationSchema();

        if (firstControlFusionSchema != null){
            TraceMsg traceMsg1 = traceMsg.clone();
            traceMsg1.addEvent("firstControlFusionSchema is not null","firstControlFusionSchema:"+GsonUtil.BeanToJson(firstControlFusionSchema));
            Distribute.LOGGER.info("firstControlFusionSchema:"+GsonUtil.BeanToJson(firstControlFusionSchema));
            String indexId = firstControlFusionSchema.getIndex_id();
            String indexInfo = HbaseUtil.getRowkey(indexTable,indexId,columnFamily,column);
            if (indexInfo == null){
                // 母库hbase数据获取异常
                DistributeConst.traceLog(traceMsg1,"read hbase index error","indexid:"+indexId,DistributeConst.READ_HBASE_INDEX_ERROR);
                Distribute.LOGGER.error("can not get indexInfo from indextable");
            }
            else {
                traceMsg1.addEvent("read index hbase success","hbase info:"+indexInfo);
                Distribute.LOGGER.info("hbase info:"+indexInfo);
                DistributeSchema distributeSchema;
                IndexSchema indexSchema = GsonUtil.GsonToBean(indexInfo, IndexSchema.class);
                // 完整度检查
                String completenessType = indexSchema.getCompletenessType();
                traceMsg1.addEvent("get index completenesstype","completenesstype:"+completenessType);
                if (completenessType == null){
                    // 获取不到完整度
                    DistributeConst.traceLog(traceMsg1,"get index completenesstype error","index info:"+indexInfo,DistributeConst.GET_INDEX_COMPLETENESSTYPE_ERROR);
                    Distribute.LOGGER.error("get completeness type error");

                } else if (!completenessType.equals("0")) {
                    traceMsg1.addEvent("get completenessType success,need to distribute","completenessType:"+completenessType);
                    // 只有完整度非0的数据才进行下发
                    // 需要check 成品的状态，is_deleted = True的数据要置为删除状态
                    boolean indexState = indexSchema.is_deleted();
                    traceMsg1.addEvent("ruanshan state","indexState:"+indexState);


                    if (indexState){
                        // delete
                        String indexSchemaIndexId = indexSchema.getIndex_id();
                        distributeSchema = new DistributeSchema(indexSchema);
                        distributeSchema.setDistributionstate(DistributeSchema.DistributionState.DELETE);
                    }
                    else {
                        // update
                        distributeSchema = new DistributeSchema(indexSchema);
                        distributeSchema.setDistributionstate(DistributeSchema.DistributionState.UPDATE);
                    }
                    traceMsg1.addEvent("generate distributeSchema",GsonUtil.BeanToJson(distributeSchema));
                    Distribute.LOGGER.info("distributeSchema:"+GsonUtil.BeanToJson(distributeSchema));
                    collector.collect(new Tuple3<>(distributeSchema,priority,traceMsg1));
                }
                else {
                    // 完整度为0，构造为删除消息体进行下发
                    traceMsg1.addEvent("get completenessType success,need to distribute","completenessType:"+completenessType);
                    String index_id = indexSchema.getIndex_id();
                    DistributeSchema distributeSchema1 = new DistributeSchema(indexSchema);
                    distributeSchema1.setDistributionstate(DistributeSchema.DistributionState.DELETE);
                    traceMsg1.addEvent("completenessType is 0,construct to delete msg","distributeSchema:"+GsonUtil.BeanToJson(distributeSchema1));

                    collector.collect(new Tuple3<>(distributeSchema1,priority,traceMsg1));
                }

            }
        }
        if (secondControlFusionSchema != null){
            TraceMsg traceMsg2 = traceMsg.clone();
            traceMsg2.addEvent("secondControlFusionSchema is not null","secondControlFusionSchema:"+GsonUtil.BeanToJson(secondControlFusionSchema));
            Distribute.LOGGER.info("secondControlFusionSchema:"+GsonUtil.BeanToJson(secondControlFusionSchema));
            String indexId = secondControlFusionSchema.getIndex_id();
            String indexInfo = HbaseUtil.getRowkey(indexTable,indexId,columnFamily,column);
            if (indexInfo == null){
                // 母库hbase数据获取异常
                DistributeConst.traceLog(traceMsg2,"read hbase index error","indexid:"+indexId,DistributeConst.READ_HBASE_INDEX_ERROR);
                Distribute.LOGGER.error("can not get indexInfo from indextable");
            }
            else {
                IndexSchema indexSchema = GsonUtil.GsonToBean(indexInfo, IndexSchema.class);
                DistributeSchema distributeSchema = new DistributeSchema(indexSchema);
                distributeSchema.setDistributionstate(DistributeSchema.DistributionState.DELETE);
                traceMsg2.addEvent("generate distributeSchema", GsonUtil.BeanToJson(distributeSchema));
                collector.collect(new Tuple3<>(distributeSchema, priority, traceMsg2));
            }
        }

        if(controlAddParentchildRelationSchema != null) {
            TraceMsg traceMsg3 = traceMsg.clone();
            traceMsg3.addEvent("controlAddParentchildRelationSchema is not null", "controlAddParentchildRelationSchema:" + GsonUtil.BeanToJson(controlAddParentchildRelationSchema));
            String indexId = controlAddParentchildRelationSchema.getIndex_id();
            String indexInfo = HbaseUtil.getRowkey(indexTable, indexId, columnFamily, column);
            if (indexInfo == null) {
                // 母库hbase数据获取异常
                DistributeConst.traceLog(traceMsg3, "read hbase index error", "indexid:" + indexId, DistributeConst.READ_HBASE_INDEX_ERROR);
            } else {
                traceMsg3.addEvent("read index hbase success", "hbase info:" + indexInfo);
                DistributeSchema distributeSchema;
                IndexSchema indexSchema = GsonUtil.GsonToBean(indexInfo, IndexSchema.class);
                // 运营平台父子点直接下发
                distributeSchema = new DistributeSchema(indexSchema);
                distributeSchema.setDistributionstate(DistributeSchema.DistributionState.UPDATE);
                traceMsg3.addEvent("generate distributeSchema",GsonUtil.BeanToJson(distributeSchema));
                collector.collect(new Tuple3<>(distributeSchema,priority,traceMsg3));
            }
        }

        if (indexTable != null){
            try {
                indexTable.close();
            }catch (IOException ex){
                LOGGER.error("table close exception", CommonUtil.getStackTrace(ex));
            }
        }
    }

    @Override
    public void close() throws Exception {
        if (indexTable != null){
            try {
                indexTable.close();
            }catch (IOException ex){
                throw new RuntimeException("table close exception");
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
