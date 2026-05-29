package com.shopee.map.control.hbaseprocessfunction;

import com.shopee.map.control.ControlConfig;
import com.shopee.map.control.ControlConst;
import com.shopee.map.control.ControlMessage;
import com.shopee.map.schema.*;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import com.shopee.map.utils.HbaseUtil;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.BufferedMutator;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Table;
import org.apache.kafka.common.protocol.types.Field;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.stream.Collectors;

import static com.shopee.map.control.Control.LOGGER;
import static com.shopee.map.utils.AccessUtil.PoiPlatform;

public class HbaseWriteFunction extends ProcessFunction<Tuple4<Boolean, ControlMessage, String,Boolean>, Tuple2<ControlMessage, String>> {
    private Connection con;
    private String pp2indexpostableName;
    private String pp2indexnegtableName;
    private String index2pptableName;
    private String index2indextableName;
    private String columnFamily;
    private String column;

    private Map<String, String> hbasePp2indexTableNameForRegion;
    private Map<String, String> hbasePp2indexreverseTableNameForRegion;
    private Map<String, String> hbaseIndex2ppTableNameForRegion;
    private Map<String, String> hbaseIndex2indexTableNameForRegion;
    private Boolean hbaseSplitTableEnable;



    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        ControlConfig globalJobParameters = (ControlConfig) getRuntimeContext().getExecutionConfig().getGlobalJobParameters();
        pp2indexpostableName = globalJobParameters.getHbase_pp2index_table_name();
        hbasePp2indexTableNameForRegion = globalJobParameters.getHbase_pp2index_table_name_for_region();
        pp2indexnegtableName = globalJobParameters.getHbase_pp2indexreverse_table_name();
        hbasePp2indexreverseTableNameForRegion = globalJobParameters.getHbase_pp2indexreverse_table_name_for_region();
        index2pptableName = globalJobParameters.getHbase_index2pp_table_name();
        hbaseIndex2ppTableNameForRegion = globalJobParameters.getHbase_index2pp_table_name_for_region();
        index2indextableName = globalJobParameters.getHbase_index2index_table_name();
        hbaseIndex2indexTableNameForRegion = globalJobParameters.getHbase_index2index_table_name_for_region();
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

    @Override
    public void processElement(Tuple4<Boolean, ControlMessage, String,Boolean> booleanMQSchemaStringTuple4, ProcessFunction<Tuple4<Boolean, ControlMessage, String,Boolean>, Tuple2<ControlMessage, String>>.Context context, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {

        //isOutputToAggregate:标识是否需要发往聚合模块，默认为false，出现反关系时置为true
        Boolean isOutputToAggregate = Boolean.FALSE;

        Boolean fussionState = booleanMQSchemaStringTuple4.f0;
        ControlMessage controlMessage = booleanMQSchemaStringTuple4.f1;
        String priority = booleanMQSchemaStringTuple4.f2;

        MQSchema mqInfo = controlMessage.getMqInfo();
        TraceMsg traceMsg = controlMessage.getTraceMsg();

        traceMsg.addEvent("update the relation","mqinfo："+GsonUtil.BeanToJson(mqInfo));

        String index2pptableNameOrigin;
        String pp2indexpostableNameOrigin;
        String index2indextableNameOrigin;
        String pp2indexnegtableNameOrigin;

        if (hbasePp2indexTableNameForRegion.get("id").equals("MAP:map_poi__pp_index_relationship_id")){
            index2pptableNameOrigin = "MAP:map_poi__index_pps_relationship";
            pp2indexpostableNameOrigin = "MAP:map_poi__pp_index_relationship";
            index2indextableNameOrigin = "MAP:map_poi__index_index_relationship";
            pp2indexnegtableNameOrigin = "MAP:map_poi__pp_indexs_reverse_relationship";
        }
        else {
            index2pptableNameOrigin = "TEST:map_poi__index_pps_relationship";
            pp2indexpostableNameOrigin = "TEST:map_poi__pp_index_relationship";
            index2indextableNameOrigin = "TEST:map_poi__index_index_relationship";
            pp2indexnegtableNameOrigin = "TEST:map_poi__pp_indexs_reverse_relationship";
        }



        // hbase table初始化
        traceMsg.addEvent("index_2_pp_table_info", "hbaseIndex2ppTableNameForRegion: " + hbaseIndex2ppTableNameForRegion + ", index2pptableName: " + index2pptableNameOrigin + ", hbaseSplitTableEnable: " + hbaseSplitTableEnable);
        Tuple2<Table, String> index2ppInfo = HbaseUtil.createTable(hbaseIndex2ppTableNameForRegion, index2pptableNameOrigin, hbaseSplitTableEnable, traceMsg.getRegion(), con);
        traceMsg.addEvent("ret", "index2ppInfo: " + index2ppInfo);
        Table index2ppTable = index2ppInfo.f0;
        Tuple2<Table, String> pp2indexInfo = HbaseUtil.createTable(hbasePp2indexTableNameForRegion, pp2indexpostableNameOrigin, hbaseSplitTableEnable, traceMsg.getRegion(), con);
        Table pp2indexposTable = pp2indexInfo.f0;
        Tuple2<Table, String> index2indexInfo = HbaseUtil.createTable(hbaseIndex2indexTableNameForRegion, index2indextableNameOrigin, hbaseSplitTableEnable, traceMsg.getRegion(), con);
        Table index2indexTable = index2indexInfo.f0;
        Tuple2<Table, String> pp2indexnegInfo = HbaseUtil.createTable(hbasePp2indexreverseTableNameForRegion, pp2indexnegtableNameOrigin, hbaseSplitTableEnable, traceMsg.getRegion(), con);
        Table pp2indexnegTable = pp2indexnegInfo.f0;
        Tuple2<BufferedMutator, String> index2ppTableBufferInfo = HbaseUtil.createTableBuffer(hbaseIndex2ppTableNameForRegion, index2pptableNameOrigin, hbaseSplitTableEnable, traceMsg.getRegion(), con);
        BufferedMutator index2ppTableBuffer = index2ppTableBufferInfo.f0;
        Tuple2<BufferedMutator, String> pp2indexTableBufferInfo = HbaseUtil.createTableBuffer(hbasePp2indexTableNameForRegion, pp2indexpostableNameOrigin, hbaseSplitTableEnable, traceMsg.getRegion(), con);
        BufferedMutator pp2indexposTableBuffer = pp2indexTableBufferInfo.f0;
        Tuple2<BufferedMutator, String> index2indexTableBufferInfo = HbaseUtil.createTableBuffer(hbaseIndex2indexTableNameForRegion, index2indextableNameOrigin, hbaseSplitTableEnable, traceMsg.getRegion(), con);
        BufferedMutator index2indexTableBuffer = index2indexTableBufferInfo.f0;
        Tuple2<BufferedMutator, String> pp2indexnegTableBufferInfo = HbaseUtil.createTableBuffer(hbasePp2indexreverseTableNameForRegion, pp2indexnegtableNameOrigin, hbaseSplitTableEnable, traceMsg.getRegion(), con);
        BufferedMutator pp2indexnegTableBuffer = pp2indexnegTableBufferInfo.f0;

        index2pptableName = index2ppInfo.f1;
        pp2indexpostableName = pp2indexInfo.f1;
        index2indextableName = index2indexInfo.f1;
        pp2indexnegtableName = pp2indexnegInfo.f1;

        traceMsg.addEvent("hbase_write_index2pps_table_name",index2pptableName);
        traceMsg.addEvent("hbase_write_pp2index_table_name",pp2indexpostableName);
        traceMsg.addEvent("hbase_write_index2index_table_name",index2indextableName);
        traceMsg.addEvent("hbase_write_pp2indexneg_table_name",pp2indexnegtableName);



        try
//                (Tuple2<Table, String> stringTuple2 = HbaseUtil.createTable(hbaseIndex2ppTableNameForRegion, index2pptableName, hbaseSplitTableEnable, booleanMQSchemaStringTuple4.f1.getTraceMsg().getRegion(), con);
//             Table index2ppTable = con.getTable(TableName.valueOf(index2pptableName));
//             Table pp2indexposTable = con.getTable(TableName.valueOf(pp2indexpostableName));
//             Table index2indexTable = con.getTable(TableName.valueOf(index2indextableName));
//             Table pp2indexnegTable = con.getTable(TableName.valueOf(pp2indexnegtableName));
//             //hbase BufferedMutator初始化
//             BufferedMutator index2ppTableBuffer = con.getBufferedMutator(TableName.valueOf(index2pptableName));
//             BufferedMutator pp2indexposTableBuffer = con.getBufferedMutator(TableName.valueOf(pp2indexpostableName));
//             BufferedMutator index2indexTableBuffer = con.getBufferedMutator(TableName.valueOf(index2indextableName));
//             BufferedMutator pp2indexnegTableBuffer = con.getBufferedMutator(TableName.valueOf(pp2indexnegtableName));)
        {
            if (fussionState){
                //更新关系库前打日志-作为输出标识
                ControlMQSchema controlInfo = mqInfo.getControl_info();
                ControlMQSchema.ControlFusionSchema firstControlFusionSchema = controlInfo.getFirstControlFusionSchema();
                ControlMQSchema.ControlFusionSchema secondControlFusionSchema = controlInfo.getSecondControlFusionSchema();
                ControlMQSchema.ControlMultiFusionSchema controlMultiFusionSchema = controlInfo.getControlMultiFusionSchema();

            /*
            四种场景：
            1 只带有firstControlFusionSchema，单一indexid的关系变化均包含
            2 只带有secondControlFusionSchema，热修删除（hot_fix_delete）\重聚删除\split删除
            3 带有firstControlFusionSchema与secondControlFusionSchema，两个indexid之间的关系变化，如现有的merge场景
            4 带有firstControlFusionSchema与controlMultiFusionSchema，多个indexid之间的关系变化，如现有的multi_merge场景
             */

                // 针对datamining 直传control的数据，由于不涉及到关系变更，无需更新关系。
                if (controlMessage.getMqInfo().getControl_info() != null && controlMessage.getMqInfo().getControl_info().getFirstControlFusionSchema() != null && controlMessage.getMqInfo().getControl_info().getFirstControlFusionSchema().getOperationType() != null){
                    traceMsg.addEvent("datamining label source","no need to update relation");
                    traceMsg.addErrorCode(ControlConst.UPDATE_RELATIONSHIP_FINISHED);
                    traceMsg.writeEvents();
                    return;
                }


                // 针对poi_platform 增肌父子关系直传总控的数据，由于不涉及到关系变更，无需更新关系。

                if (controlMessage.getMqInfo().getControl_info() != null && controlMessage.getMqInfo().getControl_info().getControlAddParentchildRelationSchema() != null){
                    traceMsg.addEvent("poi_platform add parentchild relationship","no need to update relation");
                    traceMsg.addErrorCode(ControlConst.UPDATE_RELATIONSHIP_FINISHED);
                    traceMsg.writeEvents();
                    return;

                }

                if (firstControlFusionSchema != null && secondControlFusionSchema == null && controlMultiFusionSchema == null){
                    traceMsg.addEvent("firstControlFusionSchema is not null and secondControlFusionSchema is null","firstControlFusionSchema:"+GsonUtil.BeanToJson(firstControlFusionSchema));
                    String indexId = firstControlFusionSchema.getIndex_id();
                    List<String> ppIds = firstControlFusionSchema.getPp_ids();
                    String addPpId = firstControlFusionSchema.getAdd_pp_id();
                    String delPpId = firstControlFusionSchema.getDel_pp_id();
                    String reversePpId = firstControlFusionSchema.getReverse_pp_id();
                    String reverseNoRelatioshipPpId = firstControlFusionSchema.getReverse_no_relatioship_pp_id();
                    if (addPpId != null || delPpId !=null || reversePpId != null || reverseNoRelatioshipPpId != null){
                        // 增删都会产生index-pps的关系变动
                        String index2ppsHbaseInfo = GsonUtil.BeanToJson(new Index2PPSchema(indexId, ppIds));
                        try {
                            HbaseUtil.putRowkey(index2ppTableBuffer,indexId,columnFamily,column,index2ppsHbaseInfo);
                        }
                        catch (IOException e){
                            ControlConst.traceLog(traceMsg,"update "+index2pptableName+ " error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_INDEX2PPS_ERROR);
                            return;
                        }
                        traceMsg.addEvent("update "+index2pptableName,index2ppsHbaseInfo);

                        if(reversePpId != null){
                            //反转场景：删除pp->index正向关系，并增加pp->indexids反向关系
                            List<String> reverseIndexids;
                            HbaseUtil.delRowkey(pp2indexposTable,reversePpId);
                            traceMsg.addEvent("update "+pp2indexpostableName,"delete ppid:"+reversePpId);

                            String hbaseInfo = HbaseUtil.getRowkey(pp2indexnegTable, reversePpId, columnFamily, column);
                            if (hbaseInfo == null){
                                reverseIndexids = new ArrayList<>(Collections.singletonList(indexId));
                            }
                            else {
                                List<String> existreverseIndexids = GsonUtil.GsonToBean(hbaseInfo, PP2IndexNegRelSchema.class).getReverse_index_ids();
                                existreverseIndexids.add(indexId);
                                reverseIndexids = existreverseIndexids.stream().distinct().collect(Collectors.toList());
                            }
                            PP2IndexNegRelSchema pp2IndexNegRelInfo = new PP2IndexNegRelSchema(reversePpId, reverseIndexids);
                            String pp2IndexNegRelInfos = GsonUtil.BeanToJson(pp2IndexNegRelInfo);
                            try{
                                HbaseUtil.putRowkey(pp2indexnegTableBuffer,reversePpId,columnFamily,column, pp2IndexNegRelInfos);
                            }
                            catch (IOException e){
                                ControlConst.traceLog(traceMsg,"update "+pp2indexnegtableName+ " error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_PP2INDEXSREV_ERROR);
                                return;
                            }
                            traceMsg.addEvent("update "+pp2indexnegtableName,pp2IndexNegRelInfos);
                            // 将pp->indexids反向关系保留下来，供聚合使用
                            isOutputToAggregate = Boolean.TRUE;
                            ControlMQSchema.ControlAggregateSchema controlAggregateSchema = new ControlMQSchema.ControlAggregateSchema(reversePpId, reverseIndexids);
                            controlInfo.setControlAggregateSchema(controlAggregateSchema);
                            mqInfo.setControl_info(controlInfo);
                        }

                        if (delPpId != null){
                            //删除场景：删除pp->index正向关系
                            try {
                                HbaseUtil.delRowkey(pp2indexposTable,delPpId);
                            }
                            catch (IOException e){
                                ControlConst.traceLog(traceMsg,"update "+pp2indexpostableName+ " error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_PP2INDEXPOS_ERROR);
                                return;
                            }
                            traceMsg.addEvent("update "+pp2indexpostableName,"delete ppid:"+delPpId);
                        }

                        //新增场景置于最后，避免出现新增后又误删除的场景
                        if (addPpId != null){
                            //新增场景：增加pp->index正向关系
                            //一致性保障：全量更新  --去除一致性保障，只更新需要更新的数据。
                            // 优化逻辑：修正为批式写入
                            HashMap<String, String> putInfo = new HashMap<>();
//                            ppIds.forEach(i->{
//                                String pp2indexPosHbaseInfo = GsonUtil.BeanToJson(new PP2IndexPosRelSchema(i, indexId));
//                                putInfo.put(i,pp2indexPosHbaseInfo);
//                            });
                            String pp2indexPosHbaseInfo = GsonUtil.BeanToJson(new PP2IndexPosRelSchema(addPpId, indexId));
                            putInfo.put(addPpId,pp2indexPosHbaseInfo);

                            try {
                                HbaseUtil.multiPut(pp2indexposTableBuffer,columnFamily,column,putInfo);
                                traceMsg.addEvent("update "+pp2indexpostableName,putInfo.toString());
                            }
                            catch (IOException e){
                                ControlConst.traceLog(traceMsg,"update "+pp2indexpostableName+" error", CommonUtil.getStackTrace(e),ControlConst.UPDATE_PP2INDEXPOS_ERROR);
                                return;
                            }
                        }

                        if (reverseNoRelatioshipPpId != null){
                            /* reverseNoRelatioshipPpId:适用于split-no-reverse场景
                            * 对应的reverseNoRelatioshipPpId不需要写反关系，但需要读取历史反关系，并发往聚合重聚。
                            * 删除reverseNoRelatioshipPpId2indexid关系，不写反关系
                            * */
                            List<String> reverseIndexids;
                            try {
                                HbaseUtil.delRowkey(pp2indexposTable,reverseNoRelatioshipPpId);
                            }
                            catch (IOException ex){
                                ControlConst.traceLog(traceMsg,"delete "+pp2indexpostableName+" error",CommonUtil.getStackTrace(ex),ControlConst.DELETE_PPID_ERROR);
                                return;
                            }
                            traceMsg.addEvent("update "+pp2indexpostableName,"delete ppid:"+reverseNoRelatioshipPpId);
                            String hbaseInfo;
                            try {
                                hbaseInfo = HbaseUtil.getRowkey(pp2indexnegTable, reverseNoRelatioshipPpId, columnFamily, column);
                            }catch (IOException ex){
                                ControlConst.traceLog(traceMsg,"read "+pp2indexnegtableName+" error",CommonUtil.getStackTrace(ex),ControlConst.READ_PPID_ERROR);
                                return;
                            }
                            if (hbaseInfo != null){
                                PP2IndexNegRelSchema pp2IndexNegRelInfo = GsonUtil.GsonToBean(hbaseInfo, PP2IndexNegRelSchema.class);
                                reverseIndexids = pp2IndexNegRelInfo.getReverse_index_ids();
                            }
                            else {
                                reverseIndexids = new ArrayList<>();
                            }
                            // 构造control2aggregate消息体
                            ControlMQSchema.ControlAggregateSchema controlAggregateInfo = new ControlMQSchema.ControlAggregateSchema(reverseNoRelatioshipPpId, reverseIndexids);
                            traceMsg.addEvent("split no reverse controlAggregateInfo","controlAggregateInfo:"+GsonUtil.BeanToJson(controlAggregateInfo));
                            mqInfo.getControl_info().setControlAggregateSchema(controlAggregateInfo);
                            // 打标，识别是否需要发往聚合模块
                            isOutputToAggregate = Boolean.TRUE;
                        }
                    }
                }
                else if (firstControlFusionSchema == null && secondControlFusionSchema != null && controlMultiFusionSchema == null) {
                    // hot_fix_delete场景：关系库正常更新，母库置为黑洞即可 addPpId != null
                    //  aggregate产生的indexid与关系库中indexid不一致，且关系库中indexid只包含一个pp时，会对关系库中indexid进行删除操作 delPpId != null
                    // split-specified-cluster场景：分拆后的index_id不再包含pp数据，而且拆离的pp_id不需要重聚（强制绑定到指定簇），会对关系库中的index_id进行删除操作。 del_pp_id != null
                    // split-independent-cluster场景：分拆后的index_id不再包含pp数据，而且拆离的pp_id不需要重聚（强制独立成簇），会对关系库中的index_id进行删除操作。 del_pp_id ！= null
                    // split场景分拆后的indexid不再包含pp数据，原indexid需删除，reverseppid发往聚合重聚,reverse_pp_id != null
                    // split-no-reverse场景分拆后的indexid不再包含pp数据，原indexid需删除，reverseNoRelatioshipPpId发往聚合重聚，reverseNoRelatioshipPpId ！= null
                    traceMsg.addEvent("firstControlFusionSchema is null and secondControlFusionSchema is not null","secondControlFusionSchema:"+GsonUtil.BeanToJson(secondControlFusionSchema));
                    String indexId = secondControlFusionSchema.getIndex_id();
                    List<String> ppIds = secondControlFusionSchema.getPp_ids();
                    String addPpId = secondControlFusionSchema.getAdd_pp_id();
                    String delPpId = secondControlFusionSchema.getDel_pp_id();
                    String reversePpId = secondControlFusionSchema.getReverse_pp_id();
                    String reverseNoRelatioshipPpId = secondControlFusionSchema.getReverse_no_relatioship_pp_id();
                    if (addPpId != null){
                        // 热修删除场景，产生index-pps的关系变动，正常新增关系
                        String index2ppsHbaseInfo = GsonUtil.BeanToJson(new Index2PPSchema(indexId, ppIds));
                        try{
                            HbaseUtil.putRowkey(index2ppTableBuffer,indexId,columnFamily,column,index2ppsHbaseInfo);
                        }
                        catch (IOException e){
                            ControlConst.traceLog(traceMsg,"update "+index2pptableName+ " error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_INDEX2PPS_ERROR);
                            return;
                        }
                        traceMsg.addEvent("update "+index2pptableName,index2ppsHbaseInfo);

                        //新增场景：增加pp->index正向关系  去除强一致性保障 with huajie
                        HashMap<String, String> putInfo = new HashMap<>();
//                        ppIds.forEach(i->{
//                            String pp2indexPosHbaseInfo = GsonUtil.BeanToJson(new PP2IndexPosRelSchema(i, indexId));
//                            putInfo.put(i,pp2indexPosHbaseInfo);
//                        });
                        String pp2indexPosHbaseInfo = GsonUtil.BeanToJson(new PP2IndexPosRelSchema(addPpId, indexId));
                        putInfo.put(addPpId,pp2indexPosHbaseInfo);
                        try {
                            HbaseUtil.multiPut(pp2indexposTableBuffer,columnFamily,column,putInfo);
                            traceMsg.addEvent("update "+pp2indexpostableName,putInfo.toString());
                        }
                        catch (IOException e){
                            ControlConst.traceLog(traceMsg,"update "+pp2indexpostableName+" error", CommonUtil.getStackTrace(e),ControlConst.UPDATE_PP2INDEXPOS_ERROR);
                            return;
                        }
                        }
                    if (delPpId != null){
                        // aggregate产生的indexid与关系库中indexid不一致，且关系库中indexid只包含一个pp时，会对关系库中indexid进行删除操作
                        // split-specified-cluster场景：分拆后的index_id不再包含pp数据，而且拆离的pp_id不需要重聚（强制绑定到指定簇），会对关系库中的index_id进行删除操作
                        // split-independent-cluster场景：分拆后的index_id不再包含pp数据，而且拆离的pp_id不需要重聚（强制独立成簇），会对关系库中的index_id进行删除操作
                        try {
                            HbaseUtil.delRowkey(index2ppTable,indexId);
                            traceMsg.addEvent("update "+index2pptableName,"delete indexid:"+indexId);
                            HbaseUtil.delRowkey(pp2indexposTable,delPpId);
                            traceMsg.addEvent("update "+pp2indexpostableName,"delete ppid:"+delPpId);
                            HbaseUtil.multiDel(pp2indexposTableBuffer,new ArrayList<>(ppIds));
                            traceMsg.addEvent("update "+pp2indexpostableName,"delete ppids"+ppIds);
                        }
                        catch (IOException e){
                            ControlConst.traceLog(traceMsg,"update "+index2pptableName+ " error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_INDEX2PPS_ERROR);
                            return;
                        }
                    }
                    if (reversePpId != null){
                        //split场景分拆后的indexid不再包含pp数据，关系库原indexid需删除，增加反关系，reverseppid发往聚合重聚
                        try {
                            HbaseUtil.delRowkey(index2ppTable,indexId);
                            traceMsg.addEvent("update "+index2pptableName,"delete indexid:"+indexId);
                            HbaseUtil.delRowkey(pp2indexposTable,reversePpId);
                            traceMsg.addEvent("update "+pp2indexpostableName,"delete ppid:"+reversePpId);
                            HbaseUtil.multiDel(pp2indexposTableBuffer,new ArrayList<>(ppIds));
                            traceMsg.addEvent("update "+pp2indexpostableName,"delete ppids"+ppIds);
                        }
                        catch (IOException e){
                            ControlConst.traceLog(traceMsg,"update "+index2pptableName+ " error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_INDEX2PPS_ERROR);
                            return;
                        }
                        List<String> reverseIndexids;
                        String hbaseInfo = HbaseUtil.getRowkey(pp2indexnegTable, reversePpId, columnFamily, column);
                        if (hbaseInfo == null){
                            reverseIndexids = new ArrayList<>(Collections.singletonList(indexId));
                        }
                        else {
                            List<String> existreverseIndexids = GsonUtil.GsonToBean(hbaseInfo, PP2IndexNegRelSchema.class).getReverse_index_ids();
                            existreverseIndexids.add(indexId);
                            reverseIndexids = existreverseIndexids.stream().distinct().collect(Collectors.toList());
                        }
                        PP2IndexNegRelSchema pp2IndexNegRelInfo = new PP2IndexNegRelSchema(reversePpId, reverseIndexids);
                        String pp2IndexNegRelInfos = GsonUtil.BeanToJson(pp2IndexNegRelInfo);
                        try{
                            HbaseUtil.putRowkey(pp2indexnegTableBuffer,reversePpId,columnFamily,column, pp2IndexNegRelInfos);
                            traceMsg.addEvent("update "+pp2indexnegtableName,pp2IndexNegRelInfos);
                        }
                        catch (IOException e){
                            ControlConst.traceLog(traceMsg,"update "+pp2indexnegtableName+ " error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_PP2INDEXSREV_ERROR);
                            return;
                        }
                        // 将pp->indexids反向关系保留下来，供聚合使用
                        isOutputToAggregate = Boolean.TRUE;
                        ControlMQSchema.ControlAggregateSchema controlAggregateSchema = new ControlMQSchema.ControlAggregateSchema(reversePpId, reverseIndexids);
                        controlInfo.setControlAggregateSchema(controlAggregateSchema);
                        mqInfo.setControl_info(controlInfo);
                    }
                    if (reverseNoRelatioshipPpId != null){
                        // split-no-reverse场景分拆的indexid不再包含pp数据，关系库原indexid需删除，不需要增加新的反关系，reverseNoRelatioshipPpId需发往聚合重聚
                        try {
                            HbaseUtil.delRowkey(index2ppTable,indexId);
                            traceMsg.addEvent("update "+index2pptableName,"delete indexid:"+indexId);
                            HbaseUtil.delRowkey(pp2indexposTable,reverseNoRelatioshipPpId);
                            traceMsg.addEvent("update "+pp2indexpostableName,"delete ppid:"+reverseNoRelatioshipPpId);
                            HbaseUtil.multiDel(pp2indexposTableBuffer,new ArrayList<>(ppIds));
                            traceMsg.addEvent("update "+pp2indexpostableName,"delete ppids"+ppIds);
                        }
                        catch (IOException ex){
                            ControlConst.traceLog(traceMsg,"update "+index2pptableName +" error",CommonUtil.getStackTrace(ex),ControlConst.UPDATE_INDEX2PPS_ERROR);
                            return;
                        }
                        List<String> reverseIndexids;
                        String hbaseInfo;
                        try {
                            hbaseInfo = HbaseUtil.getRowkey(pp2indexnegTable, reverseNoRelatioshipPpId, columnFamily, column);
                        }
                        catch (IOException ex){
                            ControlConst.traceLog(traceMsg,"read "+pp2indexnegtableName+" error",CommonUtil.getStackTrace(ex),ControlConst.READ_PPID_ERROR);
                            return;
                        }
                        if (hbaseInfo != null){
                            PP2IndexNegRelSchema pp2IndexNegRelInfo = GsonUtil.GsonToBean(hbaseInfo, PP2IndexNegRelSchema.class);
                            reverseIndexids = pp2IndexNegRelInfo.getReverse_index_ids();
                        }
                        else {
                            reverseIndexids = new ArrayList<>();
                        }
                        // 构造control2aggregate消息体
                        ControlMQSchema.ControlAggregateSchema controlAggregateInfo = new ControlMQSchema.ControlAggregateSchema(reverseNoRelatioshipPpId, reverseIndexids);
                        traceMsg.addEvent("split no reverse controlAggregateInfo","controlAggregateInfo:"+GsonUtil.BeanToJson(controlAggregateInfo));
                        mqInfo.getControl_info().setControlAggregateSchema(controlAggregateInfo);
                        // 打标，识别是否需要发往聚合模块
                        isOutputToAggregate = Boolean.TRUE;

                    }
                }
                else if (firstControlFusionSchema != null && secondControlFusionSchema != null && controlMultiFusionSchema == null) {
                    traceMsg.addEvent("firstControlFusionSchema is not null and secondControlFusionSchema is not null","");
                    String saveIndexid = firstControlFusionSchema.getIndex_id();
                    String delIndexid = secondControlFusionSchema.getIndex_id();
                    List<String> savePpidList = firstControlFusionSchema.getPp_ids();
                    List<String> delPpidList = secondControlFusionSchema.getPp_ids();
                    traceMsg.addEvent("saveIndexid and delIndexid","saveIndexid:"+saveIndexid+" delIndexid:"+delIndexid);
                    if (savePpidList != null && delPpidList != null){
                        //删除delIndexid相关关系
                        try {
                            HbaseUtil.delRowkey(index2ppTable,delIndexid);
                        }
                        catch (IOException e){
                            ControlConst.traceLog(traceMsg,"update "+index2pptableName+ " error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_INDEX2PPS_ERROR);
                            return;
                        }

                        traceMsg.addEvent("update "+index2pptableName,"delete indexid:"+delIndexid);
                        // 需要merge的pp_id重写时会直接覆盖，无需删除
//                        delPpidList.forEach(i->{
//                            try {
//                                HbaseUtil.delRowkey(pp2indexposTable,i);
//                                traceMsg.addEvent("update "+pp2indexpostableName,"delete ppid:"+i);
//                            } catch (IOException e) {
//                                ControlConst.traceLog(traceMsg,"update "+pp2indexpostableName+" error", CommonUtil.getStackTrace(e),ControlConst.UPDATE_PP2INDEXPOS_ERROR);
//                            }
//                        });
                        //增加saveIndexid相关关系
                        savePpidList.addAll(delPpidList);
                        List<String> collect = savePpidList.stream().distinct().collect(Collectors.toList());
                        Index2PPSchema index2PPInfo = new Index2PPSchema(saveIndexid, collect);
                        String index2PPInfos = GsonUtil.BeanToJson(index2PPInfo);
                        HbaseUtil.putRowkey(index2ppTableBuffer,saveIndexid,columnFamily,column, index2PPInfos);
                        traceMsg.addEvent("update "+index2pptableName,"update info:"+index2PPInfos);
                        HashMap<String, String> putInfo = new HashMap<>();
                        collect.forEach(i->{
                            PP2IndexPosRelSchema pp2IndexPosInfo = new PP2IndexPosRelSchema(i, saveIndexid);
                            putInfo.put(i,GsonUtil.BeanToJson(pp2IndexPosInfo));
                        });
                        try {
                            HbaseUtil.multiPut(pp2indexposTableBuffer,columnFamily,column,putInfo);
                            traceMsg.addEvent("update "+pp2indexpostableName,"update info:"+putInfo);
                        } catch (IOException e) {
                            ControlConst.traceLog(traceMsg,"update "+pp2indexpostableName+" error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_PP2INDEXPOS_ERROR);
                            return;
                        }
                        //增加delIndexid->saveIndexid合并关系
                        Index2IndexSchema index2IndexInfo = new Index2IndexSchema(delIndexid, saveIndexid);
                        try {
                            HbaseUtil.putRowkey(index2indexTableBuffer,delIndexid,columnFamily,column,GsonUtil.BeanToJson(index2IndexInfo));
                        }
                        catch (IOException e){
                            ControlConst.traceLog(traceMsg,"update "+index2indextableName+" error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_INDEX2INDEX_ERROR);
                            return;
                        }
//                        HbaseUtil.putRowkey(index2indexTableBuffer,delIndexid,columnFamily,column,GsonUtil.BeanToJson(index2IndexInfo));
                        traceMsg.addEvent("update "+index2indextableName,"update info:"+GsonUtil.BeanToJson(index2IndexInfo));
                    }
                }
                else if (firstControlFusionSchema != null && secondControlFusionSchema == null && controlMultiFusionSchema != null) {
                    // multi_merge场景专用
                    traceMsg.addEvent("firstControlFusionSchema is not null and controlMultiFusionSchema is not null","");
                    String saveIndexid = firstControlFusionSchema.getIndex_id();
                    List<String> savePPids = firstControlFusionSchema.getPp_ids().stream().distinct().collect(Collectors.toList());
                    List<String> delIndexids = controlMultiFusionSchema.getIndex_ids().stream().distinct().collect(Collectors.toList());
                    List<String> delPPids = controlMultiFusionSchema.getPp_ids().stream().distinct().collect(Collectors.toList());

                    // 删除delIndexids相关关系
                    try {
                        HbaseUtil.multiDel(index2ppTableBuffer,new ArrayList<>(delIndexids));
                    }
                    catch (Exception exception){
                        ControlConst.traceLog(traceMsg,"update "+index2pptableName+ " error",CommonUtil.getStackTrace(exception),ControlConst.UPDATE_INDEX2PPS_ERROR);
                        return;
                    }
                    traceMsg.addEvent("update "+index2pptableName,"delete indexid:"+String.join(",",delIndexids));

                    //增加saveIndexid相关关系
                    Index2PPSchema index2PPInfo = new Index2PPSchema(saveIndexid, savePPids);
                    String index2PPInfos = GsonUtil.BeanToJson(index2PPInfo);
                    try {
                        HbaseUtil.putRowkey(index2ppTableBuffer,saveIndexid,columnFamily,column, index2PPInfos);
                    }
                    catch (Exception ex){
                        ControlConst.traceLog(traceMsg,"update "+index2pptableName +" error",CommonUtil.getStackTrace(ex),ControlConst.UPDATE_INDEX2PPS_ERROR);
                        return;
                    }
                    traceMsg.addEvent("update "+index2pptableName,"update info:"+index2PPInfos);
                    HashMap<String, String> putInfo = new HashMap<>();
                    savePPids.forEach(i->{
                        PP2IndexPosRelSchema pp2IndexPosInfo = new PP2IndexPosRelSchema(i, saveIndexid);
                        putInfo.put(i,GsonUtil.BeanToJson(pp2IndexPosInfo));
                    });
                    try {
                        HbaseUtil.multiPut(pp2indexposTableBuffer,columnFamily,column,putInfo);
                    } catch (IOException e) {
                        ControlConst.traceLog(traceMsg,"update "+pp2indexpostableName+" error",CommonUtil.getStackTrace(e),ControlConst.UPDATE_PP2INDEXPOS_ERROR);
                        return;
                    }
                    traceMsg.addEvent("update "+pp2indexpostableName +" success","");
                    // 增加delIndexid->saveIndexid
                    HashMap<String, String> mergeputInfo = new HashMap<>();
                    delIndexids.forEach(i->{
                        Index2IndexSchema index2IndexInfo = new Index2IndexSchema(i, saveIndexid);
                        mergeputInfo.put(i,GsonUtil.BeanToJson(index2IndexInfo));
                    });
                    try {
                        HbaseUtil.multiPut(index2indexTableBuffer,columnFamily,column,mergeputInfo);
                    }
                    catch (Exception ex){
                        ControlConst.traceLog(traceMsg,"update "+index2indextableName+" error",CommonUtil.getStackTrace(ex),ControlConst.UPDATE_INDEX2INDEX_ERROR);
                        return;
                    }
                    traceMsg.addEvent("update "+index2indextableName + " success","");

                } else {
                    ControlConst.traceLog(traceMsg,"not defined control message type",GsonUtil.BeanToJson(controlInfo),ControlConst.NOT_DEFIINED_CONTROL_MESSAGE_TYPE_ERROR);
                    return;
                }

                traceMsg.addErrorCode(ControlConst.UPDATE_RELATIONSHIP_FINISHED);
                if (PoiPlatform.equals(traceMsg.getSource())) {
                    MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_CONTROL, TraceMsg.PROCESS_SUCCEED,
                            "update relation finished",
                            traceMsg.trace_id, ""
                    );
                    msgToPoiPlatform.pp_id = mqInfo.getStandard_info().getPp_id();
                    msgToPoiPlatform.index_id = firstControlFusionSchema.getIndex_id();
                    msgToPoiPlatform.pipeline_result = TraceMsg.PROCESS_SUCCEED;
                    msgToPoiPlatform.pipeline_detail = "new poi created";
                    traceMsg.sendMsgToPoiPlatform(msgToPoiPlatform);
                }
                // split场景会产生反关系，拆离的ppid会额外写入到kafka中，写入kafka时会记录完整日志。
                if (!isOutputToAggregate) traceMsg.writeEvents();
                controlMessage.setMqInfo(mqInfo);
                controlMessage.setTraceMsg(traceMsg);
                collector.collect(new Tuple2<>(controlMessage,priority));

            }
            else ControlConst.traceLog(traceMsg,"fussion failed error","fussion failed",ControlConst.FUSSION_FAILED_ERROR);

        }
        catch (Exception ex){
            ControlConst.traceLog(traceMsg,"HbaseWriteFunction function exception",CommonUtil.getStackTrace(ex),ControlConst.UPDATE_RELATIONSHIP_FAILED);
        }
        finally {
            //资源释放
        index2indexTable.close();
        index2ppTable.close();
        pp2indexnegTable.close();
        pp2indexposTable.close();
        index2indexTableBuffer.flush();
        index2indexTableBuffer.close();
        index2ppTableBuffer.flush();
        index2ppTableBuffer.close();
        pp2indexnegTableBuffer.flush();
        pp2indexnegTableBuffer.close();
        pp2indexposTableBuffer.flush();
        pp2indexposTableBuffer.close();
        }
    }

    private List<String> index2ppInfoTransform(String hbaseInfo) {
        List<String> res;
        if (hbaseInfo == null){
            res = new ArrayList<>();
        }
        else {
            Index2PPSchema index2PPInfo = GsonUtil.GsonToBean(hbaseInfo, Index2PPSchema.class);
            res = index2PPInfo.getPp_id_list();
        }
        return res;
    }
}
