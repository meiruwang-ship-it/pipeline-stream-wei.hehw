package com.shopee.map.control.hbaseprocessfunction;

import com.shopee.map.control.ControlConfig;
import com.shopee.map.control.ControlConst;
import com.shopee.map.control.ControlMessage;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import com.shopee.map.utils.HbaseUtil;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Table;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

import static com.shopee.map.control.Control.LOGGER;

public class PP2IndexReverseReadFunction extends ProcessFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>> {
    private Connection con;
    private String tableName;

    private String columnFamily;

    private String column;

    private String label;

    private Table table;

    private Boolean hbaseSplitTableEnable;

    private Map<String,String> hbasePp2indexreverseTableNameForRegion;

    public PP2IndexReverseReadFunction(String label) {
        this.label = label;
    }

    @Override
    public void processElement(Tuple2<ControlMessage, String> mqSchemaStringTuple2, ProcessFunction<Tuple2<ControlMessage, String>, Tuple3<ControlMessage, String, String>>.Context context, Collector<Tuple3<ControlMessage, String, String>> collector) throws Exception {
        String errCode;
        if (Objects.equals(label, "update_aggregate")) errCode = ControlConst.UPDATE_AGGREGATE_NVALID_PPID_ERROR;
        else if (Objects.equals(label,"update_no_aggregate_to_aggregate")) {
            //update_no_aggregate在关系库中无法找到合适关系后，传递给聚合进行重聚（兜底逻辑）
            errCode = ControlConst.UPDATE_NO_AGGREGATE_INVALID_PPID_ERROR;
        } else errCode = ControlConst.REFRESH_NVALID_PPID_ERROR;

        TraceMsg traceMsg = mqSchemaStringTuple2.f0.getTraceMsg();
        MQSchema mqInfo = mqSchemaStringTuple2.f0.getMqInfo();

        String pp_id = mqInfo.getStandard_info().getPp_id();
        String region = mqInfo.getRegion();
        Tuple2<Table, String> createTableRes = HbaseUtil.createTable(hbasePp2indexreverseTableNameForRegion, tableName, hbaseSplitTableEnable, region, con);
        table = createTableRes.f0;
        traceMsg.addEvent("hbase_pp2indexreverse_table_name",createTableRes.f1);

        if (pp_id == null){
            ControlConst.traceLog(traceMsg,"standard "+label+" PP2IndexReverseReadFunction error","invalid pp_id",errCode);
            }
        else {
            String hbaseInfo;
            try {
                hbaseInfo = HbaseUtil.getRowkey(table, pp_id, columnFamily, column);
            }
            catch (Exception e){
                ControlConst.traceLog(traceMsg,"PP2IndexReverseReadFunction read hbase error", CommonUtil.getStackTrace(e),ControlConst.READ_PPID_ERROR);
                return;
            }
            collector.collect(new Tuple3<>(mqSchemaStringTuple2.f0, mqSchemaStringTuple2.f1,hbaseInfo));
        }
        if (table != null){
            try {
                table.close();
            }catch (IOException ex){
                LOGGER.error("table close exception",CommonUtil.getStackTrace(ex));
            }
        }

    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        ControlConfig globalJobParameters = (ControlConfig) getRuntimeContext().getExecutionConfig().getGlobalJobParameters();
//        ControlConfig globalJobParameters = ControlConfig.getInstance(true);
        tableName = globalJobParameters.getHbase_pp2indexreverse_table_name();
        String passWord = globalJobParameters.getHbase_password();
        columnFamily = globalJobParameters.getHbase_columnfamily();
        column = globalJobParameters.getHbase_column();
        hbaseSplitTableEnable = globalJobParameters.getHbase_split_table_enable();
        hbasePp2indexreverseTableNameForRegion = globalJobParameters.getHbase_pp2indexreverse_table_name_for_region();

        String hbaseZookeeperQuorum = globalJobParameters.getHbase_zookeeper_quorum();
        String hbaseZookeeperZnodeParent = globalJobParameters.getHbase_zookeeper_znode_parent();
        String hbaseSecurityAuthentication = globalJobParameters.getHbase_security_authentication();
        con = HbaseUtil.hbaseInit(passWord, hbaseZookeeperQuorum, hbaseZookeeperZnodeParent, hbaseSecurityAuthentication);
//        Tuple2<Connection, Table> init = HbaseUtil.hbaseInit(passWord,hbaseZookeeperQuorum,hbaseZookeeperZnodeParent,hbaseSecurityAuthentication);
//        con = init.f0;
//        table = init.f1;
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
