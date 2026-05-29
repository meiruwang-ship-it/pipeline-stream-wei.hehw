package com.shopee.map.distribute;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.shopee.map.schema.DistributeSchema;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.lang.reflect.Type;
import java.util.List;
import java.util.Map;

public class RegionAdaptProcess extends ProcessFunction<Tuple3<DistributeSchema, String, TraceMsg>, Tuple3<DistributeSchema,String,TraceMsg>> {

    @Override
    public void processElement(Tuple3<DistributeSchema, String, TraceMsg> distributeSchemaStringTraceMsgTuple3, ProcessFunction<Tuple3<DistributeSchema, String, TraceMsg>, Tuple3<DistributeSchema, String, TraceMsg>>.Context context, Collector<Tuple3<DistributeSchema, String, TraceMsg>> collector) throws Exception {
        DistributeSchema distributeInfo = distributeSchemaStringTraceMsgTuple3.f0;
        String region = distributeInfo.getRegion();

        Tuple3<DistributeSchema, String, TraceMsg> res;


        switch (region){
            case Region.ID:
                res = processIDDistribute(distributeSchemaStringTraceMsgTuple3);
                if (res != null){
                    collector.collect(res);
                }
                break;
            case Region.VN:
                res = processVNDistribute(distributeSchemaStringTraceMsgTuple3);
                if (res != null){
                    collector.collect(res);
                }
                break;
            default:
                collector.collect(distributeSchemaStringTraceMsgTuple3);
                break;
        }

    }

    private Tuple3<DistributeSchema, String, TraceMsg> processVNDistribute(Tuple3<DistributeSchema, String, TraceMsg> distributeSchemaStringTraceMsgTuple3) {
        /*
        * 针对 坐标打标数据，经与huajie对齐，这部分数据不做拦截操作，即使命中算法打标标签，仍透出，状态与历史保持一致。
        * */


        DistributeSchema distributeInfo = distributeSchemaStringTraceMsgTuple3.f0;
        String priority = distributeSchemaStringTraceMsgTuple3.f1;
        TraceMsg traceMsg = distributeSchemaStringTraceMsgTuple3.f2;
//
//        // VN分发逻辑调整：带有data_mining_vip_dedup_soft_delete标签的要剔除（与hongyi对齐），data_mining_admin_filter标签值为delete要剔除（与vincent对齐）
//        Map<String, String> extraInfo = distributeInfo.getExtra_info();
//        DistributeSchema.DistributionState distributionstate = distributeInfo.getDistributionstate();
//        if (extraInfo.containsKey("data_mining_vip_dedup_soft_delete") && distributeInfo.getDistributionstate().equals(DistributeSchema.DistributionState.UPDATE)){
//            distributeInfo.setDistributionstate(DistributeSchema.DistributionState.DELETE);
//            traceMsg.addEvent("VN macth data_mining_vip_dedup_soft_delete","change distributionstate to delete");
//        }
//
//        if ((extraInfo.containsKey("data_mining_admin_filter") && extraInfo.get("data_mining_admin_filter").equals("delete") && distributeInfo.getDistributionstate().equals(DistributeSchema.DistributionState.UPDATE))){
//            distributeInfo.setDistributionstate(DistributeSchema.DistributionState.DELETE);
//            traceMsg.addEvent("VN macth data_mining_admin_filter","change distributionstate to delete");
//        }

        return new Tuple3<>(distributeInfo,priority,traceMsg);


    }

    private Tuple3<DistributeSchema, String, TraceMsg>  processIDDistribute(Tuple3<DistributeSchema, String, TraceMsg> distributeSchemaStringTraceMsgTuple3) {
        DistributeSchema distributeInfo = distributeSchemaStringTraceMsgTuple3.f0;
        String priority = distributeSchemaStringTraceMsgTuple3.f1;
        TraceMsg traceMsg = distributeSchemaStringTraceMsgTuple3.f2;

        String indexId = distributeInfo.getIndex_id();
        if (indexId.contains("$SEP$")){
            String newindexId = regenIndexid(indexId);
            distributeInfo.setIndex_id(newindexId);
            traceMsg.addEvent("ID index_id change","original index_id:"+indexId +" ,new index_id:"+newindexId);
        }

        Map<String, String> extraInfo = distributeInfo.getExtra_info();
        if (extraInfo.containsKey("parent_id")){
            String oldparentId = extraInfo.get("parent_id");
            String parentId = regenIndexid(oldparentId);
            extraInfo.put("parent_id",parentId);
            traceMsg.addEvent("ID parent_id change","original parent_id:"+oldparentId +" ,new parent_id:"+parentId);
        }
        if (extraInfo.containsKey("child_ids")){
            String oldchildIds = extraInfo.get("child_ids");
            Type type = new TypeToken<List<List<String>>>(){}.getType();
            Gson gson = new Gson();
            List<List<String>> result = gson.fromJson(oldchildIds, type);
            for (int i = 0; i < result.size(); i++) {
                result.get(i).set(0,regenIndexid(result.get(i).get(0)));
            }
            String childIds = gson.toJson(result);
            extraInfo.put("child_ids",childIds);
            traceMsg.addEvent("ID child_ids change","original child_ids:"+oldchildIds +" ,new child_ids:"+childIds);
        }

        return distributeSchemaStringTraceMsgTuple3;
    }

    public String regenIndexid(String indexId){
        if (indexId.contains("$SEP$")){
            String[] eles = indexId.split("\\$SEP\\$");
            return eles[1];
        }
        return indexId;
    }
}
