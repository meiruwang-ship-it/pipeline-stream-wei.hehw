package com.shopee.map.standardization;

import com.shopee.map.access.ODSContent;
import com.shopee.map.access.ODSHbase;
import com.shopee.map.filter.Filter;
import com.shopee.map.schema.*;
import com.shopee.map.utils.*;
import org.apache.commons.lang3.StringUtils;
import org.hashids.Hashids;

import java.util.*;

import static com.shopee.map.standardization.PPGoogle.nerKeys;
import static com.shopee.map.standardization.PPStaticSource.transMQSchema;
import static com.shopee.map.utils.CommonUtil.capitalizeWord;

public class PPHotFix {

    public static StdMQSchema processHotFix(InputMessage inputMessage,PPHbase hbase) {

        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.trace_id = inputMessage.getDebugInfo().getTrace_id();
        traceMsg.version = inputMessage.getDebugInfo().getVersion();
        try {
            ODSContent odsContent = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.getOds_id(), inputMessage.region, traceMsg),ODSContent.class);
            HotFixOdsSchema odsSchema  = GsonUtil.GsonToBean(odsContent.getOriginContent(),HotFixOdsSchema.class);
            traceMsg.addEvent("odsschema",GsonUtil.BeanToJson(odsSchema));
            // 给出一个新 pp
            String index_id = odsSchema.getId_info().getIndex_id();
            IndexSchema index = PPHbase.getIndex(index_id, inputMessage.region, traceMsg);
            String ppid = "";
            if (StringUtils.isNotBlank(odsSchema.getId_info().getPp_id())){
                ppid = odsSchema.getId_info().getPp_id();
            }else if(StringUtils.isNotBlank(index.getExtra_info().getOrDefault("master_pp_id",""))){
                ppid = index.getExtra_info().getOrDefault("master_pp_id","");
            }else{
                ppid = GenerateID.generateIndexId(inputMessage.region);
            }
            traceMsg.addEvent("ppid",ppid);
            InfoSchema poi_info = odsSchema.getPoi_info();
            PPSchema newPP = new PPSchema();

            newPP.setPp_id(ppid);

            newPP.setPoi_info(poi_info.getPoi_info());
            newPP.setAddress_info(poi_info.getAddress_info());
            newPP.setLocation_info(poi_info.getLocation_info());
            newPP.set_deleted(poi_info.is_deleted());
            newPP.setPlace_type(poi_info.getPlace_type());
            newPP.setAdmin_info(poi_info.getAdmin_info());
            newPP.setLocation_info(poi_info.getLocation_info());
            newPP.setExtra_info(poi_info.getExtra_info());
            newPP.setCommon_info(poi_info.getCommon_info());
            newPP.setDebug_info(poi_info.getDebug_info());

            newPP.getCommon_info().setSource_name(AccessUtil.HotFix);
            newPP.getCommon_info().setConfidence(99);
            newPP.getLocation_info().getCenter().setConfidence(99);
            newPP.getDebug_info().setMtime(System.currentTimeMillis() / 1000);
            newPP.getDebug_info().getTrace_id().add(0,inputMessage.getDebugInfo().getTrace_id());

            //PPSchema newPP = newPPByHotFixType(odsSchema, traceMsg);

            // 填内容给 pp
           // newPP = fixPPData(odsSchema, newPP, inputMessage);

            traceMsg.addEvent("newPP", GsonUtil.BeanToJson(newPP));

            // 准入过滤
            int fixType = odsSchema.getFix_type();
            if (AccessUtil.hotFixType(fixType).equals(AccessUtil.HotFixNew)
                    || AccessUtil.hotFixType(fixType).equals(AccessUtil.HotFixUpdate)) {
                if (!Filter.filter(newPP,traceMsg)) {
                    traceMsg.has_error = true;
                    traceMsg.addErrorCode("filter_data_fail");
                    traceMsg.addEvent("filter_data_fail", String.format("health_check:%s, pp:%s", newPP.getDebug_info().getHealth_check(), GsonUtil.BeanToJson(newPP)));
                    return null;
                }
            }

            // 写入 pp hbase
            String rowKey = String.format("%s", newPP.getPp_id());
            PPHbase.putPP(rowKey, newPP, inputMessage.region, traceMsg);

            traceMsg.pp_id = newPP.getPp_id();

            traceMsg.addEvent("write_pp_hbase", String.format("rowkey:%s", rowKey));

            // 写入 ods pp 关系库
            PPHbase.putODSPPMapping(inputMessage.ods_id, newPP.getPp_id(), inputMessage.region, traceMsg);

            traceMsg.addEvent("write_mapping_hbase", String.format("rowkey:%s", rowKey));

            return HotFixMQ(newPP, AccessUtil.hotFixType(fixType), odsSchema.getId_info(), inputMessage);
        }catch (Exception e) {
            traceMsg.addEvent("catch_error", CommonUtil.getStackTrace(e));
            traceMsg.has_error = true;
            return null;
        } finally {
            traceMsg.writeEvents();
        }
    }

    public static StdMQSchema HotFixMQ(PPSchema newPP, String mqType, HotFixOdsSchema.IDInfo idInfo, InputMessage inputMessage) {
        StdMQSchema mq = new StdMQSchema();
        mq.setMessage_type(mqType);
        mq.setProducer(Producer.STANDARD);
        mq.setPp_id(newPP.getPp_id());
        mq.setSend_time(System.currentTimeMillis() / 1000);
        DebugSchema dbs = new DebugSchema();
        dbs.setTrace_id(newPP.getDebug_info().getTrace_id().get(0));
        mq.setDebug_info(dbs);

        StandardSchema ss = new StandardSchema();
        ss.setPp_id(newPP.getPp_id());
        ss.setIndex_id(idInfo.getIndex_id());
        ss.setSource(AccessUtil.HotFix);
        ss.setMessage_type(mqType);
        mq.setStandard_info(ss);
        mq.setPriority(inputMessage.getPriority());
        return mq;
    }
}
