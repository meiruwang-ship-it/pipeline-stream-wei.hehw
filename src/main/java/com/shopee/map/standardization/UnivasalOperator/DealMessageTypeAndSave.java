package com.shopee.map.standardization.UnivasalOperator;

import com.shopee.map.filter.Filter;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.standardization.PoiPlatformProcess;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import com.shopee.map.utils.HbaseUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.apache.kafka.common.protocol.types.Field.Str;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

import static com.shopee.map.utils.AccessUtil.*;

public class DealMessageTypeAndSave extends RichFlatMapFunction<Tuple3<InputMessage, PPSchema, TraceMsg>, MQSchema> {


    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    @Override
    public void flatMap(Tuple3<InputMessage, PPSchema, TraceMsg> input, Collector<MQSchema> collector) throws Exception {
        InputMessage inputMessage = input.f0;
        PPSchema pp = input.f1;
        TraceMsg traceMsg = input.f2;

        if (inputMessage.getSource().equals(Stat)) {
            boolean filter_result = Filter.filter(pp, traceMsg);
            if (filter_result) {
                traceMsg.addEvent("filer_result_true", "" + filter_result);
            } else {
                traceMsg.addEvent("filer_result_false", "" + filter_result);
            }
            MQSchema stdMQSchema = transMQSchema(pp, inputMessage, traceMsg);
            stdMQSchema.setPp_json(GsonUtil.BeanToJson(pp));
            traceMsg.pp_id = pp.getPp_id();
            traceMsg.addEvent("std_msg_to_kafka", GsonUtil.BeanToJson(stdMQSchema));
            traceMsg.addErrorCode("STATISTICS_STD_SUCCEED");
            traceMsg.writeEvents();
            collector.collect(stdMQSchema);
            return;
        }


        String old_pp_id = PPHbase.getODSPPMapping(inputMessage.getOds_id(), inputMessage.getRegion(), traceMsg);
        if (StringUtils.isNotBlank(old_pp_id)) {
            traceMsg.addEvent("ods_pp_id_exist", "new ppid: " + pp.getPp_id() + ", old ppdi: " + old_pp_id);
            pp.setPp_id(old_pp_id);
        }

        String messageType = inputMessage.getMessageType();
        String region = inputMessage.getRegion();
        String lang_code = Region.getLangCode(region);

        pp.getExtra_info().remove("filtered");
        pp.getDebug_info().getHealth_check().clear();
        // 准入筛选(风控数据除外)
        if (!inputMessage.getSource().equals(Risk) && !Filter.filter(pp,traceMsg)) {
            pp.getExtra_info().put("filtered","ok");
            pp.setPp_id(StringUtils.isNotBlank(old_pp_id)?old_pp_id:pp.getPp_id());

            traceMsg.pp_id = pp.getPp_id();
            traceMsg.has_error = true;
            traceMsg.addErrorCode("FILTER DATA");
            traceMsg.addEvent("FILTER DATA IS", GsonUtil.BeanToJson(pp.getDebug_info().getHealth_check()));

            if (PoiPlatform.equals(inputMessage.getSource())) {
                // 没有通过检查，则不需要保存pp
                MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_STANDARD, TraceMsg.PROCESS_FAILED,
                        "pp is filtered: " + GsonUtil.BeanToJson(pp.getDebug_info().getHealth_check()),
                        traceMsg.trace_id, pp.getExtra_info().getOrDefault("poi_platform_task_id", "")
                );
                msgToPoiPlatform.ods_id = inputMessage.getOds_id();
                traceMsg.sendMsgToPoiPlatform(msgToPoiPlatform);
                traceMsg.writeEvents();
                return;
            }

            PPHbase.putPP(pp.getPp_id(),pp, region, traceMsg);
            //适配MY copy一份unofficial admin 只保留原始admin 数据的ods->pp关系
            PPHbase.putODSPPMapping(inputMessage.getOds_id(),pp.getPp_id(), inputMessage.getRegion(), traceMsg);
            inputMessage.setMessageType("refresh_delete");
            MQSchema stdMQSchema = transMQSchema(pp, inputMessage, traceMsg);
            traceMsg.writeEvents();
            collector.collect(stdMQSchema);
            return;
        }


        if (StringUtils.isNotBlank(old_pp_id)){
            PPSchema old_pp = PPHbase.getPP(old_pp_id, inputMessage.getRegion(), traceMsg);
            pp.setPp_id(old_pp_id);
            traceMsg.addEvent("found_old_ppid_by_ods_id", "ods id: " + inputMessage.getOds_id() + ", old pp id: " + old_pp_id + ", use old pp id");
//            if (messageType.equals(AccessUtil.Update)){
            if (old_pp == null || !old_pp.getFormattedAddress(lang_code).equals(pp.getFormattedAddress(lang_code))){
                inputMessage.setMessageType(AccessUtil.UpdateAggregate);
                pp.getDebug_info().setMessage_type(AccessUtil.UpdateAggregate);
            }else{
                inputMessage.setMessageType(AccessUtil.UpdateAggregate);
                pp.getDebug_info().setMessage_type(AccessUtil.UpdateAggregate);
            }
//            }
//
        }


        //兜底，消息为update,但是在ods->pp库中没有找到
        if(inputMessage.getMessageType().equals(AccessUtil.Update)){
            inputMessage.setMessageType(AccessUtil.UpdateAggregate);
            pp.getDebug_info().setMessage_type(AccessUtil.UpdateAggregate);
        }

        // 如果是来自poi_platform的父子点数据，直接跳过聚合
        if(inputMessage.getSource().equals(ParentChild) && !pp.getExtra_info().getOrDefault("from_poi_platform", "").isEmpty()) {
            traceMsg.addEvent("std_set_hot_fix_update", "");
            inputMessage.setMessageType(AccessUtil.HotFixUpdate);
            pp.getDebug_info().setMessage_type(AccessUtil.HotFixUpdate);
        }

        // 如果是来自运营平台修改父子点数据（不是关系）

        traceMsg.pp_id = pp.getPp_id();

        PPHbase.putODSPPMapping(inputMessage.getOds_id(),pp.getPp_id(), inputMessage.getRegion(), traceMsg);
        PPHbase.putPP(pp.getPp_id(),pp, region, traceMsg);

        String index_id = "";
        String parentchild_ppid = "";
        if (PoiPlatform.equals(inputMessage.getSource())) {
            // 为了使control复用已有的逻辑，在此调整发送给control的消息类型
            String  odsStr = inputMessage.getOds_content();

            ODSPoiPlatformSchema odsPoiPlatformSchema = new ODSPoiPlatformSchema();
            try {
                odsPoiPlatformSchema = GsonUtil.GsonToBean(odsStr, ODSPoiPlatformSchema.class);
            } catch (Exception e) {
                traceMsg.addEvent("parse_ods_content_for_poi_platform_failed", CommonUtil.getStackTrace(e));
            }
            

            if (odsStr == null || "".equals(odsStr)) {
                traceMsg.addEvent("no_ods_content_for_poi_platform", "");
            } else {
                traceMsg.addEvent("poiplatform_ods_content", odsStr);
                index_id = odsPoiPlatformSchema.getIndex_id();
                if (AccessUtil.PoiPlatformOperationUpdate.equals(odsPoiPlatformSchema.getType())
                        || PoiPlatformOperationDelete.equals(odsPoiPlatformSchema.getType())
                        || PoiPlatformOperationUndelete.equals(odsPoiPlatformSchema.getType())) {
                    if ("".equals(odsPoiPlatformSchema.getPp_id())){
                        // 无poi platform pp， 走hotfix
                        inputMessage.setMessageType(HotFixUpdate);
                        traceMsg.addEvent("set_msg_type_hot_fix_update", "");
                    } else {
                        // 有poi platform pp
                        inputMessage.setMessageType(UpdateNoAggregate);
                        traceMsg.addEvent("set_msg_type_update_no_aggregate", "");
                    }
                } else if (PoiPlatformOperationDelete.equals(odsPoiPlatformSchema.getType())) {
                    // todo
                } else if (PoiPlatformOperationUndelete.equals(odsPoiPlatformSchema.getType())) {
                    // todo
                }
            }
            traceMsg.addEvent("poiplatform_index_id", index_id);

            // 如果pp 对应的index 已经有了一个父子点pp，其优先级要高于poi_platform，需要特殊处理, 这里主要针对运营平台自己管理父子关系的场景
            // 当运营平台自己管理父子关系时，会给对应的index创建源为parentchild的pp
            String master_address_source = "";
            PPSchema finalPP = pp;
            if (!index_id.equals("")) {
                IndexSchema index = PPHbase.getIndex(index_id, region, traceMsg);
                String master_address_pp_source = index.getExtra_info().getOrDefault("master_address_pp_source", "");
                String master_address_pp_id = index.getExtra_info().getOrDefault("master_address_pp_id", "");
                if (ParentChild.equals(master_address_pp_source)) {
                    // 这个逻辑里面，会将运营平台的数据走正常标准化，然后覆盖到父子点pp上， 如果在平台编辑了olygon
                    PPSchema parentchildPP = PPHbase.getPP(master_address_pp_id, region, traceMsg);
                    parentchildPP.setAddress_info(pp.getAddress_info());
                    parentchildPP.setPoi_info(pp.getPoi_info());
                    parentchildPP.setAdmin_info(pp.getAdmin_info());
                    parentchildPP.setLocation_info(pp.getLocation_info());

                    // 更新指定字段，目前页面支持polygon与short_name
                    String polygon = odsPoiPlatformSchema.getPolygon();
                    if (!polygon.equals("")) {
                        parentchildPP.getExtra_info().put("polygon", polygon);
                    }

                    try {
                        String oldShortName = parentchildPP.getExtra_info().getOrDefault("short_name", "");
                        String newShortName = odsPoiPlatformSchema.getShort_name();
                        traceMsg.addEvent("old_short_name", oldShortName);
                        if (newShortName.length() > 0 && !oldShortName.equals(newShortName)) {
                            parentchildPP.getExtra_info().put("short_name", newShortName);
                            String poiPlatformInfo = pp.getExtra_info().getOrDefault("poi_platform_info", "");
                            poiPlatformInfo += "update_short_name, task_id=" + odsPoiPlatformSchema.getTask_id();
                            parentchildPP.getExtra_info().put("poi_platform_info", poiPlatformInfo);
                        }
                        
                    } catch (Exception e) {
                        traceMsg.addEvent("update_pp_from_poi_platform_failed", "update_pp_from_poi_platform_failed");
                    }
                    

                    traceMsg.addEvent("poi_platform_update_parentchild_pp", "parentchild_ppid: " + parentchildPP.getPp_id());
                    finalPP = parentchildPP;
                    PPHbase.putPP(parentchildPP.getPp_id(), parentchildPP, region, traceMsg);
                    parentchild_ppid = parentchildPP.getPp_id();

                    // 如果运营平台更新了short_name， 则正常source 为poi_platform， 但该数据为父子点数据，需要调整source为parentchild 下发给contro
                    // 编排下发给control的消息（先发给运营平台， 运营平台在审核结束后转发control模块）

                    MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_STANDARD, TraceMsg.PROCESS_SUCCEED,
                    "pp saved",
                    traceMsg.trace_id, odsPoiPlatformSchema.getTask_id()
                    );
                    msgToPoiPlatform.ods_id = parentchildPP.getExtra_info().getOrDefault("ods_id", "");
                    msgToPoiPlatform.pp_id = parentchild_ppid;


                    // poi编辑平台支持审核功能，因此对于编辑平台的流程，std不再发消息给control，由编辑平台转发（如果通过审核的话）
                    // 既然更新的pp是parentwithchild， 则不需要走聚合
                    traceMsg.addEvent("std_set_hot_fix_update", "");
                    inputMessage.setMessageType(AccessUtil.HotFixUpdate);
                    // 调整source 为parentchild， 并下发给control   
                    String old_source = inputMessage.getSource();
                    inputMessage.setSource(ParentChild);
                    if (old_source.equals(AccessUtil.PoiPlatform)) {
                        traceMsg.addEvent("poi_platform_update_pp_source_to_parentchild", "");
                    }
                    MQSchema stdMQSchema = transMQSchema(parentchildPP, inputMessage, traceMsg);
                    // 需要control将数据分发给服务侧
                    stdMQSchema.setIs_need_distribute(true);

                    String msgStr = GsonUtil.BeanToJson(stdMQSchema);
                    msgToPoiPlatform.msg_to_control = msgStr;
                    if (odsPoiPlatformSchema.isBatch_process()) {
                        msgToPoiPlatform.send_to_control_directly = true;
                    }

                    traceMsg.sendMsgToPoiPlatform(msgToPoiPlatform);
                    traceMsg.writeEvents();
                    return;

                }

            }
            

            // done

            MsgToPoiPlatform msgToPoiPlatform = new MsgToPoiPlatform(TraceMsg.MODULE_STANDARD, TraceMsg.PROCESS_SUCCEED,
                    "pp saved",
                    traceMsg.trace_id, pp.getExtra_info().getOrDefault("poi_platform_task_id", "")
            );
            msgToPoiPlatform.ods_id = inputMessage.getOds_id();

//            if (parentchild_ppid.equals("")) {
//                msgToPoiPlatform.pp_id = pp.getPp_id();
//            } else {
//                msgToPoiPlatform.pp_id = parentchild_ppid;
//                traceMsg.addEvent("resuse_parentchild_ppid", parentchild_ppid);
//            }
            msgToPoiPlatform.pp_id = pp.getPp_id();


            // poi编辑平台支持审核功能，因此对于编辑平台的流程，std不再发消息给control，由编辑平台转发（如果通过审核的话）
            MQSchema stdMQSchema = transMQSchema(finalPP, inputMessage, traceMsg);
            // 需要control将数据分发给服务侧
            stdMQSchema.setIs_need_distribute(true);

            String msgStr = GsonUtil.BeanToJson(stdMQSchema);
            msgToPoiPlatform.msg_to_control = msgStr;

            if (odsPoiPlatformSchema.isBatch_process()) {
                msgToPoiPlatform.send_to_control_directly = true;
            }

            traceMsg.sendMsgToPoiPlatform(msgToPoiPlatform);
            traceMsg.writeEvents();
            return;
        }

        // 如果是需要更新std zipcode， 则不走聚合
        if (traceMsg.version.contains("zipcode_std")) {
            if(!pp.getExtra_info().containsKey("update_zipcode_to_std_zipcode")) {
                traceMsg.addEvent("update_zipcode_to_std_zipcode_not_found", "update_zipcode_to_std_zipcode not found, not send to control");
                traceMsg.writeEvents();
                return;
            }
            traceMsg.addEvent("update_zipcode_to_std_zipcode", "update zipcode to std zipcode, use UpdateNoAggregate");
            inputMessage.setMessageType(UpdateNoAggregate);
            pp.getDebug_info().setMessage_type(UpdateNoAggregate);
        }



        MQSchema stdMQSchema = transMQSchema(pp, inputMessage, traceMsg);
        if(inputMessage.getSource().equals(ParentChild) && !pp.getExtra_info().getOrDefault("from_poi_platform", "").isEmpty()) {
            stdMQSchema.getStandard_info().setIndex_id(pp.getExtra_info().getOrDefault("pc_index_id", ""));
        }

        if (AccessUtil.SGOfficialZipcode.equals(inputMessage.getSource())) {
            String isNeedDistributeStr = pp.getExtra_info().getOrDefault("is_need_distribute", "false").toLowerCase(Locale.ROOT);
            if ("true".equals(isNeedDistributeStr)) {
                stdMQSchema.setIs_need_distribute(true);
                traceMsg.addEvent("is_need_distribute_true", "sg_official_zipcode is need distribute");
            }
        }

        if (inputMessage.is_need_distribute()) {
            stdMQSchema.setIs_need_distribute(true);
            traceMsg.addEvent("is_need_distribute_true", "inputMessage is need distribute");
        }
        
        traceMsg.addEvent("DealMessageTypeAndSave_before_collect", "准备发送数据");
        traceMsg.writeEvents();
        collector.collect(stdMQSchema);
    }
    public static MQSchema transMQSchema(PPSchema pp, InputMessage inputMessage, TraceMsg traceMsg) {
        MQSchema mqSchema = new MQSchema();
        //设置producer
        mqSchema.setProducer(Producer.STANDARD);
        //设置messageType
        mqSchema.setMessage_type(inputMessage.getMessageType());
        //设置ppid
        mqSchema.setPp_id(pp.getPp_id());
        //发送时间 秒
        mqSchema.setSend_time(System.currentTimeMillis() / 1000);
        //设置trace_id
//        mqSchema.setDebug_info(new DebugSchema(inputMessage.getDebugInfo().getTrace_id(), inputMessage.getDebugInfo().getVersion()));
        mqSchema.setDebug_info(new DebugSchema(inputMessage.getDebugInfo().getTrace_id(), inputMessage.getDebugInfo().getVersion(), inputMessage.getDebugInfo().getExtra_info()));
        //设置结构体
        mqSchema.setRegion(inputMessage.getRegion());
        mqSchema.setPriority(inputMessage.getPriority());

        StandardSchema schema = new StandardSchema();
        schema.setSource(pp.getCommon_info().getSource_name());
        schema.setMessage_type(inputMessage.getMessageType());
        schema.setPp_id(pp.getPp_id());
        if (inputMessage.getSource().equals(PoiPlatform) || inputMessage.getSource().equals(ParentChild)) {
            String  odsStr = inputMessage.getOds_content();
            if (odsStr == null || "".equals(odsStr)) {
            } else {
                try {
                    ODSPoiPlatformSchema odsPoiPlatformSchema = GsonUtil.GsonToBean(odsStr, ODSPoiPlatformSchema.class);
                    schema.setIndex_id(odsPoiPlatformSchema.getIndex_id());
                } catch (Exception e) {
                    traceMsg.addEvent("parse_ods_content_for_poi_platform_failed", CommonUtil.getStackTrace(e));
                }
            }
        } else if (inputMessage.getSource().equals(Stvw)) {
            String odsStr = inputMessage.getOds_content();
            if (odsStr != null && !odsStr.isEmpty()) {
                try {
                    ODSStvwSchema odsStvw = GsonUtil.GsonToBean(odsStr, ODSStvwSchema.class);
                    if (odsStvw != null && odsStvw.getIndex_id() != null && !odsStvw.getIndex_id().isEmpty()) {
                        schema.setIndex_id(odsStvw.getIndex_id());
                    }
                } catch (Exception e) {
                    traceMsg.addEvent("parse_ods_content_for_stvw_failed", CommonUtil.getStackTrace(e));
                }
            }
        }

        mqSchema.setStandard_info(schema);

        if (Stat.equals(inputMessage.getSource())) {
            for (Map.Entry<String, String > e: inputMessage.getDebugInfo().getExtra_info().entrySet()) {
                pp.getExtra_info().put(e.getKey(), e.getValue());
            }
        }

        // 设置优先级
        return mqSchema;
    }
}
