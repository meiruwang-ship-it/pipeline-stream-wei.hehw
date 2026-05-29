package com.shopee.map.standardization;

import com.shopee.map.access.ODSContent;
import com.shopee.map.filter.Filter;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.UnivasalOperator.GenerateFmt;
import com.shopee.map.standardization.VNProcess.FillPPSchemaVN;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

import java.util.*;
import java.util.stream.Collectors;

import static com.shopee.map.standardization.THProcess.FillPPSchemaTH.th_confidence;
import static com.shopee.map.standardization.VNProcess.FillPPSchemaVN.updateAdmin;

public class HotFix extends RichFlatMapFunction<InputMessage, MQSchema> {

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    private static final Map<String, String> region_lang_code_mapping = new HashMap<>();

    static {
        region_lang_code_mapping.put(Region.TH, "th");
        region_lang_code_mapping.put(Region.VN, "vi");
        region_lang_code_mapping.put(Region.ID, "id");
        region_lang_code_mapping.put(Region.PH, "ph");
        region_lang_code_mapping.put(Region.MY, "ms");
    }

    @Override
    public void flatMap(InputMessage inputMessage, Collector<MQSchema> collector) throws Exception {
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        traceMsg.addErrorCode("HotFix Start");
        traceMsg.addEvent("index_id", inputMessage.getOds_id());
        traceMsg.addEvent("source", inputMessage.getSource());
        traceMsg.addEvent("region", inputMessage.getRegion());
        traceMsg.addEvent("message_type", inputMessage.getMessageType());
        traceMsg.writeEvents();
        
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.version = inputMessage.getDebugInfo().getVersion();
        traceMsg.trace_id = inputMessage.getDebugInfo().getTrace_id();
        String region = inputMessage.getRegion();
        if (region == null || region.isEmpty()) {
            region = "unknown";
            traceMsg.addEvent("region_missing_from_input", "inputMessage.region is null or empty, use fallback");
        }
        traceMsg.region = region;
        String ods_id = inputMessage.getOds_id();
        String source = inputMessage.getSource();
        String messageType = inputMessage.getMessageType();

        String index_id = "";
        PPSchema pp = null;

        // stvw 单独处理：ODS 为 ODSStvwSchema，不解析为 HotFixOdsSchema，避免 odsContent 为 null 时 NPE
        if (AccessUtil.Stvw.equals(source)) {
            pp = stvwProcess(inputMessage, traceMsg);
            if (pp == null) {
                traceMsg.writeEvents();
                return;
            }
            index_id = pp.getExtra_info().getOrDefault("stvw_index_id", "");
            if (StringUtils.isNotBlank(index_id)) {
                traceMsg.addEvent("stvw_bind_to_index", index_id);
            }
        } else {
            ODSContent odsContent = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.getOds_id(), region, traceMsg), ODSContent.class);
            if (odsContent == null || odsContent.getOriginContent() == null) {
                traceMsg.addErrorCode("ods_content_null");
                traceMsg.addEvent("ods_content_null", "getOds returned null or originContent is null");
                traceMsg.writeEvents();
                return;
            }
            HotFixOdsSchema hotFixContent = GsonUtil.GsonToBean(odsContent.getOriginContent(), HotFixOdsSchema.class);
            if (hotFixContent == null) {
                traceMsg.addErrorCode("hotfix_ods_parse_failed");
                traceMsg.writeEvents();
                return;
            }
            index_id = hotFixContent.getIndex_id() != null ? hotFixContent.getIndex_id() : "";

            switch (source) {
            case AccessUtil.DataMining:
                index_id = hotFixContent.getLocation_info() != null && hotFixContent.getLocation_info().getIndex_id() != null
                        ? hotFixContent.getLocation_info().getIndex_id() : index_id;
                pp = dataMiningProcess(inputMessage, traceMsg);
                if (pp == null) {
                    traceMsg.writeEvents();
                    return;
                }
                break;
            case AccessUtil.AddressStd:
            case AccessUtil.ZipcodeStd:
                index_id = hotFixContent.getAddress_info() != null && hotFixContent.getAddress_info().getIndex_id() != null
                        ? hotFixContent.getAddress_info().getIndex_id() : index_id;
                pp = addressStdProcess(inputMessage, traceMsg);
                if (pp == null) {
                    traceMsg.writeEvents();
                    return;
                }
                break;
            case AccessUtil.VipMining:
                index_id = hotFixContent.getIndex_id() != null ? hotFixContent.getIndex_id() : "";
                pp = vipProcess(inputMessage,traceMsg);
                if (pp == null) {
                    traceMsg.writeEvents();
                    return;
                }
                break;
            case AccessUtil.PolygonFill:
                traceMsg.addEvent("entering_polygon_branch", "Processing polygon_fill source");
                index_id = hotFixContent.getId_info() != null && hotFixContent.getId_info().getIndex_id() != null
                        ? hotFixContent.getId_info().getIndex_id() : index_id;
                pp = polygonFillProcess(inputMessage, traceMsg);
                if (pp == null) {
                    traceMsg.writeEvents();
                    return;
                }
                break;
            case AccessUtil.PolygonData:
                traceMsg.addEvent("entering_polygonData_branch", "Processing polygonData source");
                index_id = hotFixContent.getId_info() != null && hotFixContent.getId_info().getIndex_id() != null
                        ? hotFixContent.getId_info().getIndex_id() : index_id;
                pp = polygonDataProcess(inputMessage, traceMsg);
                if (pp == null) {
                    traceMsg.writeEvents();
                    return;
                }
                break;
            //此时为真正的hot fix
            default:
                switch (messageType) {
                    case AccessUtil.HotFixUpdate:
                        pp = hotfixUpdateProcess(inputMessage, traceMsg);
                        break;
                    case AccessUtil.HotFixNew:
                        pp = hotfixNewProcess(inputMessage, traceMsg);
                        break;
                    case AccessUtil.HotFixDelete:
                        pp = hotfixDeleteProcess(inputMessage, traceMsg);
                        break;
                }
                break;
            }
        }
        if (pp == null)
            return;
        pp.getExtra_info().remove("filtered");
        pp.getDebug_info().getHealth_check().clear();
        if (!messageType.equals(AccessUtil.HotFixDelete)  && !Filter.filter(pp,traceMsg)) {
            pp.getExtra_info().put("filtered","ok");
            PPHbase.putPP(pp.getPp_id(),pp, region, traceMsg);
            PPHbase.putODSPPMapping(inputMessage.getOds_id(),pp.getPp_id(), region, traceMsg);
            traceMsg.pp_id = pp.getPp_id();
            traceMsg.has_error = true;
            traceMsg.addErrorCode("FILTER DATA");
            traceMsg.addEvent("FILTER DATA IS", GsonUtil.BeanToJson(pp.getDebug_info().getHealth_check()));
            traceMsg.writeEvents();
            return;
        }
        pp.getDebug_info().setMessage_type(messageType);
        pp.getDebug_info().getTrace_id().add(0, inputMessage.getDebugInfo().getTrace_id());
        pp.getDebug_info().setVersion(inputMessage.getDebugInfo().getVersion());
        pp.getCommon_info().setSource_version(traceMsg.version);
        pp.getDebug_info().setVersion(traceMsg.version);
        pp.getDebug_info().setMtime(System.currentTimeMillis());
        PPHbase.putODSPPMapping(inputMessage.getOds_id(), pp.getPp_id(), region, traceMsg);
        PPHbase.putPP(pp.getPp_id(), pp, region, traceMsg);
        traceMsg.pp_id = pp.getPp_id();
        traceMsg.index_id = index_id;
        traceMsg.writeEvents();
        MQSchema MQSchema = transMQSchema(pp, inputMessage, messageType, index_id);
        collector.collect(MQSchema);
    }

    private static PPSchema vipProcess(InputMessage inputMessage, TraceMsg traceMsg) throws Exception {

        ODSContent odsContent = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.getOds_id(), inputMessage.region, traceMsg), ODSContent.class);
        HotFixOdsSchema hotFixContent = GsonUtil.GsonToBean(odsContent.getOriginContent(), HotFixOdsSchema.class);
        String source = inputMessage.getSource();
        String region = inputMessage.getRegion();
        String ods_id = inputMessage.getOds_id();
        String index_id = hotFixContent.getIndex_id();
        IndexSchema index = PPHbase.getIndex(index_id, region, traceMsg);
        PPSchema pp = GsonUtil.GsonToBean(hotFixContent.getPp_info(),PPSchema.class);
        String pp_id = PPHbase.getODSPPMapping(ods_id, region, traceMsg);
        String lang_code = region_lang_code_mapping.get(region);
        

        if (StringUtils.isBlank(pp_id)) {
            pp.setPp_id(GenerateID.generateIndexId(region));
            traceMsg.addEvent("pp_id", "index "+ index_id+ " has no vip source pp , generate new pp_id " + pp.getPp_id());
            pp.getDebug_info().setCtime(System.currentTimeMillis());
        } else {
            pp.setPp_id(pp_id);
            traceMsg.addEvent("pp_id", "index " +index_id + " has vip source pp "  + pp_id);
        }

        if (index == null || index.is_deleted()) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("VIP INDEX DOESNOT EXIST");
            traceMsg.addEvent("index_id", index_id);
            traceMsg.writeEvents();
            return null;
        }
        pp.getCommon_info().setConfidence(99);
        pp.getLocation_info().getCenter().setConfidence(99);

        pp.getExtra_info().put("ods_id", inputMessage.getOds_id());
        pp.getAddress_info().getAlias_formatted_address().clear();


        pp.getPoi_info().getName_info().getAlias_name().clear();

        if(region.equals("VN")){
            String mapping = PPHbase.readFromVNFmtAdminMappingTable(pp.getFormattedAddress(lang_code), traceMsg);
            if (mapping == null) {
                traceMsg.addEvent("fmt_admin_mapping_is_null", pp.getFormattedAddress(lang_code));
                pp.getExtra_info().put("admin_division_1_confidence", "-1.0");
                pp.getExtra_info().put("admin_division_2_confidence", "-1.0");
                pp.getExtra_info().put("admin_division_3_confidence", "-1.0");
            } else {
                traceMsg.addEvent("fmt_admin_mapping_found", mapping);
                FillPPSchemaVN.FmtAdmingMapping fmtAdmingMapping = GsonUtil.GsonToBean(mapping, FillPPSchemaVN.FmtAdmingMapping.class);
                pp.getExtra_info().put("admin_division_1_confidence", "" + fmtAdmingMapping.admin_division_1_confidence);
                pp.getExtra_info().put("admin_division_2_confidence", "" + fmtAdmingMapping.admin_division_2_confidence);
                pp.getExtra_info().put("admin_division_3_confidence", "" + fmtAdmingMapping.admin_division_3_confidence);
            }
        }

        Tuple2<String, String> fmt = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code,fmt.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code,fmt.f1);

        pp.getDebug_info().setMtime(System.currentTimeMillis());
        pp.getDebug_info().getTrace_id().add(0, inputMessage.getDebugInfo().getTrace_id());
        pp.getCommon_info().setSource_name(AccessUtil.VipMining);

        return pp;

    }

    private static PPSchema dataMiningProcess(InputMessage inputMessage,TraceMsg traceMsg){

        PPSchema pp;
        ODSContent odsContent = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.getOds_id(), inputMessage.region, traceMsg), ODSContent.class);
        HotFixOdsSchema hotFixContent = GsonUtil.GsonToBean(odsContent.getOriginContent(), HotFixOdsSchema.class);
        String source = inputMessage.getSource();
        String region = inputMessage.getRegion();

        HotFixOdsSchema.LocationInfo location_info = hotFixContent.getLocation_info();
        String index_id = location_info.getIndex_id();
        IndexSchema index = PPHbase.getIndex(index_id, region, traceMsg);
        traceMsg.addErrorCode("DATAMINING VIA HOTFIX");
        traceMsg.addEvent("HOTFIX TYPE", index_id + " fix coordinate lat = " + location_info.getLat() + " lon = " + location_info.getLon());
        if (index == null || index.is_deleted()) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode(index == null ? "DATAMINING ID DOESNOT EXIST" : "DATAMINING INDEX IS DELETED");
            traceMsg.addEvent("index_id", index_id);
            traceMsg.writeEvents();
            return null;
        }

        String[] pp_ids = index.getExtra_info().get("pp_ids").split(",");


        String master_pp_id = index.getExtra_info().get("master_pp_id");

        List<String> data_mining_pp_ids = Arrays.stream(pp_ids)
                .filter(id -> id.split("_", 2)[1].equals(AccessUtil.DataMining))
                .map(s -> s.replace("_data_mining", ""))
                .collect(Collectors.toList());

        pp = PPHbase.getPP(data_mining_pp_ids.size() != 0 ? data_mining_pp_ids.get(0) : master_pp_id, region, traceMsg);


        if (data_mining_pp_ids.size() == 0) {
            pp.setPp_id(GenerateID.generateIndexId(region));
            traceMsg.addEvent("pp_id", "master_pp_id is not datamining source , generate new pp_id " + pp.getPp_id());
        } else {
            pp.setPp_id(data_mining_pp_ids.get(0));
            traceMsg.addEvent("pp_id", "master_pp_id is  datamining source");
            if (location_info.getConfidence() < pp.getCommon_info().getConfidence() ){
                traceMsg.addErrorCode("DATA_MINING LOWER CONFIDENCE");
                traceMsg.addEvent("msg",pp.getPp_id() + " which confidence is " + pp.getCommon_info().getConfidence() + " > " + location_info.getConfidence());
                return null;
            }
        }
        for (String dataMiningPpId : data_mining_pp_ids) {
            pp = PPHbase.getPP(dataMiningPpId, region, traceMsg);
            if (pp == null)
                continue;
            pp.getLocation_info().getCenter().setLat(location_info.getLat());
            pp.getLocation_info().getCenter().setLon(location_info.getLon());
            pp.getLocation_info().getCenter().setConfidence(location_info.getConfidence());
            pp.getCommon_info().setConfidence(location_info.getConfidence());
            pp.getCommon_info().setSource_name(source);
            PPHbase.putPP(pp.getPp_id(), pp, region, traceMsg);
        }



        pp.getLocation_info().getCenter().setLat(location_info.getLat());
        pp.getLocation_info().getCenter().setLon(location_info.getLon());
        pp.getExtra_info().put("ods_id", inputMessage.getOds_id());
        pp.getLocation_info().getCenter().setConfidence(location_info.getConfidence());
        pp.getDebug_info().setMtime(System.currentTimeMillis());
        pp.getDebug_info().getTrace_id().add(0, inputMessage.getDebugInfo().getTrace_id());
        pp.getCommon_info().setSource_name(source);
        pp.getCommon_info().setConfidence(location_info.getConfidence());

        return pp;

    }

    private static PPSchema addressStdProcess(InputMessage inputMessage,TraceMsg traceMsg){
        PPSchema pp;
        ODSContent odsContent = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.getOds_id(), inputMessage.region, traceMsg), ODSContent.class);
        HotFixOdsSchema hotFixContent = GsonUtil.GsonToBean(odsContent.getOriginContent(), HotFixOdsSchema.class);
        String source = inputMessage.getSource();
        String region = inputMessage.getRegion();
        String ods_id = inputMessage.getOds_id();

        HotFixOdsSchema.AddressInfo address_info = hotFixContent.getAddress_info();
        String index_id = address_info.getIndex_id();
        IndexSchema index = PPHbase.getIndex(index_id, region, traceMsg);
        traceMsg.addErrorCode("ADDRESS_STD VIA HOTFIX");
        traceMsg.addEvent("HOTFIX TYPE", GsonUtil.BeanToJson(address_info));

        String pp_id = PPHbase.getODSPPMapping(ods_id, region, traceMsg);


        if (index == null || index.is_deleted()) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("ADDRESS_STD ID DOESNOT EXIST");
            traceMsg.addEvent("index_id", index_id);
            traceMsg.writeEvents();
            return null;
        }

//            String[] pp_ids = index.getExtra_info().get("pp_ids").split(",");
//
        String master_pp_id = StringUtils.isNotBlank(index.getExtra_info().getOrDefault("master_address_pp_id","")) ?
                index.getExtra_info().get("master_address_pp_id") : index.getExtra_info().get("master_pp_id");
//            String address_std_pp_id = Arrays.stream(pp_ids).filter(pp_id -> pp_id.split("_", 2)[1].equals(AccessUtil.AddressStd)).findFirst().orElse(null);


        pp = PPHbase.getPP(StringUtils.isNotBlank(pp_id)? pp_id:master_pp_id, region, traceMsg);

        if (pp == null){
            pp = PPHbase.getPP(master_pp_id, region, traceMsg);
        }

        if (StringUtils.isBlank(pp_id)) {
            pp.setPp_id(GenerateID.generateIndexId(region));
            traceMsg.addEvent("pp_id", "master_pp_id is not address_std source , generate new pp_id " + pp.getPp_id());
        } else {
            pp.setPp_id(pp_id);
            traceMsg.addEvent("pp_id", "master_pp_id is address_std source");
        }
        if (StringUtils.isNotBlank(address_info.getZipcode())){
            pp.getAdmin_info().getZipcode().clear();
            pp.getAdmin_info().getZipcode().add(address_info.getZipcode());
            pp.getExtra_info().put("zipcode_updated", "true");
        }else{
            // 保存旧值用于比较，即使内容不变也要标记为已更新
            String old_ad1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
            String old_ad2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
            String old_ad3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
            
            String new_ad1 = address_info.getAdmin_division_1();
            String new_ad2 = address_info.getAdmin_division_2();
            String new_ad3 = address_info.getAdmin_division_3();
            
            // 设置新值
            pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(new_ad1);
            pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(new_ad2);
            pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(new_ad3);
            
            // 只要传入了字段（不为null），就标记为已更新，即使值相同也要区分
            // 这样可以区分"没有传入该字段"和"传入了但值相同"的情况
            if (new_ad1 != null) {
                pp.getExtra_info().put("admin_division_1_updated", "true");
                if (StringUtils.equals(old_ad1, new_ad1)) {
                    pp.getExtra_info().put("admin_division_1_unchanged", "true");
                }
            }
            if (new_ad2 != null) {
                pp.getExtra_info().put("admin_division_2_updated", "true");
                if (StringUtils.equals(old_ad2, new_ad2)) {
                    pp.getExtra_info().put("admin_division_2_unchanged", "true");
                }
            }
            if (new_ad3 != null) {
                pp.getExtra_info().put("admin_division_3_updated", "true");
                if (StringUtils.equals(old_ad3, new_ad3)) {
                    pp.getExtra_info().put("admin_division_3_unchanged", "true");
                }
            }
        }


        Tuple2<String, String> fmtTuple2 = GenerateFmt.generateFmt(pp);

        pp.getAddress_info().getFormatted_address().clear();
        pp.getAddress_info().getPartial_formatted_address().clear();

        pp.getAddress_info().getFormatted_address().put(region_lang_code_mapping.get(region), fmtTuple2.f0);
        pp.getAddress_info().getPartial_formatted_address().put(region_lang_code_mapping.get(region), fmtTuple2.f1);

        pp.getExtra_info().put("ods_id", inputMessage.getOds_id());

        // 保存 is_need_distribute 字段到 extra_info，用于后续设置 MQSchema
        if (address_info.getIs_need_distribute() != null) {
            pp.getExtra_info().put("is_need_distribute", String.valueOf(address_info.getIs_need_distribute()));
        }

        pp.getDebug_info().setMtime(System.currentTimeMillis());
        pp.getDebug_info().getTrace_id().add(0, inputMessage.getDebugInfo().getTrace_id());
        pp.getCommon_info().setSource_name(source);
        //不应该设置CONFIDENCE
        //pp.getCommon_info().setConfidence(address_info.getConfidence());
        //pp.getLocation_info().getCenter().setConfidence(address_info.getConfidence());
        return pp;
    }

    /**
     * stvw 源：ODS 为 ODSStvwSchema（unique_id, index_id, pp_schema），直接使用 pp_schema 作为 pp，设 source_name 与 stvw_index_id。
     */
    private static PPSchema stvwProcess(InputMessage inputMessage, TraceMsg traceMsg) {
        String region = inputMessage.getRegion();
        String odsStr = PPHbase.getOds(inputMessage.getOds_id(), region, traceMsg);
        if (odsStr == null || odsStr.isEmpty()) {
            traceMsg.addErrorCode("stvw_ods_not_found");
            traceMsg.addEvent("stvw_ods_not_found", inputMessage.getOds_id());
            return null;
        }
        ODSContent odsContent = GsonUtil.GsonToBean(odsStr, ODSContent.class);
        if (odsContent == null || odsContent.getOriginContent() == null) {
            traceMsg.addErrorCode("stvw_ods_parse_failed");
            return null;
        }
        ODSStvwSchema stvwSchema = GsonUtil.GsonToBean(odsContent.getOriginContent(), ODSStvwSchema.class);
        if (stvwSchema == null || stvwSchema.getPp() == null) {
            traceMsg.addErrorCode("stvw_pp_schema_empty");
            traceMsg.addEvent("stvw_pp_schema_empty", "");
            return null;
        }
        PPSchema pp = stvwSchema.getPp();
        pp.getCommon_info().setSource_name(AccessUtil.Stvw);
        String indexId = stvwSchema.getIndex_id() != null ? stvwSchema.getIndex_id().trim() : "";
        if (StringUtils.isNotBlank(indexId)) {
            pp.getExtra_info().put("stvw_index_id", indexId);
        }
        // 算法侧 pp_schema 可能未带 pp_id，putODSPPMapping/putPP 需非空，此处补齐
        if (pp.getPp_id() == null || pp.getPp_id().isEmpty()) {
            pp.setPp_id(GenerateID.generateIndexId(region));
        }
        // trace_id 由公共流程统一 add（flatMap 第 179 行），此处不再添加，避免重复
        return pp;
    }

    private static PPSchema hotfixUpdateProcess(InputMessage inputMessage,TraceMsg traceMsg){
        String ods_id = inputMessage.getOds_id();
        String region = inputMessage.getRegion();


        ODSContent odsContent = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.getOds_id(), inputMessage.region, traceMsg), ODSContent.class);
        HotFixOdsSchema hotFixContent = GsonUtil.GsonToBean(odsContent.getOriginContent(), HotFixOdsSchema.class);
        if (hotFixContent == null) {
            traceMsg.addErrorCode("hotfix_ods_parse_failed");
            return null;
        }
        if (hotFixContent.getHotfix_info() == null) {
            traceMsg.addErrorCode("hotfix_info_null");
            traceMsg.addEvent("hotfix_info_null", "ODS is not hot_fix format (e.g. stvw uses ODSStvwSchema)");
            return null;
        }

        String index_id = hotFixContent.getIndex_id();
        traceMsg.addErrorCode("HOTFIX UPDATE");
        traceMsg.addEvent("hotfix update","index = " + index_id + " " + hotFixContent.getHotfix_info().toString());
        PPSchema pp;


        index_id = hotFixContent.getIndex_id();
        IndexSchema index = PPHbase.getIndex(index_id, region, traceMsg);
        String pp_id = PPHbase.getODSPPMapping(ods_id, region, traceMsg);
        String lang_code = region_lang_code_mapping.get(region);

        if (StringUtils.isNotBlank(pp_id)) {
            pp = PPHbase.getPP(pp_id, region, traceMsg);
            if (pp == null){
                traceMsg.addErrorCode("NOT FIND PP");
                traceMsg.addEvent("",GsonUtil.BeanToJson(hotFixContent));
                return null;
            }
        } else {
            pp = new PPSchema();
            pp.setPp_id(GenerateID.generateIndexId(region));
            pp.set_deleted(false);
            pp.setPoi_info(index.getPoi_info());
            pp.setLocation_info(index.getLocation_info());
            pp.setAdmin_info(index.getAdmin_info());
            pp.setAddress_info(index.getAddress_info());
            pp.setPlace_type(index.getPlace_type());
            pp.getExtra_info().put("ods_id", ods_id);

            pp.getAddress_info().getAlias_formatted_address().clear();
            pp.getPoi_info().getName_info().getAlias_name().clear();
            pp.getAddress_info().getRaw_address().clear();
            pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(index.getExtra_info().getOrDefault("raw_address",""),lang_code));
        }

        Map<String, String> hotfix_info = hotFixContent.getHotfix_info();

        if (hotfix_info.containsKey("admin_division_1"))
            pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(hotfix_info.get("admin_division_1"));

        if (hotfix_info.containsKey("admin_division_2"))
            pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(hotfix_info.get("admin_division_2"));

        if (hotfix_info.containsKey("admin_division_3"))
            pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(hotfix_info.get("admin_division_3"));

        if (hotfix_info.containsKey("admin_division_4"))
            pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(hotfix_info.get("admin_division_4"));

        if (hotfix_info.containsKey("admin_division_5"))
            pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(hotfix_info.get("admin_division_5"));


        if (hotfix_info.containsKey("poi_name"))
            pp.getPoi_info().getName_info().getName().put(lang_code,hotfix_info.get("poi_name"));

        for (int i = 1; i <= 4; i++) {
            String street = String.format("street_%d", i);
            String street_name = String.format("street_%d_name",i);
            String street_number = String.format("street_%d_number",i);
            if (hotfix_info.containsKey(street))
                pp.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).setValue(hotfix_info.get(street));
            if (hotfix_info.containsKey(street_name))
                pp.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).setStreet_name(hotfix_info.get(street_name));
            if (hotfix_info.containsKey(street_number))
                pp.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).setStreet_number(hotfix_info.get(street_number));
        }
        for (int i = 1; i <= 4; i++) {
            String area = String.format("area_%d", i);
            String area_number = String.format("area_%d_number",i);
            if (hotfix_info.containsKey(area))
                pp.getAddress_info().getAddress_component().getArea_info().get(area).get(lang_code).setValue(hotfix_info.get(area));
            if (hotfix_info.containsKey(area_number))
                pp.getAddress_info().getAddress_component().getArea_info().get(area).get(lang_code).setArea_number(hotfix_info.get(area_number));
        }

        if(hotfix_info.containsKey("house_number"))
            pp.getAddress_info().getAddress_component().setHouse_number(hotfix_info.get("house_number"));
        if(hotfix_info.containsKey("building_number"))
            pp.getAddress_info().getAddress_component().setBuilding_number(hotfix_info.get("building_number"));
        if(hotfix_info.containsKey("floor_number"))
            pp.getAddress_info().getAddress_component().setFloor_number(hotfix_info.get("floor_number"));
        if(hotfix_info.containsKey("room_number"))
            pp.getAddress_info().getAddress_component().setRoom_number(hotfix_info.get("room_number"));

        if(hotfix_info.containsKey("latitude"))
            pp.getLocation_info().getCenter().setLat(Double.parseDouble(hotfix_info.get("latitude")));
        if(hotfix_info.containsKey("longitude"))
            pp.getLocation_info().getCenter().setLon(Double.parseDouble(hotfix_info.get("longitude")));

        Tuple2<String, String> fmtTuple2 = GenerateFmt.generateFmt(pp);

        pp.getAddress_info().getFormatted_address().put(region_lang_code_mapping.get(region), fmtTuple2.f0);
        pp.getAddress_info().getPartial_formatted_address().put(region_lang_code_mapping.get(region), fmtTuple2.f1);


        pp.getCommon_info().setSource_name(AccessUtil.HotFix);
        pp.getCommon_info().setConfidence(99);
        pp.getLocation_info().getCenter().setConfidence(99);
        pp.getCommon_info().setCopyright(true);
        pp.getDebug_info().setMtime(System.currentTimeMillis());
        pp.getDebug_info().getTrace_id().add(0, inputMessage.getDebugInfo().getTrace_id());
        pp.getDebug_info().setVersion(inputMessage.getDebugInfo().getVersion());
        pp.getDebug_info().setCtime(System.currentTimeMillis());
        pp.getDebug_info().setMtime(System.currentTimeMillis());

        return pp;
    }

    private static PPSchema hotfixNewProcess(InputMessage inputMessage,TraceMsg traceMsg){

        String region = inputMessage.getRegion();
        traceMsg.addErrorCode("HOTFIX NEW");

        ODSContent odsContent = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.getOds_id(), region, traceMsg), ODSContent.class);
        HotFixOdsSchema hotFixContent = GsonUtil.GsonToBean(odsContent.getOriginContent(), HotFixOdsSchema.class);

        InfoSchema poi_info = hotFixContent.getPoi_info();
        PPSchema pp = new PPSchema();
        pp.setPp_id(GenerateID.generateIndexId(region));
        pp.setCommon_info(poi_info.getCommon_info());
        pp.setExtra_info(poi_info.getExtra_info());
        pp.set_deleted(false);
        pp.setAdmin_info(poi_info.getAdmin_info());
        pp.setAddress_info(poi_info.getAddress_info());
        pp.setLocation_info(poi_info.getLocation_info());
        pp.setPoi_info(poi_info.getPoi_info());
        pp.setPlace_type(poi_info.getPlace_type());
        pp.getCommon_info().setSource_name(AccessUtil.HotFix);
        pp.getCommon_info().setConfidence(99);
        pp.getLocation_info().getCenter().setConfidence(99);
        pp.getCommon_info().setCopyright(true);
        pp.getDebug_info().setMtime(System.currentTimeMillis());
        pp.getDebug_info().getTrace_id().add(0, inputMessage.getDebugInfo().getTrace_id());
        pp.getDebug_info().setVersion(inputMessage.getDebugInfo().getVersion());
        pp.getDebug_info().setCtime(System.currentTimeMillis());
        pp.getDebug_info().setMtime(System.currentTimeMillis());

        return pp;

    }


    private static PPSchema hotfixDeleteProcess(InputMessage inputMessage,TraceMsg traceMsg){

        ODSContent odsContent = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.getOds_id(), inputMessage.region, traceMsg), ODSContent.class);
        HotFixOdsSchema hotFixContent = GsonUtil.GsonToBean(odsContent.getOriginContent(), HotFixOdsSchema.class);
        String index_id = hotFixContent.getIndex_id();
        IndexSchema index = PPHbase.getIndex(index_id, inputMessage.region, traceMsg);
        traceMsg.addErrorCode("HOTFIX DELETE");
        traceMsg.addEvent("hotfix delete","index = " + index_id);
        return PPHbase.getPP(index.getExtra_info().get("master_pp_id"), inputMessage.region, traceMsg);
    }

    private static PPSchema polygonFillProcess(InputMessage inputMessage,TraceMsg traceMsg){
        PPSchema pp = new PPSchema();
        ODSContent odsContent = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.getOds_id(), inputMessage.region, traceMsg), ODSContent.class);
        HotFixOdsSchema hotFixContent = GsonUtil.GsonToBean(odsContent.getOriginContent(), HotFixOdsSchema.class);
        
        pp = PPHbase.getPP(hotFixContent.getId_info().getPp_id(), inputMessage.region, traceMsg);
        if (pp == null) {
            traceMsg.addErrorCode("NOT FIND PP");
            traceMsg.addEvent("target_pp_id", hotFixContent.getId_info().getPp_id());
            traceMsg.addEvent("region", inputMessage.getRegion());
            traceMsg.addEvent("full_payload", GsonUtil.BeanToJson(hotFixContent));
            return null;
        }
        // 保证每个index_id只有一个挖掘的polygon
        String pp_id = hotFixContent.getId_info().getIndex_id() + "_polygon";
        pp.setPp_id(pp_id);
        pp.getExtra_info().put("polygon", hotFixContent.getPolygon());
        pp.getCommon_info().setSource_name(AccessUtil.PolygonFill);
        // 强制重融
        pp.getCommon_info().setConfidence(99);
        pp.getLocation_info().getCenter().setConfidence(99);
        // 防止复制的pp被软删
        pp.set_deleted(false);
        return pp;
    }

    private static PPSchema polygonDataProcess(InputMessage inputMessage,TraceMsg traceMsg){
        PPSchema pp = new PPSchema();
        ODSContent odsContent = GsonUtil.GsonToBean(PPHbase.getOds(inputMessage.getOds_id(), inputMessage.region, traceMsg), ODSContent.class);
        HotFixOdsSchema hotFixContent = GsonUtil.GsonToBean(odsContent.getOriginContent(), HotFixOdsSchema.class);
        if (hotFixContent.getId_info() == null || StringUtils.isBlank(hotFixContent.getPolygon_data())) {
            traceMsg.addErrorCode("polygonData_invalid_ods");
            traceMsg.addEvent("id_info_or_polygon_data_missing", GsonUtil.BeanToJson(hotFixContent));
            return null;
        }
        pp = PPHbase.getPP(hotFixContent.getId_info().getPp_id(), inputMessage.region, traceMsg);
        if (pp == null) {
            traceMsg.addErrorCode("NOT FIND PP");
            traceMsg.addEvent("target_pp_id", hotFixContent.getId_info().getPp_id());
            traceMsg.addEvent("region", inputMessage.getRegion());
            traceMsg.addEvent("full_payload", GsonUtil.BeanToJson(hotFixContent));
            return null;
        }
        // 每一个原生polygon理应对应一个父子点pp
        String pp_id = hotFixContent.getId_info().getIndex_id() + "_polygonData";
        pp.setPp_id(pp_id);
        pp.getExtra_info().put("polygon", hotFixContent.getPolygon_data());
        pp.getCommon_info().setSource_name(AccessUtil.PolygonData);
        // 强制重融
        pp.getCommon_info().setConfidence(99);
        pp.getLocation_info().getCenter().setConfidence(99);
        // 防止复制的pp被软删
        pp.set_deleted(false);
        return pp;
    }


    private static MQSchema transMQSchema(PPSchema pp, InputMessage inputMessage, String messageType, String index_id) {
        MQSchema mqSchema = new MQSchema();
        //设置producer
        mqSchema.setProducer(Producer.STANDARD);
        //设置messageType
        mqSchema.setMessage_type(messageType);
        //设置ppid
        mqSchema.setPp_id(pp.getPp_id());
        //发送时间 秒
        mqSchema.setSend_time(System.currentTimeMillis());
        //设置trace_id
        mqSchema.setDebug_info(new DebugSchema(inputMessage.getDebugInfo().getTrace_id(), inputMessage.getDebugInfo().getVersion()));
        //设置结构体
        mqSchema.setRegion(inputMessage.getRegion());
        mqSchema.setPriority(inputMessage.getPriority());

        StandardSchema schema = new StandardSchema();
        schema.setSource(pp.getCommon_info().getSource_name());
        schema.setMessage_type(inputMessage.getMessageType());
        schema.setPp_id(pp.getPp_id());
        schema.setIndex_id(index_id);

        mqSchema.setStandard_info(schema);
        
        // 针对 address_std 源，从 extra_info 中读取 is_need_distribute 字段
        if (AccessUtil.AddressStd.equals(inputMessage.getSource()) || AccessUtil.ZipcodeStd.equals(inputMessage.getSource())) {
            String isNeedDistributeStr = pp.getExtra_info().get("is_need_distribute");
            if (StringUtils.isNotBlank(isNeedDistributeStr)) {
                mqSchema.setIs_need_distribute(Boolean.parseBoolean(isNeedDistributeStr));
            }
        }
        
        // 设置优先级
        return mqSchema;
    }

}
