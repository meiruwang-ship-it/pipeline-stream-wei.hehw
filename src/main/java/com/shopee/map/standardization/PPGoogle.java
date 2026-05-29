package com.shopee.map.standardization;

import com.shopee.map.access.ODSContent;
import com.shopee.map.filter.Filter;
import com.shopee.map.schema.*;
import com.shopee.map.utils.*;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.*;

import static com.shopee.map.filter.filterUtils.isNotNull;
import static com.shopee.map.standardization.PPStaticSource.transMQSchema;
import static com.shopee.map.standardization.PPUser.getPOICategory;
import static com.shopee.map.utils.CommonUtil.capitalizeWord;

public class PPGoogle {

    public static final Set<String> nerKeys = new HashSet<String>() {{
        add("admin_division_1");
        add("admin_division_2");
        add("admin_division_3");
        add("admin_division_4");
        add("admin_division_5");
        add("block");
        add("zipcode");
        add("jalan");
        add("jalan_name");
        add("jalan_number");
        add("gang");
        add("gang_name");
        add("gang_number");
        add("place_name");
        add("house_number");
        add("rt");
        add("rw");
        add("formatted_address");
        add("partial_formatted_address");
    }};



    public static MQSchema processGoogle(InputMessage inputMessage,PPHbase hbase) {
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.version = inputMessage.getDebugInfo().getVersion();
        traceMsg.trace_id = inputMessage.getDebugInfo().getTrace_id();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.message_type = inputMessage.getMessageType();
        traceMsg.ods_id = inputMessage.getOds_id();
        try {
            PPSchema resultPP = new PPSchema();
            String old_pp_id = PPHbase.getODSPPMapping(inputMessage.ods_id, inputMessage.region, traceMsg);
            if (StringUtils.isBlank(old_pp_id)) {
                PPSchema pp = dealGooglePP(inputMessage,traceMsg);
                String ppID = GenerateID.generateIndexId(inputMessage.getRegion());
                if (pp == null)
                    return null;
                pp.setPp_id(ppID);
                traceMsg.pp_id = ppID;
                pp.getDebug_info().getTrace_id().add(inputMessage.getDebugInfo().getTrace_id());
                pp.getDebug_info().setCtime(System.currentTimeMillis() / 1000);
                pp.getDebug_info().setMtime(System.currentTimeMillis() / 1000);
                pp.getDebug_info().setMessage_type(inputMessage.messageType);
                // 准入过滤
                if (!Filter.filter(pp,traceMsg)) {
                    traceMsg.has_error = true;
                    traceMsg.addErrorCode("filter_data_fail");
                    traceMsg.addEvent("filter_data_fail", String.format("health_check:%s, pp:%s", pp.getDebug_info().getHealth_check(), GsonUtil.BeanToJson(pp)));
                    return null;
                }

                String row_key = pp.getPp_id();
                PPHbase.putPP(row_key, pp, inputMessage.region, traceMsg);

                traceMsg.addEvent("write_pp_hbase", String.format("rowkey:%s", row_key));

                PPHbase.putODSPPMapping(inputMessage.ods_id, ppID, inputMessage.region, traceMsg);

                traceMsg.addEvent("write_mapping_hbase", String.format("rowkey:%s", row_key));

                resultPP = pp;
            } else{

                traceMsg.addEvent(inputMessage.getMessageType(), "odsID:" + inputMessage.getOds_id());

                // 查询 ods pp 关系库
                //String old_pp_id = ppHbase.getODSPPMapping(inputMessage.ods_id).getPPID();

                String ppID = "";
                if (StringUtils.isBlank(old_pp_id)) {
                    ppID = GenerateID.generateIndexId("ID");
                    traceMsg.addEvent("null_ppid_mapping_hbase", String.format("odsID:%s newPPID:%s", inputMessage.getOds_id(), ppID));
                } else {
                    ppID = old_pp_id;
                    traceMsg.addEvent("exist_ppid_mapping_hbase", "odsID:" + inputMessage.getOds_id()+ " ppid: " + ppID);
                }
                traceMsg.pp_id = ppID;
                // pp 数据处理和数据存入 pp hbase
                PPSchema newPP = dealGooglePP(inputMessage,traceMsg);
                if (newPP == null)
                    return null;
                String rowKey = ppID;
                PPSchema oldPP = PPHbase.getPP(rowKey, inputMessage.region, traceMsg);

                traceMsg.addEvent("old_pp_data", String.format("%s", GsonUtil.BeanToJson(oldPP)));
                traceMsg.addEvent("new_pp_data", String.format("%s", GsonUtil.BeanToJson(newPP)));
                String message_type;

                // 判断pp数据关键字段是否变化
                if (oldPP.getFormattedAddress("id").equals(newPP.getFormattedAddress("id"))) {
                    message_type = AccessUtil.UpdateNoAggregate;
                } else {
                    message_type = AccessUtil.UpdateAggregate;
                }

                if (inputMessage.messageType.equals(AccessUtil.Refresh))
                    message_type = AccessUtil.Refresh;


                newPP.setPp_id(ppID);
                newPP.getDebug_info().getTrace_id().add(inputMessage.getDebugInfo().getTrace_id());
                newPP.getDebug_info().setCtime(oldPP.getDebug_info().getCtime());
                newPP.getDebug_info().setMtime(System.currentTimeMillis() / 1000);
                newPP.getDebug_info().setMessage_type(message_type);

                // 准入过滤
                if (!Filter.filter(newPP,traceMsg)) {
                    traceMsg.has_error = true;
                    traceMsg.addErrorCode("filter_data_fail");
                    traceMsg.addEvent("filter_data_fail", String.format("health_check:%s, pp:%s", newPP.getDebug_info().getHealth_check(), GsonUtil.BeanToJson(newPP)));
                    return null;
                }
                PPHbase.putPP(ppID, newPP, inputMessage.region, traceMsg);

                traceMsg.addEvent("write_pp_hbase", String.format("rowkey:%s", rowKey));

                // 写入 ods pp 关系库
                PPHbase.putODSPPMapping(inputMessage.ods_id, ppID, inputMessage.region, traceMsg);

                traceMsg.addEvent("write_mapping_hbase", String.format("rowkey:%s", inputMessage.ods_id));

                resultPP = newPP;
            }
            traceMsg.pp_id = resultPP.getPp_id();
            return transMQSchema(resultPP, inputMessage);
        } catch (Exception e) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("catch_error");
            traceMsg.addEvent("catch_error", CommonUtil.getStackTrace(e));
            return null;
        } finally {
            traceMsg.writeEvents();
        }
    }


    public static PPSchema dealGooglePP(InputMessage inputMessage,TraceMsg traceMsg) {
        String value = PPHbase.getOds(inputMessage.getOds_id(), inputMessage.region, traceMsg);
        ODSContent odsContent = GsonUtil.GsonToBean(value, ODSContent.class);
        PPSchema pp = new PPSchema();

        // 解析 google schema
        ODSGoogleSchema result = GsonUtil.GsonToBean(odsContent.getOriginContent(), ODSGoogleSchema.class);


        HashMap<String, Object> access = new HashMap<String, Object>() {{
            put("country", null);
            put("administrative_area_level_1", null);
            put("administrative_area_level_2", null);
            put("administrative_area_level_3", null);
            put("administrative_area_level_4", null);
            put("administrative_area_level_5", null);
            put("administrative_area_level_6", null);
            put("administrative_area_level_7", null);
            put("administrative_area_level_8", null);
            put("route", null);
            put("street_number", null);
            put("postal_code", null);
            put("place_id", result.getPlace_id());
            put("formatted_address", result.getFormatted_address());
            put("latitude", result.getGeometry().getLocation().getLat());
            put("longitude", result.getGeometry().getLocation().getLon());
            put("raw_id", UUID.randomUUID().toString());
            put("version", new SimpleDateFormat("yyyy-MM-dd").format(new Date()));
            put("point_of_interest", null);
            put("location_type", result.getGeometry().getLocation_type());
            put("types", null);
        }};

        result.getAddress_components()
                .stream()
                .filter(addressComponent -> addressComponent.getTypes() != null && addressComponent.getTypes().size() != 0 && access.containsKey(addressComponent.getTypes().get(0)))
                .forEach(addressComponent -> access.put(addressComponent.getTypes().get(0), addressComponent.getLong_name()));

        if (result.getFormatted_address() == null || "".equals(result.getFormatted_address()))
            return null;

        String rawAddress = (String) access.remove("formatted_address");
        access.put("raw_address", rawAddress);
        traceMsg.addEvent("google_result",GsonUtil.BeanToJson(access));

        Map<String, String> ner_results = new HashMap<>();
        double lon = (double) access.getOrDefault("longitude",0.0);
        double lat = (double) access.getOrDefault("latitude",0.0);

        if (lon != 0.0 && lat != 0.0) {
            System.out.println("坐标存在, 调用 rgc");
            RgcUtil.RgcInput rgcInput = new RgcUtil.RgcInput();
            rgcInput.setCountry("ID");
            rgcInput.setLang("en");
            rgcInput.setDivision_level(3);
            rgcInput.setRequest_type(1);
            rgcInput.setUse_case("be.map.rgc_admin");
            rgcInput.setLon(lon);
            rgcInput.setLat(lat);

            RgcUtil.RgcOutPut rgcOutPut = null;
            try {
                rgcOutPut = RgcUtil.Rgc(rgcInput);
            } catch (Exception e) {
                traceMsg.has_error = true;
                traceMsg.addErrorCode("rgc error");
                traceMsg.addEvent("rgc error",CommonUtil.getStackTrace(e));
            }
            ner_results.put("admin_division_1",rgcOutPut.getDivision_info_list().get(1).division_name);
            ner_results.put("admin_division_2",rgcOutPut.getDivision_info_list().get(2).division_name);
            ner_results.put("admin_division_3",rgcOutPut.getDivision_info_list().get(3).division_name);
        }

        NerSchema.NerOutput nerOutput = PPHbase.getNERid(rawAddress, inputMessage.region, traceMsg);
        if(nerOutput == null){
            NerSchema.ExistingEntities existingEntities = new NerSchema.ExistingEntities(
                   ner_results.get("admin_division_1"),
                    ner_results.get("admin_division_2"),
                    ner_results.get("admin_division_3")
            );
            NerSchema.NerInput nerInput = new NerSchema.NerInput(
                    rawAddress,
                    existingEntities
            );
            try {
                nerOutput = NerUtil.idNer(nerInput);
            } catch (IOException e) {
                traceMsg.addErrorCode("NER ERROR");
                traceMsg.writeEvents();
                return null;
            }
            PPHbase.putNER(rawAddress,GsonUtil.BeanToJson(nerOutput), inputMessage.region, traceMsg);
        }

        nerOutput.getResult().forEach(entity -> ner_results.put(entity.type, entity.target_value));



        if (!ner_results.containsKey("zipcode"))
            ner_results.put("zipcode",(String)access.getOrDefault("postal_code",""));

        traceMsg.addEvent("sa_before",GsonUtil.BeanToJson(ner_results));
        Map<String, String> final_standardization_address = StandardizationAddress.get_standard_address(ner_results);
        traceMsg.addEvent("sa_after",GsonUtil.BeanToJson(final_standardization_address));

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(capitalizeWord(final_standardization_address.get("admin_division_1")));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(capitalizeWord(final_standardization_address.get("admin_division_2")));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(capitalizeWord(final_standardization_address.get("admin_division_3")));


        if (isNotNull(final_standardization_address.getOrDefault("admin_division_4",""))){
            pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(capitalizeWord(final_standardization_address.get("admin_division_4")));
        }else if(isNotNull((String) access.getOrDefault("administrative_area_level_4",""))){
            pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(capitalizeWord((String) access.get("administrative_area_level_4")));
        }
        if (isNotNull(final_standardization_address.getOrDefault("admin_division_5",""))){
            pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(capitalizeWord(final_standardization_address.get("admin_division_5")));
        }else if(isNotNull((String) access.getOrDefault("administrative_area_level_5",""))){
            pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(capitalizeWord((String) access.get("administrative_area_level_5")));
        }

        pp.getAdmin_info().getAdmin_division().setRegion("ID");
        pp.getAdmin_info().getZipcode().add(final_standardization_address.get("zipcode"));
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put("id", new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            final_standardization_address.getOrDefault("rw", ""), "id", "rw"
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put("id", new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            final_standardization_address.getOrDefault("rt", ""), "id", "rt"
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put("id", new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            final_standardization_address.getOrDefault("block", ""), "id", "block"
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put("id", new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            capitalizeWord(final_standardization_address.getOrDefault("jalan_name", "")),
                            "id",
                            final_standardization_address.getOrDefault("jalan_number", ""),
                            "jalan"
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put("id", new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            capitalizeWord(final_standardization_address.getOrDefault("gang_name", "")),
                            "id",
                            final_standardization_address.getOrDefault("gang_number", ""),
                            "gang"
                    ));
                }});
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(rawAddress, "id"));
        pp.getAddress_info().getFormatted_address().put("id", final_standardization_address.getOrDefault("formatted_address", ""));
        pp.getAddress_info().getPartial_formatted_address().put("id", final_standardization_address.getOrDefault("partial_formatted_address", ""));
        pp.getAddress_info().getAddress_component().setHouse_number(final_standardization_address.getOrDefault("house_number", ""));

        final_standardization_address.entrySet().stream().filter(o -> !nerKeys.contains(o.getKey())).forEach(o -> pp.getAddress_info().getAddress_component().getOthers().put(o.getKey(), o.getValue()));

        pp.setPlace_type(isNotNull(final_standardization_address.get("place_name")) ? 0 : 1);

        pp.getCommon_info().setConfidence(CommonUtil.getLocationConfidence("google", null, null, null));
        pp.getCommon_info().setSource_name("google");
        pp.getCommon_info().setSource_version(inputMessage.getDebugInfo().getVersion());
        pp.getCommon_info().setCopyright(false);

        pp.getLocation_info().getCenter().setLat(lat);
        pp.getLocation_info().getCenter().setLon(lon);
        pp.getLocation_info().getCenter().setConfidence(CommonUtil.getLocationConfidence("google", null, null, null));

        if (pp.getPlace_type() == 0) {
            pp.getPoi_info().getName_info().getName().put("id", capitalizeWord(final_standardization_address.get("place_name")));
            pp.getPoi_info().getCategory().setCode(getPOICategory(pp.getPoiName("id")).get(0));
            pp.getPoi_info().getCategory().setValue(getPOICategory(pp.getPoiName("id")).get(1));
        }

        traceMsg.addEvent("ppschema_finish",GsonUtil.BeanToJson(pp));

        return pp;

    }


}
