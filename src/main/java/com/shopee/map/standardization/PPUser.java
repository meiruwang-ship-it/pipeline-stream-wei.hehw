package com.shopee.map.standardization;

import com.google.gson.Gson;
import com.shopee.map.access.*;
import com.shopee.map.filter.Filter;
import com.shopee.map.filter.filterUtils;
import com.shopee.map.schema.*;
import com.shopee.map.utils.*;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.util.*;

import static com.shopee.map.standardization.PPGoogle.nerKeys;
import static com.shopee.map.standardization.PPStaticSource.transMQSchema;
import static com.shopee.map.utils.CommonUtil.capitalizeWord;

public class PPUser {
    public static MQSchema processUser(com.shopee.map.standardization.InputMessage inputMessage,PPHbase hbase) {
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.version = inputMessage.getDebugInfo().getVersion();
        traceMsg.trace_id = inputMessage.getDebugInfo().getTrace_id();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.message_type = inputMessage.messageType;
        traceMsg.ods_id = inputMessage.getOds_id();
        try {
            PPSchema resultPP = new PPSchema();
            String old_pp_id = PPHbase.getODSPPMapping(inputMessage.ods_id, inputMessage.region, traceMsg);
            if (StringUtils.isBlank(old_pp_id)) {
                String ppID = GenerateID.generateIndexId("ID");
                traceMsg.addEvent(inputMessage.getMessageType(), "odsID:" + inputMessage.getOds_id() + " gen new ppid:" + ppID);
                // pp 数据处理
                traceMsg.pp_id = ppID;
                PPSchema newPP = dealUserPP(inputMessage, traceMsg);
                if (newPP == null)
                    return null;
                newPP.setPp_id(ppID);
                newPP.getDebug_info().getTrace_id().add(inputMessage.getDebugInfo().getTrace_id());
                newPP.getDebug_info().setCtime(System.currentTimeMillis() / 1000);
                newPP.getDebug_info().setMtime(System.currentTimeMillis() / 1000);
                newPP.getDebug_info().setMessage_type(inputMessage.getMessageType());

                // 准入过滤
                if (!Filter.filter(newPP,traceMsg)) {
                    traceMsg.has_error = true;
                    traceMsg.addErrorCode("filter_data_fail");
                    traceMsg.addEvent("filter_data_fail", String.format("health_check:%s, pp:%s", newPP.getDebug_info().getHealth_check(), GsonUtil.BeanToJson(newPP)));
                    return null;
                }

                // 写入 pp hbase
                String rowKey = String.format("%s", newPP.getPp_id());
                PPHbase.putPP(rowKey, newPP, inputMessage.region, traceMsg);

                traceMsg.addEvent("write_pp_hbase", String.format("rowkey:%s", rowKey));

                // 写入 ods pp 关系库
                PPHbase.putODSPPMapping(inputMessage.ods_id, ppID, inputMessage.region, traceMsg);

                traceMsg.addEvent("write_mapping_hbase", String.format("rowkey:%s", rowKey));

                resultPP = newPP;
            } else{

                traceMsg.addEvent(inputMessage.getMessageType(), "odsID:" + inputMessage.getOds_id());


                String ppID = "";
                if (StringUtils.isBlank(old_pp_id)) {
                    // 生成新 ppid
                    ppID = GenerateID.generateIndexId("ID");
                    traceMsg.addEvent("null_ppid_mapping_hbase", String.format("odsID:%s newPPID:%s", inputMessage.getOds_id(), ppID));
                } else {
                    ppID = old_pp_id;
                    traceMsg.addEvent("exist_ppid_mapping_hbase", "odsID:" + inputMessage.getOds_id()+ " ppid: " + ppID);
                }

                // pp 数据处理
                PPSchema newPP = dealUserPP(inputMessage, traceMsg);
                if (newPP == null)
                    return null;

                PPSchema oldPP = PPHbase.getPP(old_pp_id, inputMessage.region, traceMsg);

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

                inputMessage.setMessageType(message_type);
                newPP.setPp_id(ppID);
                traceMsg.pp_id = ppID;
                newPP.getDebug_info().getTrace_id().add(inputMessage.getDebugInfo().getTrace_id());
                newPP.getDebug_info().setCtime(oldPP.getDebug_info().getCtime());
                newPP.getDebug_info().setMtime(System.currentTimeMillis() / 1000);
                newPP.getDebug_info().setMessage_type(message_type);
                newPP.getDebug_info().setVersion(inputMessage.getDebugInfo().getVersion());

                // 准入过滤
                if (!Filter.filter(newPP,traceMsg)) {
                    traceMsg.has_error = true;
                    traceMsg.addErrorCode("filter_data_fail");
                    traceMsg.addEvent("filter_data_fail", String.format("health_check:%s, pp:%s", newPP.getDebug_info().getHealth_check(), GsonUtil.BeanToJson(newPP)));
                    return null;
                }

                PPHbase.putPP(ppID, newPP, inputMessage.region, traceMsg);

                traceMsg.addEvent("write_pp_hbase", String.format("rowkey:%s", ppID));

                // 写入 ods pp 关系库

                PPHbase.putODSPPMapping(inputMessage.ods_id, ppID, inputMessage.region, traceMsg);

                traceMsg.addEvent("write_mapping_hbase", String.format("rowkey:%s", inputMessage.ods_id));

                resultPP = newPP;
            }
            traceMsg.pp_id = resultPP.getPp_id();
            return transMQSchema(resultPP, inputMessage);
        }catch (Exception e) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("catch_error");
            traceMsg.addEvent("catch_error", CommonUtil.getStackTrace(e));
            return null;
        } finally {
            traceMsg.writeEvents();
        }
    }

    public static PPSchema  dealUserPP(InputMessage inputMessage, TraceMsg traceMsg){
        // 根据 raw_id 读取 hbase
        String value = PPHbase.getOds(inputMessage.ods_id, inputMessage.region, traceMsg);
        ODSContent odsContent = GsonUtil.GsonToBean(value,ODSContent.class);

        // 解析 user schema
        ODSUserSchema userOds = new Gson().fromJson(odsContent.getOriginContent(), ODSUserSchema.class);

        // raw address
        String rawAddress = userOds.getAddress();
        rawAddress = CommonUtil.removePhoneAddress(rawAddress);
        rawAddress = CommonUtil.removeGPlus(rawAddress);
        String message_content = GsonUtil.BeanToJson(rawAddress);
        String message_type = "raw_address_before";
        traceMsg.addEvent(message_type, message_content);

        // 解析 _decoded_extinfo 和 ['parsed_extinfo']['geoinfo']
        ODSUserExtInfo extInfo = ODSUserExtInfo.ODSUserExtInfoNewByJson(userOds.get_decoded_extinfo());
        GeoInfo geoInfo = extInfo.getGeoInfoObject();
        message_content = GsonUtil.BeanToJson(geoInfo);
        message_type = "geoInfo_before";
        traceMsg.addEvent(message_type, message_content);

        PPSchema pp = new PPSchema();
        pp.getCommon_info().setSource_name(inputMessage.source);
        pp.getCommon_info().setSource_version(inputMessage.getDebugInfo().getVersion());
        pp.getCommon_info().setCopyright(true);

        // location_info 填充和置信度判断
        Double lon = geoInfo.getRegion().getLongitude();
        Double lat = geoInfo.getRegion().getLatitude();

        int confidence = CommonUtil.getLocationConfidence(
                AccessUtil.User, geoInfo.isGeoinfo_confirm(), geoInfo.isUser_adjusted(), geoInfo.isUser_verified());

        pp.getCommon_info().setConfidence(confidence);

        InfoSchema.LocationInfo locationInfo = new InfoSchema.LocationInfo();
        InfoSchema.LocationInfo.Center center = new InfoSchema.LocationInfo.Center();
        center.setConfidence(confidence);
        center.setLat(lat);
        center.setLon(lon);
        locationInfo.setCenter(center);
        pp.setLocation_info(locationInfo);

        message_content = GsonUtil.BeanToJson(locationInfo);
        message_type = "location_info__before";
        traceMsg.addEvent(message_type, message_content);

        // admin info 填充字段
        InfoSchema.AdminInfo adminInfo = new InfoSchema.AdminInfo();
        List<String> zipcodeList = new ArrayList<>();
        zipcodeList.add(userOds.getZipcode());
        adminInfo.setZipcode(zipcodeList);

        InfoSchema.AdminInfo.AdminDivision adminDivision = new InfoSchema.AdminInfo.AdminDivision(
                userOds.getCountry(),
                new InfoSchema.AdminInfo.AdminDivision.Value(userOds.getState()),
                new InfoSchema.AdminInfo.AdminDivision.Value(userOds.getCity()),
                new InfoSchema.AdminInfo.AdminDivision.Value(userOds.getDistrict()),
                new InfoSchema.AdminInfo.AdminDivision.Value(userOds.getTown()),
                new InfoSchema.AdminInfo.AdminDivision.Value(""),
                new InfoSchema.AdminInfo.AdminDivision.Value(""),
                new InfoSchema.AdminInfo.AdminDivision.Value(""),
                new InfoSchema.AdminInfo.AdminDivision.Value("")
        );
        adminInfo.setAdmin_division(adminDivision);
        pp.setAdmin_info(adminInfo);

        message_content = GsonUtil.BeanToJson(adminInfo);
        message_type = "admin_info__before";
        traceMsg.addEvent(message_type, message_content);

        // 调用 rgc
        // 坐标是否为空
        if (lon != null && lat != null) {
            RgcUtil.RgcInput rgcInput = new RgcUtil.RgcInput();
            rgcInput.setCountry("ID");
            rgcInput.setLang("en");
            rgcInput.setDivision_level(3);
            rgcInput.setRequest_type(1);
            rgcInput.setUse_case("be.map.rgc_admin");
            rgcInput.setLon(lon);
            rgcInput.setLat(lat);

            message_content = GsonUtil.BeanToJson(rgcInput);
            message_type = "user_rgc_before";
            traceMsg.addEvent(message_type, message_content);

            RgcUtil.RgcOutPut rgcOutPut = null;
            try {
                rgcOutPut = RgcUtil.Rgc(rgcInput);
            } catch (Exception e) {
                traceMsg.addErrorCode("CALL RGC ERROR");
                traceMsg.writeEvents();
                return null;
            }

            message_content = GsonUtil.BeanToJson(rgcInput);
            message_type = "user_rgc_after";
            traceMsg.addEvent(message_type, message_content);

            InfoSchema.AdminInfo.AdminDivision.Value L1 = new InfoSchema.AdminInfo.AdminDivision.Value(capitalizeWord(rgcOutPut.getDivision_info_list().get(1).division_name));
            InfoSchema.AdminInfo.AdminDivision.Value L2 = new InfoSchema.AdminInfo.AdminDivision.Value(capitalizeWord(rgcOutPut.getDivision_info_list().get(2).division_name));
            InfoSchema.AdminInfo.AdminDivision.Value L3 = new InfoSchema.AdminInfo.AdminDivision.Value(capitalizeWord(rgcOutPut.getDivision_info_list().get(3).division_name));

            pp.getAdmin_info().getAdmin_division().setAdmin_division_1(L1);
            pp.getAdmin_info().getAdmin_division().setAdmin_division_2(L2);
            pp.getAdmin_info().getAdmin_division().setAdmin_division_3(L3);
            pp.getAdmin_info().getAdmin_division().setRegion("ID");
        }


        Map<String, String> nerResults = new HashMap<>();


        // ner 切词
        NerSchema.NerOutput nerOutput = PPHbase.getNERid(rawAddress, inputMessage.region, traceMsg);

        if(nerOutput == null){
            NerSchema.ExistingEntities existingEntities = new NerSchema.ExistingEntities(
                    adminDivision.getAdmin_division_1().getValue(),
                    adminDivision.getAdmin_division_2().getValue(),
                    adminDivision.getAdmin_division_3().getValue()
            );

            message_content = GsonUtil.BeanToJson(existingEntities);
            message_type = "user_ner_before";
            traceMsg.addEvent(message_type, message_content);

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

        nerOutput.getResult().forEach(entity -> nerResults.put(entity.type, entity.target_value));

        message_content = GsonUtil.BeanToJson(nerResults);
        message_type = "user_ner_after";
        traceMsg.addEvent(message_type, message_content);

        // sa 标准化
        if (!nerResults.containsKey("zipcode")) {
            nerResults.put("zipcode", userOds.getZipcode());
        }

        message_content = GsonUtil.BeanToJson(nerResults);
        message_type = "user_sa_before";
        traceMsg.addEvent(message_type, message_content);

        Map<String, String> final_standardization_address = StandardizationAddress.get_standard_address(nerResults);

        message_content = GsonUtil.BeanToJson(nerResults);
        message_type = "user_sa_after";
        traceMsg.addEvent(message_type, message_content);

        // 使用 sa 结果填 ad4/5
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(capitalizeWord(final_standardization_address.get("admin_division_4")));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(capitalizeWord(final_standardization_address.get("admin_division_5")));

        // 填 address_info 字段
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

        // 填 base info
        pp.setPlace_type(filterUtils.isNotNull(nerResults.get("place_name")) ? 0 : 1);

        if (pp.getPlace_type() == 0)
            pp.getPoi_info().getName_info().getName().put("id",capitalizeWord(final_standardization_address.get("place_name")));

        // 填 poi_info 字段
        setPOIInfo(pp, nerResults);

        message_content = GsonUtil.BeanToJson(pp);
        message_type = "ppschema_finish";
        traceMsg.addEvent(message_type, message_content);

        return pp;
    }


    public static void setPOIInfo(PPSchema pp, Map<String, String> nerResults) {
        InfoSchema.PoiInfo.NameInfo poiNameInfo = new InfoSchema.PoiInfo.NameInfo();
        InfoSchema.PoiInfo.Category poiCategory = new InfoSchema.PoiInfo.Category();

        if (filterUtils.isNotNull(nerResults.get("place_name"))) {
            // name
            Map<String, String> poiNameMap = new HashMap<>();
            poiNameMap.put("id", nerResults.get("place_name"));
            poiNameInfo.setName(poiNameMap);

        }
        // category
        List<String> cList = getPOICategory(nerResults.get("place_name"));
        poiCategory.setCode(cList.get(0));
        poiCategory.setValue(cList.get(1));

        InfoSchema.PoiInfo poiInfo = new InfoSchema.PoiInfo(poiNameInfo, poiCategory);
        pp.setPoi_info(poiInfo);
    }

    public static List<String> getPOICategory(String poiName) {
        if (filterUtils.isNotNull(poiName)) {
            poiName = poiName.toLowerCase();
        } else {
            poiName = "";
        }
        poiName = poiName.replace(",", "");

        List<String> codeList = new ArrayList<>();
        List<POICategoryMapping.NormalEntry> keyMap = POICategoryMapping.POICategoryMappingNew();

        String categoryKeyWord = "";
        for (POICategoryMapping.NormalEntry entryL1: keyMap) {
//            System.out.println("loop l1");
//            System.out.println("l1:" + entryL1);

            for (POICategoryMapping.NormalEntry entryL2: entryL1.getDetails()) {
                for (POICategoryMapping.NormalEntry entryL3: entryL2.getDetails()) {
                    boolean flag4 = false;
                    for (POICategoryMapping.NormalEntry entryL4: entryL3.getDetails()) {
                        for (String keyWord: entryL4.getKeywords()) {
                            String lowKeyWord = keyWord.toLowerCase();
                            if (isExactMatch(lowKeyWord, poiName)) {
//                                System.out.println("loop l4");
//                                System.out.println("l4:" + entryL4);

                                codeList.add(entryL1.getCode());
                                codeList.add(entryL2.getCode());
                                codeList.add(entryL3.getCode());
                                codeList.add(entryL4.getCode());
                                categoryKeyWord = keyWord;
                                flag4 = true;
                            }
                            // break keyword loop
                            if (flag4) {
                                break;
                            }
                        }

                        if (flag4) {
                            // break level 4 loop
                            break;
                        }
                    }
                }
            }
        }
        String code = String.join("_", codeList);
        List<String> result = new ArrayList<>();
        result.add(code);
        result.add(categoryKeyWord);

        return result;


    }

    public static Boolean isExactMatch(String keyWord, String wordString) {
        if (keyWord.length() == 0) {
            return false;
        }

        boolean f0 = keyWord.equals(wordString);
        boolean f1 = wordString.startsWith(keyWord + " ");
        boolean f2 = wordString.endsWith("" + keyWord);
        boolean f3 = wordString.contains(" "+keyWord+" ");


        return f0 || f1 || f2 || f3;
    }


}
