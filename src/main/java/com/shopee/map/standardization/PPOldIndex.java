package com.shopee.map.standardization;

import com.google.gson.Gson;
import com.shopee.map.access.ODSContent;
import com.shopee.map.filter.Filter;
import com.shopee.map.schema.*;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GenerateID;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.hashids.Hashids;

import java.util.*;

import static com.shopee.map.standardization.PPStaticSource.transMQSchema;
import static com.shopee.map.utils.CommonUtil.capitalizeWord;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/2/16 18:14
 */
public class PPOldIndex {
    private static String[] randomRegion = {"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "a", "b", "c", "d", "e", "f"};

    private static final int CONFIDENCE = 95; // 老母库置信度



    public static MQSchema processPPOldIndex(com.shopee.map.standardization.InputMessage inputMessage, PPHbase hbase) {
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
                String ppID = GenerateID.generateIndexId(inputMessage.region);
                // 生成新 ppid
                traceMsg.pp_id = ppID;
                traceMsg.addEvent(inputMessage.getMessageType(), "odsID:" + inputMessage.getOds_id() + " gen new ppid:" + ppID);
                // pp 数据处理
                PPSchema newPP = dealOldIndexPP(inputMessage, traceMsg);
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
            } else {

                traceMsg.addEvent(inputMessage.getMessageType(), "odsID:" + inputMessage.getOds_id());

                // 查询 ods pp 关系库
                // ODSPPMappingSchema mapping = ppHbase.getODSPPMapping(inputMessage.ods_id);

                String ppID = "";
                if (StringUtils.isBlank(old_pp_id)) {
                    // 生成新 ppid
                    ppID = GenerateID.generateIndexId("ID");
                    traceMsg.addEvent("null_ppid_mapping_hbase", String.format("odsID:%s newPPID:%s", inputMessage.getOds_id(), ppID));

                } else {
                    ppID = old_pp_id;
                    traceMsg.addEvent("exist_ppid_mapping_hbase", "odsID:" + inputMessage.getOds_id() + " ppid: " + ppID);
                }

                // pp 数据处理
                PPSchema newPP = dealOldIndexPP(inputMessage, traceMsg);
                if (newPP == null)
                    return null;

                // hbase数据
                PPSchema oldPP = PPHbase.getPP(old_pp_id, inputMessage.region, traceMsg);

                traceMsg.addEvent("old_pp_data", String.format("%s", GsonUtil.BeanToJson(oldPP)));
                traceMsg.addEvent("new_pp_data", String.format("%s", GsonUtil.BeanToJson(newPP)));

                String message_type;
                // 判断pp数据关键字段是否变化
                if (oldPP.getFormattedAddress("id").equals(newPP.getFormattedAddress("id"))) {
                    message_type = AccessUtil.UpdateNoAggregate;
                    traceMsg.addEvent("no_change_key_field", "");
                } else {
                    traceMsg.addEvent("change_key_field", "");
                    message_type = AccessUtil.UpdateAggregate;
                }

                if (inputMessage.messageType.equals(AccessUtil.Refresh))
                    message_type = AccessUtil.Refresh;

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

                // 写 habase
                PPHbase.putPP(ppID, newPP, inputMessage.region, traceMsg);

                traceMsg.addEvent("write_pp_hbase", String.format("rowkey:%s", ppID));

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

    public static PPSchema dealOldIndexPP(InputMessage inputMessage, TraceMsg traceMsg) {
        // 根据 raw_id 读取 hbase
        String value = PPHbase.getOds(inputMessage.ods_id, inputMessage.region, traceMsg);
        ODSContent odsContent = GsonUtil.GsonToBean(value, ODSContent.class);

        // 解析 user schema
        ODSOldIndexSchema userOds = new Gson().fromJson(odsContent.getOriginContent(), ODSOldIndexSchema.class);

        String message_content;
        String message_type;

        PPSchema pp = new PPSchema();
        pp.set_deleted(userOds.is_deleted());
        pp.setPlace_type(userOds.getPlace_type());
        pp.setExtra_info(userOds.getExtra_info());

        // common_info
        InfoSchema.CommonInfo commonInfo = new InfoSchema.CommonInfo();
        if (null != userOds.getCommon_info()) {
            commonInfo.setSource_name(AccessUtil.OldMaterDB);
            commonInfo.setSource_version(userOds.getCommon_info().getSource_version());
            commonInfo.setConfidence(CommonUtil.getLocationConfidence(AccessUtil.OldMaterDB,null,null,null));
            commonInfo.setCopyright(userOds.getCommon_info().isCopyright());
        }
        pp.setCommon_info(commonInfo);
        message_content = GsonUtil.BeanToJson(pp);
        message_type = "after_set_commonInfo";
        traceMsg.addEvent(message_type, message_content);

        // poi_info
        InfoSchema.PoiInfo poiInfo = new InfoSchema.PoiInfo();
        if (null != userOds.getPoi_info()) {
            if (null != userOds.getPoi_info().getName_info()) {
                InfoSchema.PoiInfo.NameInfo nameInfo = new InfoSchema.PoiInfo.NameInfo();

                Map<String, String> nameMap = new HashMap<>();
                userOds.getPoi_info().getName_info().getName().forEach((key, value1) -> {
                    nameMap.put(key, value1.getValue());
                });
                nameInfo.setName(nameMap);

                Set<InfoSchema.PoiInfo.NameInfo.Value> aliasName = new HashSet<>();
                userOds.getPoi_info().getName_info().getAlias_name().forEach(alias -> {
                    InfoSchema.PoiInfo.NameInfo.Value value1 = new InfoSchema.PoiInfo.NameInfo.Value();
                    value1.setValue(alias.getValue());
                    value1.setLang_code(alias.getLang_code());
                    aliasName.add(value1);
                });

                nameInfo.setAlias_name(aliasName);
                poiInfo.setName_info(nameInfo);
            }
            if (null != userOds.getPoi_info().getCategory()) {
                InfoSchema.PoiInfo.Category category = new InfoSchema.PoiInfo.Category();
                category.setCode("id");
                category.setValue(userOds.getPoi_info().getCategory().getValue());
                poiInfo.setCategory(category);
            }

        }
        pp.setPoi_info(poiInfo);
        message_content = GsonUtil.BeanToJson(pp);
        message_type = "after_set_poiInfo";
        traceMsg.addEvent(message_type, message_content);

        // address_info
        InfoSchema.AddressInfo addressInfo = new InfoSchema.AddressInfo();
        if (null != userOds.getAddress_info()) {
            // formatted_address
            Map<String, String> formatted_address = new HashMap<>();
            userOds.getAddress_info().getFormatted_address().forEach((key, value1) -> {
                formatted_address.put(key, value1.getValue());
            });
            addressInfo.setFormatted_address(formatted_address);

            // partial_formatted_address
            Map<String, String> partialFormattedAddress = new HashMap<>();
            userOds.getAddress_info().getPartial_formatted_address().forEach((key, value1) -> {
                partialFormattedAddress.put(key, value1.getValue());
            });
            addressInfo.setPartial_formatted_address(partialFormattedAddress);

            // alias_formatted_address
            Set<InfoSchema.AddressInfo.Value> aliasFormattedAddress = new HashSet<>();
            userOds.getAddress_info().getAlias_formatted_address().forEach(alias -> {
                InfoSchema.AddressInfo.Value value1 = new InfoSchema.AddressInfo.Value();
                value1.setLang_code(alias.getLang_code());
                value1.setValue(alias.getValue());
                aliasFormattedAddress.add(value1);
            });
            addressInfo.setAlias_formatted_address(aliasFormattedAddress);

            // address_component
            InfoSchema.AddressInfo.AddressComponent addressComponent = new InfoSchema.AddressInfo.AddressComponent();
            if (null != userOds.getAddress_info().getAddress_component()) {
                // area_info
                Map<String, Map<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>> areaInfo = new HashMap<>();
                String rw,rt,block,jalan_name,jalan_number,gang_name,gang_number = "";
                try {
                    rw = userOds.getAddress_info().getAddress_component().getArea_info().get("area_1").get("id").getValue();
                }catch (Exception e){
                    rw = "";
                }
                try {
                    rt = userOds.getAddress_info().getAddress_component().getArea_info().get("area_2").get("id").getValue();
                }catch (Exception e){
                    rt = "";
                }
                try {
                    block = userOds.getAddress_info().getAddress_component().getArea_info().get("area_3").get("id").getValue();
                }catch (Exception e){
                    block = "";
                }
                try {
                    jalan_name = userOds.getAddress_info().getAddress_component().getStreet_info().get("street_1").get("id").getValue();
                }catch (Exception e){
                    jalan_name = "";
                }
                try {
                    jalan_number = userOds.getAddress_info().getAddress_component().getStreet_info().get("street_1").get("id").getStreet_number();
                }catch (Exception e){
                    jalan_number = "";
                }
                try {
                    gang_name = userOds.getAddress_info().getAddress_component().getStreet_info().get("street_2").get("id").getValue();
                }catch (Exception e){
                    gang_name = "";
                }
                try {
                    gang_number = userOds.getAddress_info().getAddress_component().getStreet_info().get("street_2").get("id").getStreet_number();
                }catch (Exception e){
                    gang_number = "";
                }

                String finalRw = rw;
                addressComponent.getArea_info().put("area_1",
                        new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                            put("id", new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                                    finalRw, "id", "rw"
                            ));
                        }});
                String finalRt = rt;
                addressComponent.getArea_info().put("area_2",
                        new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                            put("id", new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                                    finalRt, "id", "rt"
                            ));
                        }});
                String finalBlock = block;
                addressComponent.getArea_info().put("area_3",
                        new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                            put("id", new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                                    finalBlock, "id", "block"
                            ));
                        }});
                String finalJalan_name = jalan_name;
                String finalJalan_number = jalan_number;
                addressComponent.getStreet_info().put("street_1",
                        new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                            put("id", new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                                    finalJalan_name,
                                    "id",
                                    finalJalan_number,
                                    "jalan"
                            ));
                        }});
                String finalGang_name = gang_name;
                String finalGang_number = gang_number;
                addressComponent.getStreet_info().put("street_2",
                        new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                            put("id", new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                                    finalGang_name,
                                    "id",
                                    finalGang_number,
                                    "gang"
                            ));
                        }});

                // floor_number
                if (null != userOds.getAddress_info().getAddress_component().getFloor_number()) {
                    addressComponent.setFloor_number(userOds.getAddress_info().getAddress_component().getFloor_number().getValue());
                }

                //house_number
                if (null != userOds.getAddress_info().getAddress_component().getHouse_number()) {
                    addressComponent.setHouse_number(userOds.getAddress_info().getAddress_component().getHouse_number().getValue());
                }

                // room_numbder
                if (null != userOds.getAddress_info().getAddress_component().getRoom_number()) {
                    addressComponent.setRoom_number(userOds.getAddress_info().getAddress_component().getRoom_number().getValue());
                }

                // build_number
                if (null != userOds.getAddress_info().getAddress_component().getBuilding_number()) {
                    addressComponent.setBuilding_number(userOds.getAddress_info().getAddress_component().getBuilding_number().getValue());
                }

                // others
                if (null != userOds.getAddress_info().getAddress_component().getOthers()) {
                    Map<String, String> others = new HashMap<>();
                    userOds.getAddress_info().getAddress_component().getOthers().forEach((key, value1) -> {
                        others.put(key, value1.getValue());
                    });
                    addressComponent.setOthers(others);
                }
            }
            addressInfo.setAddress_component(addressComponent);

            // raw_address
            Set<InfoSchema.AddressInfo.Value> rawAddress = new HashSet<>();
            userOds.getAddress_info().getRaw_address().forEach(alias -> {
                InfoSchema.AddressInfo.Value value1 = new InfoSchema.AddressInfo.Value();
                value1.setValue(alias.getValue());
                value1.setLang_code(alias.getLang_code());
                rawAddress.add(value1);
            });
            addressInfo.setRaw_address(rawAddress);
        }
        pp.setAddress_info(addressInfo);
        message_content = GsonUtil.BeanToJson(pp);
        message_type = "after_set_addressInfo";
        traceMsg.addEvent(message_type, message_content);

        // admin_info
        InfoSchema.AdminInfo adminInfo = new InfoSchema.AdminInfo();
        if (null != userOds.getAdmin_info()) {
            // zipcode
            List<String> zipcode = new ArrayList<>();
            if (null != userOds.getAdmin_info().getZipcode()) {
                zipcode.add(userOds.getAdmin_info().getZipcode().getValue());
            }
            adminInfo.setZipcode(zipcode);

            // admin_division
            InfoSchema.AdminInfo.AdminDivision adminDivision = new InfoSchema.AdminInfo.AdminDivision();
            if (null != userOds.getAdmin_info().getAdmin_division()) {
                adminDivision.setRegion(Region.ID);
                if (null != userOds.getAdmin_info().getAdmin_division().getAdmin_division_1()) {
                    InfoSchema.AdminInfo.AdminDivision.Value admin1 = new InfoSchema.AdminInfo.AdminDivision.Value();
                    admin1.setValue(userOds.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue());
                    adminDivision.setAdmin_division_1(admin1);
                }
                if (null != userOds.getAdmin_info().getAdmin_division().getAdmin_division_2()) {
                    InfoSchema.AdminInfo.AdminDivision.Value admin2 = new InfoSchema.AdminInfo.AdminDivision.Value();
                    admin2.setValue(userOds.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue());
                    adminDivision.setAdmin_division_2(admin2);
                }
                if (null != userOds.getAdmin_info().getAdmin_division().getAdmin_division_3()) {
                    InfoSchema.AdminInfo.AdminDivision.Value admin3 = new InfoSchema.AdminInfo.AdminDivision.Value();
                    admin3.setValue(userOds.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue());
                    adminDivision.setAdmin_division_3(admin3);
                }
                if (null != userOds.getAdmin_info().getAdmin_division().getAdmin_division_4()) {
                    InfoSchema.AdminInfo.AdminDivision.Value admin4 = new InfoSchema.AdminInfo.AdminDivision.Value();
                    admin4.setValue(userOds.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue());
                    adminDivision.setAdmin_division_4(admin4);
                }
                if (null != userOds.getAdmin_info().getAdmin_division().getAdmin_division_5()) {
                    InfoSchema.AdminInfo.AdminDivision.Value admin5 = new InfoSchema.AdminInfo.AdminDivision.Value();
                    admin5.setValue(userOds.getAdmin_info().getAdmin_division().getAdmin_division_5().getValue());
                    adminDivision.setAdmin_division_5(admin5);
                }
                if (null != userOds.getAdmin_info().getAdmin_division().getAdmin_division_6()) {
                    InfoSchema.AdminInfo.AdminDivision.Value admin6 = new InfoSchema.AdminInfo.AdminDivision.Value();
                    admin6.setValue(userOds.getAdmin_info().getAdmin_division().getAdmin_division_6().getValue());
                    adminDivision.setAdmin_division_6(admin6);
                }
                if (null != userOds.getAdmin_info().getAdmin_division().getAdmin_division_7()) {
                    InfoSchema.AdminInfo.AdminDivision.Value admin7 = new InfoSchema.AdminInfo.AdminDivision.Value();
                    admin7.setValue(userOds.getAdmin_info().getAdmin_division().getAdmin_division_7().getValue());
                    adminDivision.setAdmin_division_7(admin7);
                }
                if (null != userOds.getAdmin_info().getAdmin_division().getAdmin_division_8()) {
                    InfoSchema.AdminInfo.AdminDivision.Value admin8 = new InfoSchema.AdminInfo.AdminDivision.Value();
                    admin8.setValue(userOds.getAdmin_info().getAdmin_division().getAdmin_division_8().getValue());
                    adminDivision.setAdmin_division_8(admin8);
                }
            }
            adminInfo.setAdmin_division(adminDivision);
        }
        pp.setAdmin_info(adminInfo);
        message_content = GsonUtil.BeanToJson(pp);
        message_type = "after_set_adminInfo";
        traceMsg.addEvent(message_type, message_content);

        // location_info
        InfoSchema.LocationInfo locationInfo = new InfoSchema.LocationInfo();
        if (null != userOds.getLocation_info()) {
            InfoSchema.LocationInfo.Center center = new InfoSchema.LocationInfo.Center();
            center.setLat(userOds.getLocation_info().getCenter().getLatitude());
            center.setLon(userOds.getLocation_info().getCenter().getLongitude());
            center.setConfidence(CONFIDENCE);
            locationInfo.setCenter(center);

            locationInfo.setGeometry(userOds.getLocation_info().getGeometry().getValue());
        }
        pp.setLocation_info(locationInfo);
        message_content = GsonUtil.BeanToJson(pp);
        message_type = "ppschema_finish";
        traceMsg.addEvent(message_type, message_content);

        return pp;

    }


}
