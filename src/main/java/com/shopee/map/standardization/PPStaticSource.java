package com.shopee.map.standardization;

import com.google.common.base.Charsets;
import com.google.common.hash.Hashing;
import com.google.gson.Gson;
import com.shopee.map.access.DebugInfo;
import com.shopee.map.access.ODSContent;
import com.shopee.map.access.ODSHbase;
import com.shopee.map.filter.Filter;
import com.shopee.map.filter.filterUtils;
import com.shopee.map.schema.*;
import com.shopee.map.utils.*;
import org.apache.commons.lang3.StringUtils;
import org.hashids.Hashids;

import java.io.IOException;
import java.security.SecureRandom;
import java.util.*;

import static com.shopee.map.filter.filterUtils.isNotNull;
import static com.shopee.map.filter.filterUtils.sources;
import static com.shopee.map.standardization.PPGoogle.nerKeys;
import static com.shopee.map.utils.CommonUtil.capitalizeWord;

/**
 * @Description 标准层静态数据源处理类
 * @Author wei.hehw
 * @Date 2022/11/17 11:47
 */
public class PPStaticSource {


    private static String generateRowkey(String rawID) {
        String md5 = Hashing.md5().hashString(rawID, Charsets.UTF_8).toString().substring(0,5);
        String rowKey = md5 + "_" + rawID;
        return rowKey;
    }
    public static MQSchema process(InputMessage inputMessage,PPHbase hbase) throws Exception{
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.trace_id = inputMessage.getDebugInfo().getTrace_id();
        traceMsg.version = inputMessage.getDebugInfo().getVersion();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.message_type = inputMessage.getMessageType();
        traceMsg.ods_id = inputMessage.getOds_id();
        try {
            String ppID = getppID(inputMessage, traceMsg);
            traceMsg.pp_id = ppID;
            traceMsg.addEvent("get_ppid", String.format("ppid:%s", ppID));

            // 2.ner切词

            // 3.rgc、sa处理 后进行字段映射

            PPSchema ppSchema = parseSchema(inputMessage, traceMsg, ppID);
            if (null == ppSchema) {
                traceMsg.addEvent("parseSchema_fail", String.format("ppid:%s", ppID));
                return null;
            }
            traceMsg.addEvent("after_parseSchema", String.format("pp:%s", GsonUtil.BeanToJson(ppSchema)));

            // 4.存入标准库pp数据库
            saveStandardPP(inputMessage, ppSchema, traceMsg);

            // 准入过滤
            if (!Filter.filter(ppSchema,traceMsg)) {
                traceMsg.has_error = true;
                traceMsg.addErrorCode("filter_data_fail");
                traceMsg.addEvent("filter_data_fail", String.format("health_check:%s, pp:%s", ppSchema.getDebug_info().getHealth_check(), GsonUtil.BeanToJson(ppSchema)));
                return null;
            }

            // 写入hbase库
            PPHbase.putPP(ppSchema.getPp_id(), ppSchema, inputMessage.region, traceMsg);


            traceMsg.addEvent( "ppstatic_final", GsonUtil.BeanToJson(ppSchema));

            // 5.发送总控消息队列
            return transMQSchema(ppSchema, inputMessage);
        } catch (Exception e) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("catch_error");
            traceMsg.addEvent("catch_error", CommonUtil.getStackTrace(e));
            return null;
        } finally {
            traceMsg.writeEvents();
        }


    }

    /**
     * @param inputMessage
     * @return void
     * @Author wei.hehw
     * @Description 存入标准的PP数据库，不同类型存入规则不同
     * @Date 2022/11/22 17:02
     **/
    private static String saveStandardPP(InputMessage inputMessage, PPSchema pp, TraceMsg traceMsg) throws IOException {
        String rowKey = pp.getPp_id();
        String message_type = inputMessage.getMessageType();
        // 类型为update
        if (inputMessage.messageType.equals(AccessUtil.Update)) {
            // hbase数据
            PPSchema oldPP = PPHbase.getPP(rowKey, inputMessage.region, traceMsg);
            // 判断pp数据关键字段是否变化
            if (oldPP.getFormattedAddress("id").equals(pp.getFormattedAddress("id"))) {
                message_type = AccessUtil.UpdateNoAggregate;
            } else {
                message_type = AccessUtil.UpdateAggregate;
            }
            // pp关键字段发生变化，message_type = update_aggregate，创建时间保持不变
            pp.getDebug_info().setCtime(oldPP.getDebug_info().getCtime());
            pp.getDebug_info().setMtime(System.currentTimeMillis()/1000);

            // 设置message_type
            // 设置修改时间
        } else {
            // 类型不为update，message_type不变
            pp.getDebug_info().setCtime(System.currentTimeMillis() / 1000);
            pp.getDebug_info().setMtime(System.currentTimeMillis() / 1000);
            // TODO: 2022/11/23 确认下 是否需要
            // 类型不为update，则直接存入标准库pp数据库
        }
        pp.getDebug_info().setMessage_type(message_type);
        return rowKey;
    }

    /**
     * @param inputMessage
     * @return String
     * @Author wei.hehw
     * @Description 根据poi不同类型，获取ppId
     * @Date 2022/11/17 14:52
     **/
    private static String getppID(com.shopee.map.standardization.InputMessage inputMessage, TraceMsg traceMsg) throws Exception {
        String ppID = null;
        //判断类型
        String old_pp_id = PPHbase.getODSPPMapping(inputMessage.ods_id, inputMessage.region, traceMsg);

        if (StringUtils.isBlank(old_pp_id)) {
            ppID = GenerateID.generateIndexId("ID");
        } else {
            // String old_pp_id = ppHbase.getODSPPMapping(inputMessage.ods_id).getPPID();
            ppID = old_pp_id;
        }
        PPHbase.putODSPPMapping(inputMessage.ods_id, ppID, inputMessage.region, traceMsg);
        return ppID;
    }

    /**
     * @param
     * @return 返回生成的ppid
     * @Author wei.hehw
     * @Description 生成ppid；并记录到ods pp关系库
     * @Date 2022/11/17 14:29
     **/
    private static String createppID(com.shopee.map.standardization.InputMessage inputMessage, TraceMsg traceMsg) {
        //1. 生成ppid
        //SnowFlakeGenerateIdWorker snowFlakeGenerateIdWorker = new SnowFlakeGenerateIdWorker(0L, 0L);
        //String ppID = snowFlakeGenerateIdWorker.generateNextId();
        String ppID = GenerateID.generateIndexId("ID");

        //2. 记录到ods pp关系库
        try {
            PPHbase.putODSPPMapping(inputMessage.ods_id, ppID, inputMessage.region, traceMsg);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return ppID;
    }

    /**
     * @param inputMessage
     * @param
     * @return PPSchema
     * @Author wei.hehw
     * @Description 根据rowKey获取数据后 进行rgc、sa处理 并映射
     * @Date 2022/11/17 15:45
     **/
    private static PPSchema parseSchema(InputMessage inputMessage, TraceMsg traceMsg, String ppID) throws Exception {
        // 1.获取rowkey
        String rowkey = generateRowkey(inputMessage.ods_id);

        traceMsg.addEvent("odsRowkey", String.format("odsRowkey:%s", rowkey));

        // 2.根据raw_id读取hbase
        String value = PPHbase.getOds(inputMessage.ods_id, inputMessage.region, traceMsg);
        ODSContent odsContent = GsonUtil.GsonToBean(value,ODSContent.class);

        traceMsg.addEvent("getOds", String.format("odsContent:%s", odsContent));

        // 3.解析schema
            /*
            ODSSourceEnum sourceEnum = ODSSourceEnum.getEnum(inputMessage.source);
            if (null != sourceEnum) {
                return parse(odsContent, sourceEnum.getAClass());
            }
             */
        if (inputMessage.source.equals(AccessUtil.TomTom)) {

            return parse(odsContent, traceMsg, ODSTomTomSchema.class, ppID);
        }
        if (inputMessage.source.equals(AccessUtil.Here)) {

            return parse(odsContent, traceMsg, ODSHereSchema.class, ppID);
        }
        if (inputMessage.source.equals(AccessUtil.DataMining)) {

            return parse(odsContent, traceMsg, ODSDataMiningSchema.ODSDataMining.class, ppID);
        }

        return null;
    }

    /**
     * @param odsContent
     * @param tClass
     * @return PPSchema
     * @Author wei.hehw
     * @Description 根据不同数据源，解析不同的源schema
     * @Date 2022/11/18 00:42
     **/
    private static <T extends ODSAbstractSource> PPSchema parse(ODSContent odsContent, TraceMsg traceMsg, Class<T> tClass, String ppID) throws Exception {
        T t = new Gson().fromJson(odsContent.getOriginContent(), tClass);
        t.initTraceMsg(TraceMsg.newStandardizationTraceMsg(), GsonUtil.BeanToJson(odsContent));
        // 获取rgc相关信息
        List<InfoSchema.AdminInfo.AdminDivision.Value> rgcList = buildRgc(t.getLon(), t.getLat(), traceMsg);

        // 获取sa的参数
        Map<String, String> saParam = t.buildStandardParam();
        String message_content = GsonUtil.BeanToJson(saParam);
        String message_type = "ppstatic_sa_before";
        traceMsg.addEvent(message_type, message_content);

        // Sa的方法获取返回
        Map<String, String> standardAddress = new HashMap<>();
        if (!saParam.isEmpty()) {
            standardAddress = StandardizationAddress.get_standard_address(saParam);
        }
        message_content = GsonUtil.BeanToJson(standardAddress);
        message_type = "ppstatic_sa_after";
        traceMsg.addEvent(message_type, message_content);


        // 字段映射
        // 1、 处理私有的
        PPSchema ppSchema = t.transPP();
        message_content = GsonUtil.BeanToJson(ppSchema);
        message_type = "ppstatic_trans_default_after";
        traceMsg.addEvent(message_type, message_content);
        // 2、 处理rgc
        ppHandleRgc(ppSchema, rgcList);
        message_content = GsonUtil.BeanToJson(ppSchema);
        message_type = "ppstatic_trans_rgc_after";
        traceMsg.addEvent(message_type, message_content);
        // 3、 处理sa
        ppHandleSa(ppSchema, standardAddress);
        message_content = GsonUtil.BeanToJson(ppSchema);
        message_type = "ppstatic_trans_sa_after";
        traceMsg.addEvent(message_type, message_content);
        // 4、处理公共 poi_info
        setPOIInfo(ppSchema, t);
        message_content = GsonUtil.BeanToJson(ppSchema);
        message_type = "ppstatic_trans_poi_after";
        traceMsg.addEvent(message_type, message_content);
        // 5、 处理公共 debug_info \ place_type
        setOtherInfo(ppSchema, t, traceMsg);
        // 6、设置region 默认为ID
        ppSchema.getAdmin_info().getAdmin_division().setRegion("ID");
        // 7、设置PPID
        ppSchema.setPp_id(ppID);
        message_content = GsonUtil.BeanToJson(ppSchema);
        message_type = "ppstatic_trans_other_after";
        traceMsg.addEvent(message_type, message_content);

        return ppSchema;
    }

    private static List<InfoSchema.AdminInfo.AdminDivision.Value> buildRgc(Double lon, Double lat, TraceMsg traceMsg) throws Exception {
        if (null == lon || null == lat) {
            return Collections.emptyList();
        }
        RgcUtil.RgcInput rgcInput = new RgcUtil.RgcInput();
        rgcInput.setCountry("ID");
        rgcInput.setLang("en");
        rgcInput.setDivision_level(3);
        rgcInput.setRequest_type(1);
        rgcInput.setUse_case("be.map.rgc_admin");
        rgcInput.setLon(lon);
        rgcInput.setLat(lat);
        traceMsg.message_content = GsonUtil.BeanToJson(rgcInput);
        traceMsg.message_type = "ppstatic_rgc_before";
        traceMsg.write();

        RgcUtil.RgcOutPut rgcOutPut = RgcUtil.Rgc(rgcInput);
        traceMsg.message_content = GsonUtil.BeanToJson(rgcOutPut);
        traceMsg.message_type = "ppstatic_rgc_after";
        traceMsg.write();
        List<InfoSchema.AdminInfo.AdminDivision.Value> list = new ArrayList<>();
        list.add(new InfoSchema.AdminInfo.AdminDivision.Value(capitalizeWord(rgcOutPut.getDivision_info_list().get(1).division_name)));
        list.add(new InfoSchema.AdminInfo.AdminDivision.Value(capitalizeWord(rgcOutPut.getDivision_info_list().get(2).division_name)));
        list.add(new InfoSchema.AdminInfo.AdminDivision.Value(capitalizeWord(rgcOutPut.getDivision_info_list().get(3).division_name)));
        traceMsg.message_content = GsonUtil.BeanToJson(list);
        traceMsg.message_type = "ppstatic_rgc_result";
        traceMsg.write();
        return list;
    }

    private static void ppHandleRgc(PPSchema pp, List<InfoSchema.AdminInfo.AdminDivision.Value> rgcList) {
        if (rgcList.isEmpty()) {
            return;
        }
        pp.getAdmin_info().getAdmin_division().setAdmin_division_1(rgcList.get(0));
        pp.getAdmin_info().getAdmin_division().setAdmin_division_2(rgcList.get(1));
        pp.getAdmin_info().getAdmin_division().setAdmin_division_3(rgcList.get(2));
    }

    private static void ppHandleSa(PPSchema pp, Map<String, String> final_standardization_address) {
        if (final_standardization_address.isEmpty()) {
            return;
        }
        //填充 admin
        pp.getAdmin_info().setZipcode(Collections.singletonList(final_standardization_address.getOrDefault("zipcode", "")));
        pp.getAdmin_info().getAdmin_division().setAdmin_division_4(new InfoSchema.AdminInfo.AdminDivision.Value(capitalizeWord(final_standardization_address.getOrDefault("admin_division_4", ""))));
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
        pp.getAddress_info().getFormatted_address().put("id", final_standardization_address.getOrDefault("formatted_address", ""));
        pp.getAddress_info().getPartial_formatted_address().put("id", final_standardization_address.getOrDefault("partial_formatted_address", ""));
        pp.getAddress_info().getAddress_component().setHouse_number(final_standardization_address.getOrDefault("house_number", ""));

        final_standardization_address.entrySet().stream().filter(o -> !nerKeys.contains(o.getKey())).forEach(o -> pp.getAddress_info().getAddress_component().getOthers().put(o.getKey(), o.getValue()));
    }

    private static <T extends ODSAbstractSource> void setOtherInfo(PPSchema pp, T t, TraceMsg traceMsg) {
        // 1. debuginfo
        InfoSchema.DebugInfo debugInfo = pp.getDebug_info();
        // trace_id
        List<String> trace_id_list = new LinkedList<>();
        trace_id_list.add(traceMsg.trace_id);
        debugInfo.setTrace_id(trace_id_list);
        debugInfo.setVersion(traceMsg.version);

        // health_check
        // message_type
        pp.setDebug_info(debugInfo);

        // 2. place type
        if (!(t instanceof ODSDataMiningSchema.ODSDataMining)) {
            pp.setPlace_type(isNotNull(t.getPlaceName()) ? 0 : 1);
        }

    }

    /**
     * 将ppschema 转为mqschema
     *
     * @param ppSchema ppSchema pp结构
     * @return MQSchema mq 结构
     * @Author wei.hehw
     * @Description
     * @Date 2022/11/23 20:52
     **/
    public static MQSchema transMQSchema(PPSchema ppSchema, InputMessage inputMessage) {
        MQSchema mqSchema = new MQSchema();
        //设置producer
        mqSchema.setProducer(Producer.STANDARD);
        //设置messageType
        mqSchema.setMessage_type(ppSchema.getDebug_info().getMessage_type());
        //设置ppid
        mqSchema.setPp_id(ppSchema.getPp_id());
        //发送时间 秒
        mqSchema.setSend_time(System.currentTimeMillis() / 1000);
        //设置trace_id
        mqSchema.setDebug_info(new DebugSchema(inputMessage.getDebugInfo().getTrace_id(), inputMessage.getDebugInfo().getVersion()));
        //设置结构体
        mqSchema.setRegion(inputMessage.region);

        StandardSchema schema = new StandardSchema();
        schema.setSource(ppSchema.getCommon_info().getSource_name());
        schema.setMessage_type(ppSchema.getDebug_info().getMessage_type());
        schema.setPp_id(ppSchema.getPp_id());

        mqSchema.setStandard_info(schema);
        // 设置优先级
        return mqSchema;
    }

    public static <T extends ODSAbstractSource> void setPOIInfo(PPSchema pp, T t) {
        if (t instanceof ODSDataMiningSchema.ODSDataMining) {
            return;
        }
        InfoSchema.PoiInfo.NameInfo poiNameInfo = new InfoSchema.PoiInfo.NameInfo();
        InfoSchema.PoiInfo.Category poiCategory = new InfoSchema.PoiInfo.Category();

        if (isNotNull(t.getPlaceName())) {
            // name
            Map<String, String> poiNameMap = new HashMap<>();
            poiNameMap.put("id", capitalizeWord(t.getPlaceName()));
            poiNameInfo.setName(poiNameMap);

        }
        // category
        List<String> cList = getPOICategory(t.getPlaceName());
        poiCategory.setCode(cList.get(0));
        poiCategory.setValue(cList.get(1));

        InfoSchema.PoiInfo poiInfo = new InfoSchema.PoiInfo(poiNameInfo, poiCategory);
        pp.setPoi_info(poiInfo);
    }

    public static List<String> getPOICategory(String poiName) {
        if (isNotNull(poiName)) {
            poiName = poiName.toLowerCase();
        } else {
            poiName = "";
        }
        poiName = poiName.replace(",", "");

        List<String> codeList = new ArrayList<>();
        List<POICategoryMapping.NormalEntry> keyMap = POICategoryMapping.POICategoryMappingNew();

        String categoryKeyWord = "";
        for (POICategoryMapping.NormalEntry entryL1 : keyMap) {
            for (POICategoryMapping.NormalEntry entryL2 : entryL1.getDetails()) {
                for (POICategoryMapping.NormalEntry entryL3 : entryL2.getDetails()) {
                    boolean flag4 = false;
                    for (POICategoryMapping.NormalEntry entryL4 : entryL3.getDetails()) {
                        for (String keyWord : entryL4.getKeywords()) {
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
        boolean f3 = wordString.contains(" " + keyWord + " ");


        return f0 || f1 || f2 || f3;
    }
}

