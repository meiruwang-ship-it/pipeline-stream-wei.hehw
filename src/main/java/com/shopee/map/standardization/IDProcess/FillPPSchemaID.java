package com.shopee.map.standardization.IDProcess;

import com.shopee.map.filter.filterUtils;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.standardization.PoiFilterUtil;
import com.shopee.map.standardization.UnivasalOperator.GenerateFmt;
import com.shopee.map.utils.*;
import org.apache.calcite.adapter.jdbc.JdbcSchema;
import org.apache.commons.lang3.StringUtils;
import org.apache.directory.api.util.Strings;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;
import org.apache.kafka.common.protocol.types.Field.Str;
import org.junit.Test;

import java.util.*;
import java.util.stream.Collectors;

import static com.shopee.map.standardization.PPGoogle.nerKeys;
import static com.shopee.map.utils.AccessUtil.*;
import static com.shopee.map.utils.CommonUtil.capitalizeWord;
import static com.shopee.map.utils.CommonUtil.deepCopy;

public class FillPPSchemaID extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, PPSchema, TraceMsg>> {

    private static final String lang_code = "id";
    private static final String country = "ID";
    private boolean use_parsing_tool = true;
    public static final String id_area_1_tag = "rw";
    public static final String id_area_2_tag = "rt";
    public static final String id_area_3_tag = "block";
    public static final String id_street_1_tag = "jalan";
    public static final String id_street_2_tag = "gang";
    public static final Map<String, Integer> id_confidence = new HashMap<String, Integer>() {{
        put(PoiPlatform, 99);
        put(Google, 65);
        put(GoogleCrawler,65);
        put(GrabCrawler,65);
        put(Here, 18);
        // ID here源置信度为18
        // put(User, 18); // 注意：ID user源数据存在多个confidence
        put(SpxDriver,17);
        put(Foody,15);
        put(FoodyAggregate, 62);
        put(FoodyNoAggregate, 61);
        put(Interpolation,12);
        put(UserUnsaved,10);
        put(ParentPOI,13);
        put(Stat, 0);
        put(Risk,0);
        put(Risk_Seller,0);
        put(ParentChild,78);
        put(Waze,65);
    }};


    public FillPPSchemaID(boolean use_parsing_tool){
        this.use_parsing_tool = use_parsing_tool;
    }
    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, PPSchema, TraceMsg>> collector) throws Exception {

        String source = input.f0.getSource();
        PPSchema result = null;
        if (Google.equals(source) || GoogleCrawler.equals(source)) {
            result = processGoogle(input.f1, input.f2);
        } else if (User.equals(source)) {
            result = processUser(input.f1, input.f2);
        } else if (TomTom.equals(source)) {
            result = processTomtom(input.f1, input.f2);
        } else if (Here.equals(source)) {
            result = processHere(input.f1, input.f2);
        } else if (DataMining.equals(source)) {
            result = processDataMining(input.f1, input.f2);
        } else if (SpxDriver.equals(source)) {
            result = processSPX(input.f1, input.f2);
        } else if (Interpolation.equals(source)){
            result = processInterpolation(input.f1,input.f2);
        } else if (Foody.equals(source)){
            result = processFoody(input.f1,input.f2);
        } else if (ParentPOI.equals(source)){
            result = processParentPoi(input.f1,input.f2);
        } else if (Stat.equals(source)) {
            result = processStat(input.f1,input.f2);
        } else if (GrabCrawler.equals(source)){
            result = processGrabCrawler(input.f1,input.f2);
        } else if (Risk.equals(source)) {
            result = processRisk(input.f1,input.f2);
        } else if (PoiPlatform.equals(source)) {
            result = processPoiPlatform(input.f0, input.f1,input.f2);
        } else if (Stvw.equals(source)) {
            result = processStvw(input.f0, input.f1, input.f2);
        } else if (Risk_Seller.equals(source)) {
            result = processRisk_Seller(input.f1,input.f2);
        } else if(ParentChild.equals(source)){
            result = processParentChild(input.f1,input.f2);
        } else if (Waze.equals(source)) {
            result = processWaze(input.f1,input.f2);
        }
        setCommonInfo(result, input.f0,input.f2,input.f1);

        // zipcode 标准化 https://confluence.shopee.io/pages/viewpage.action?pageId=2829612857
        // 从hbase读取zipcode数据
        FillPPSchemaID.updateZipcode(result, input.f0, input.f1, input.f2, lang_code);

        // !!!!!!!!!
        //这一定要放在最好一个步骤，在其后面添加更新fmt的步骤会导致运营平台的强制fmt功能失效
        Map<String, String> address_components = input.f1;
        TraceMsg traceMsg = input.f2;
        if (PoiPlatform.equals(source)){
            if (address_components.getOrDefault("use_address_as_fmt", "no").toLowerCase(Locale.ROOT).equals("yes")) {
                GenerateFmt.updatePpAddress(result, address_components, lang_code, traceMsg);
            }
        }

        // !! 调用poi_filter接口进行过滤, 这个可以放在运营平台强制使用用户fmt之后，以防止用户输入的fmt里面有敏感信息
        filterPoi(result, address_components, traceMsg);
        
        
        collector.collect(Tuple3.of(input.f0, result, input.f2));
    }
    private PPSchema processParentChild(Map<String, String> address_component, TraceMsg traceMsg) {
        String is_from_poi_platform = address_component.getOrDefault("is_from_poi_platform", "");
        if (is_from_poi_platform.equalsIgnoreCase("true")) {
            traceMsg.addEvent("parentwithchild_from_poi_platform", "true");
            PPSchema pp = processParentChildForPoiPlatform(address_component, traceMsg);
//            traceMsg.addEvent("pp_from_poi_platform_pc", GsonUtil.BeanToJson(pp));
            return pp;
        }
        traceMsg.addEvent("parentwithchild_normal", "true");
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);

        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.get("original_poi_name"));  // poi_name使用原始自带数据

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));


        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(StringUtils.isNotBlank(parsedField.get("admin_division_4"))?parsedField.get("admin_division_4"):address_component.getOrDefault("admin_division_4_filled",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.get("admin_division_5"));


        pp.getAdmin_info().getZipcode().add(parsedField.get("zipcode"));


        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});

        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        // 父子关系保留使用
        pp.getExtra_info().put("poiid",address_component.get("poiid"));
        pp.getExtra_info().put("cls_id", address_component.get("original_cls_id"));
        pp.getExtra_info().put("node_tp", address_component.get("original_node_tp"));
        pp.getExtra_info().put("data_tp", address_component.get("original_data_tp"));
        // 仅子节点带有child_name
        if (address_component.get("original_node_tp").equals("child")){
            pp.getExtra_info().put("child_name",address_component.get("original_child_name"));
        }

        return pp;
    }

    // 处理poi_platform过来的父子点数据
    private PPSchema processParentChildForPoiPlatform(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        String index_id = address_component.get("original_index_id");
        if (index_id == null || index_id.equals("")){
            traceMsg.addEvent("no_index_id", "there is no index id in address_component for poi_platform parentwithchild");
            return pp;
        }
        // 获取index_id 对应地址主元pp
        IndexSchema index = PPHbase.getIndex(index_id, "ID", traceMsg);
        if (index == null){
            traceMsg.addEvent("index_not_found", "index not found in hbase, index_id=" + index_id);
            return pp;
        }
        String master_address_pp_id = index.getExtra_info().getOrDefault("master_address_pp_id", "");
        if (master_address_pp_id.equals("")){
            traceMsg.addEvent("master_address_pp_id_not_found", "master_address_pp_id not found in index, index_id=" + index_id);
            return pp;
        }
        PPSchema master_address_pp = PPHbase.getPP(master_address_pp_id, "ID", traceMsg);
        if (master_address_pp == null){
            traceMsg.addEvent("master_address_pp_not_found", "master_address_pp not found in hbase, pp_id=" + master_address_pp_id);
            return pp;
        }

        pp = master_address_pp;
        pp.getCommon_info().setSource_name(ParentChild);


        // 父子关系保留使用
        pp.getExtra_info().put("poiid",address_component.get("poiid"));
        pp.getExtra_info().put("cls_id", address_component.get("original_cls_id"));
        pp.getExtra_info().put("node_tp", address_component.get("original_node_tp"));
        pp.getExtra_info().put("data_tp", address_component.get("original_data_tp"));
        pp.getExtra_info().put("pc_index_id", address_component.get("original_index_id"));
        // 仅子节点带有child_name
        if (address_component.get("original_node_tp").equals("child")){
            pp.getExtra_info().put("child_name",address_component.get("original_child_name"));
        }
        pp.getExtra_info().put("from_poi_platform", "task_id:" + traceMsg.trace_id);
        pp.getExtra_info().put("copy_from_pp_id", master_address_pp_id);


        return pp;
    }

    // 处理poi_platform过来的父子点数据
    public static PPSchema processParentChildForPoiPlatform2(String region, Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        String index_id = address_component.get("original_index_id");
        if (index_id == null || index_id.equals("")){
            traceMsg.addEvent("no_index_id", "there is no index id in address_component for poi_platform parentwithchild");
            return pp;
        }
        // 获取index_id 对应地址主元pp
        IndexSchema index = PPHbase.getIndex(index_id, region, traceMsg);
        if (index == null){
            traceMsg.addEvent("index_not_found", "index not found in hbase, index_id=" + index_id);
            return pp;
        }
        String master_address_pp_id = index.getExtra_info().getOrDefault("master_address_pp_id", "");
        if (master_address_pp_id.equals("")){
            traceMsg.addEvent("master_address_pp_id_not_found", "master_address_pp_id not found in index, index_id=" + index_id);
            return pp;
        }
        PPSchema master_address_pp = PPHbase.getPP(master_address_pp_id, region, traceMsg);
        if (master_address_pp == null){
            traceMsg.addEvent("master_address_pp_not_found", "master_address_pp not found in hbase, pp_id=" + master_address_pp_id);
            return pp;
        }

        pp = master_address_pp;
        pp.getCommon_info().setSource_name(ParentChild);


        // 父子关系保留使用
        pp.getExtra_info().put("poiid",address_component.get("poiid"));
        pp.getExtra_info().put("cls_id", address_component.get("original_cls_id"));
        pp.getExtra_info().put("node_tp", address_component.get("original_node_tp"));
        pp.getExtra_info().put("data_tp", address_component.get("original_data_tp"));
        pp.getExtra_info().put("pc_index_id", address_component.get("original_index_id"));
        // 仅子节点带有child_name
        if (address_component.get("original_node_tp").equals("child")){
            pp.getExtra_info().put("child_name",address_component.get("original_child_name"));
        }
        pp.getExtra_info().put("from_poi_platform", "task_id:" + traceMsg.trace_id);
        pp.getExtra_info().put("copy_from_pp_id", master_address_pp_id);


        return pp;
    }

    private PPSchema processRisk_Seller(Map<String, String> address_component, TraceMsg TraceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.getOrDefault("latitude","0.0")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.getOrDefault("longitude","0.0")));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods")); // 空
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods")); // 空
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods")); // 空
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(parsedField.get("admin_division_4")); // risk ad4直接使用切词结果
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.get("admin_division_5"));
        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));// 空

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        // 原始状态信息透传
        pp.getExtra_info().put("status",address_component.get("status"));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processRisk(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.getOrDefault("latitude","0.0")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.getOrDefault("longitude","0.0")));


        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(parsedField.get("admin_division_4")); // risk ad4直接使用切词结果
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.get("admin_division_5"));


        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        // 原始状态信息透传
        pp.getExtra_info().put("status",address_component.get("status"));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processParentPoi(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        pp.getPoi_info().getName_info().getName().put(lang_code, address_component.get("poi_name"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(address_component.get("admin_division_4"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(address_component.get("admin_division_5"));
        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            address_component.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("jalan_name", ""),
                            lang_code,
                            address_component.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            (address_component.getOrDefault("jalan_name", "") + " " + address_component.getOrDefault("jalan_number", "")).trim()
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            address_component.getOrDefault("gang_name", ""),
                            lang_code,
                            address_component.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            (address_component.getOrDefault("gang_name", "") + " " + address_component.getOrDefault("gang_number", "")).trim()
                    ));
                }});

        pp.getAddress_info().getAddress_component().setHouse_number(address_component.get("house_number"));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;

    }
    private PPSchema processGrabCrawler(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getExtra_info().put("polygon", address_component.getOrDefault("polygon", ""));


        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(StringUtils.isNotBlank(parsedField.get("admin_division_4"))?parsedField.get("admin_division_4"):address_component.getOrDefault("admin_division_4_filled",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.get("admin_division_5"));


        pp.getAdmin_info().getZipcode().add(parsedField.get("zipcode"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setHouse_number("");
        if(StringUtils.isNotBlank(parsedField.getOrDefault("house_number","")))
            pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        else {
            String ods_house_number = address_component.getOrDefault("house_number_ods","");
            String ods_house_number_lower = ods_house_number.toLowerCase();
            if (
                   (StringUtils.isNotBlank(ods_house_number_lower) && !ods_house_number_lower.contains("blok")  && !ods_house_number_lower.contains("rt") && !ods_house_number_lower.contains("rw"))
                    && !StringUtils.isAlpha(ods_house_number_lower) && !CommonUtil.isPunctuationOnly(ods_house_number_lower) && !(StringUtils.isNumeric(ods_house_number) && ods_house_number_lower.length() >=6 )
            )
                pp.getAddress_info().getAddress_component().setHouse_number(ods_house_number);
        }

        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.getOrDefault("original_raw_address",""),lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processInterpolation(Map<String, String> address_component, TraceMsg traceMsg) {
        String pp_json = address_component.get("pp_json");
        PPSchema pp = GsonUtil.GsonToBean(pp_json, PPSchema.class);
        pp.getDebug_info().getTrace_id().clear();
        pp.getExtra_info().put("interpolation_id",pp.getPp_id());
        // 原始id-mapping信息透传,离线已经做过处理，直接拿原始做过处理的ad1-ad4做映射
        String ad1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String ad2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String ad3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String ad4 = pp.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        String raw_address = "";
        if (pp.getAddress_info().getRaw_address().size()>0){
            raw_address = new ArrayList<>(pp.getAddress_info().getRaw_address()).get(0).getValue();
        }
        address_component.put("original_admin_division_1_ods", ad1);
        address_component.put("original_admin_division_2_ods", ad2);
        address_component.put("original_admin_division_3_ods", ad3);
        address_component.put("original_admin_division_4_ods", ad4);
        address_component.put("original_raw_address",raw_address);
        return pp;
    }

    /**
     * 街景（stvw）标准化：优先使用 GetODSContentID 缓存的 pp（避免 JSON 来回转换），否则回退解析 pp_json。
     * 仅设 source_name 与 stvw_index_id；extra_info 中的 stvw_info 直接保留。
     */
    private PPSchema processStvw(InputMessage inputMessage, Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = inputMessage.getStvwCachedPp();
        if (pp == null) {
            String ppJson = address_component.get("pp_json");
            if (ppJson == null || ppJson.isEmpty()) {
                traceMsg.addEvent("stvw_pp_json_empty", "");
                return null;
            }
            try {
                pp = GsonUtil.GsonToBean(ppJson, PPSchema.class);
            } catch (Exception e) {
                traceMsg.has_error = true;
                traceMsg.addEvent("stvw_pp_json_parse_failed", CommonUtil.getStackTrace(e));
                traceMsg.addErrorCode("STVW_JSON_PARSE_FAILED");
                traceMsg.writeEvents();
                return null;
            }
        }
        if (pp == null) return null;
        pp.getCommon_info().setSource_name(Stvw);
        pp.getCommon_info().setSource_version(traceMsg.getVersion() != null ? traceMsg.getVersion() : "");
        String indexId = address_component.getOrDefault("index_id", "");
        if (indexId != null && !indexId.isEmpty()) {
            pp.getExtra_info().put("stvw_index_id", indexId);
        }
        return pp;
    }

    private PPSchema processGoogle(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(StringUtils.isNotBlank(parsedField.
                get("admin_division_4"))?
                parsedField.get("admin_division_4"):address_component.getOrDefault("admin_division_4_filled",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.get("admin_division_5"));
        pp.getAdmin_info().getZipcode().add(parsedField.get("zipcode"));
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        pp.getAddress_info().getRaw_address().add
                (new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
        return pp;
    }
    private PPSchema processSPX(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));


        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(StringUtils.isNotBlank(parsedField.get("admin_division_4"))?parsedField.get("admin_division_4"):address_component.get("admin_division_4_filled"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.get("admin_division_5"));


        pp.getAdmin_info().getZipcode().add(parsedField.get("zipcode"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processUser(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("before processUser address_component",address_component.toString());
        traceMsg.addEvent("before processUser parsedField",parsedField.toString());

        //poi
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        // lat lon
        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        // admin  user作为内部源，取原始信息的ad1-ad3（用户下拉）
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));
        // user源优先去ner切出的ad4，切不出的再取接入前反填的ad4
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(!parsedField.get("admin_division_4").equals("")?parsedField.get("admin_division_4"):address_component.get("admin_division_4_filled"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.get("admin_division_5"));

        // raw_address
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));

        // addressInfo streetInfo
        fillAreaStreet(pp,address_component,parsedField);

        //zipcode
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));

        // others
        parsedField.entrySet().stream().filter(o -> !nerKeys.contains(o.getKey())).forEach(o -> pp.getAddress_info().getAddress_component().getOthers().put(o.getKey(), o.getValue()));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "after processUser";
        traceMsg.addEvent(message_type, message_content);
        return pp;
    }
    private PPSchema processHere(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();

        Map<String, String> parsedField = getParsedField(address_component);
        traceMsg.addEvent("before processUser address_component",address_component.toString());
        traceMsg.addEvent("before processUser parsedField",parsedField.toString());

        //poi
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        // lat lon
        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));

        // admin
        // here源使用rgc反填的ad1-ad3填充ad1-ad3，ad4使用离线反填的ad4（here无ner，但有格式化切词和标准化逻辑StandarlizeComponentsID）
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(address_component.get("admin_division_4_filled"));

        // raw_address
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));

        // addressInfo streetInfo
        fillAreaStreet(pp,address_component,parsedField);

        //zipcode
        pp.getAdmin_info().getAdmin_division().setRegion(country);
        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));

        // others
        parsedField.entrySet().stream().filter(o -> !nerKeys.contains(o.getKey())).forEach(o -> pp.getAddress_info().getAddress_component().getOthers().put(o.getKey(), o.getValue()));

        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "after processUser";
        traceMsg.addEvent(message_type, message_content);

        return pp;
    }
    private PPSchema processTomtom(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));


        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(address_component.get("admin_division_4_filled"));

        pp.getAdmin_info().getZipcode().add(address_component.get("zipcode"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("address"),lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processDataMining(Map<String, String> address_component, TraceMsg traceMsg) {
        return null;
    }
    private PPSchema processFoody(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));


        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_ods"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(StringUtils.isNotBlank(parsedField.get("admin_division_4"))?parsedField.get("admin_division_4"):address_component.get("admin_division_4_filled"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.get("admin_division_5"));


        pp.getAdmin_info().getZipcode().add(parsedField.get("zipcode"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    // 处理计算覆盖率
    private PPSchema processStat(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));


        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);

        String ad1="", ad2 = "", ad3 = "";
//            如果是做覆盖率统计，如果有原始admin，就不采用rgc
        String ad1Tmp = address_component.getOrDefault("admin_division_1_ods", "");
        if (ad1Tmp.length() > 0) {
            ad1 = address_component.get("admin_division_1_ods");
            ad2 = address_component.get("admin_division_2_ods");
            ad3 = address_component.get("admin_division_3_ods");
        } else {
            ad1 = address_component.get("admin_division_1_rgc");
            ad2 = address_component.get("admin_division_2_rgc");
            ad3 = address_component.get("admin_division_3_rgc");
        }

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(ad1);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(ad2);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(ad3);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(StringUtils.isNotBlank(parsedField.get("admin_division_4"))?parsedField.get("admin_division_4"):address_component.get("admin_division_4_filled"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.get("admin_division_5"));


        pp.getAdmin_info().getZipcode().add(parsedField.get("zipcode"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);

        return pp;
    }
    private PPSchema processPoiPlatform(InputMessage inputMessage, Map<String, String> address_component, TraceMsg traceMsg) {
        ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
        if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                || PoiPlatformOperationUndelete.equals(ods.getType())) {
// 对poi的delete、undelete, 直接复制index的关键信息到pp
            traceMsg.addEvent("fill_pp_from_index", "for poi delete/undelete");
            String index_id = ods.getIndex_id();
            IndexSchema index = PPHbase.getIndex(index_id, inputMessage.getRegion(), traceMsg);
            String indexJson = GsonUtil.BeanToJson(index);
            PPSchema pp = GsonUtil.GsonToBean(indexJson, PPSchema.class);
            switch (ods.getType()) {
                case PoiPlatformOperationDelete:
                    if (pp.is_deleted()) {
                        traceMsg.addEvent("index_is_deleted_already", "no need to delete");
                    }
                    pp.set_deleted(true);
                    break;
                case PoiPlatformOperationUndelete:
                    if (!pp.is_deleted()) {
                        traceMsg.addEvent("index_is_not_deleted_already", "no need to undelete");
                    }
                    pp.set_deleted(false);
                    break;
            }
            return pp;
        }
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);

        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));

        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getExtra_info().put("polygon", address_component.getOrDefault("polygon", ""));


        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);

        String ad1="", ad2 = "", ad3 = "", ad4 = "";
        ad1 = address_component.get("admin_division_1_ods");
        ad2 = address_component.get("admin_division_2_ods");
        ad3 = address_component.get("admin_division_3_ods");
        ad4 = address_component.get("admin_division_4_ods");
        if (ad4 ==null)  {
            ad4 = "";
        }

        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(ad1);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(ad2);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(ad3);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(ad4);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.getOrDefault("admin_division_5", ""));


        pp.getAdmin_info().getZipcode().add(parsedField.get("zipcode"));

        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        pp.getAddress_info().getRaw_address().add(new InfoSchema.AddressInfo.Value(address_component.get("raw_address"),lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
        if (address_component.getOrDefault("use_address_as_fmt", "no").toLowerCase(Locale.ROOT).equals("yes")) {
            GenerateFmt.updatePpAddress(pp, address_component, lang_code, traceMsg);
        }

        String polygon = ods.getPolygon();
        if (!polygon.equals("")) {
            pp.getExtra_info().put("polygon", polygon);
        }

        return pp;
    }


    private Map<String,String> getParsedField(Map<String, String> address_component){

        Map<String,String> result = new HashMap<>();
        if (use_parsing_tool){

        }else{
            result.put("admin_division_1",address_component.getOrDefault("admin_division_1_parsed",""));
            result.put("admin_division_2",address_component.getOrDefault("admin_division_2_parsed",""));
            result.put("admin_division_3",address_component.getOrDefault("admin_division_3_parsed",""));
            result.put("admin_division_4",address_component.getOrDefault("admin_division_4_parsed",""));
            result.put("admin_division_5",address_component.getOrDefault("admin_division_5_parsed",""));
            result.put("block",address_component.getOrDefault("block_parsed",""));
            result.put("zipcode",address_component.getOrDefault("zipcode_parsed",""));
            result.put("jalan",address_component.getOrDefault("jalan_parsed",""));
            result.put("jalan_name",address_component.getOrDefault("jalan_name_parsed",""));
            result.put("jalan_number",address_component.getOrDefault("jalan_number_parsed",""));
            result.put("gang",address_component.getOrDefault("gang_parsed",""));
            result.put("gang_name",address_component.getOrDefault("gang_name_parsed",""));
            result.put("gang_number",address_component.getOrDefault("gang_number_parsed",""));
            result.put("poi_name",address_component.getOrDefault("place_name_parsed",""));
            result.put("house_number",address_component.getOrDefault("house_number_parsed",""));
            result.put("rt",address_component.getOrDefault("rt_parsed",""));
            result.put("rw",address_component.getOrDefault("rw_parsed",""));
        }
        return result;
    }
    private void fillAreaStreet(PPSchema pp, Map<String, String> address_component, Map<String, String> parsedField) {
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put("id", new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put("id", new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put("id", new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put("id", new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put("id", new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
    }
    private int getUserConfidence(String confirm, String adjusted, String verified) {
        confirm = confirm.toLowerCase();
        adjusted = adjusted.toLowerCase();
        verified = verified.toLowerCase();
        int confidence = 15;

        if (confirm.equals("true") && adjusted.equals("true")){
            confidence = 55;
        } else if (confirm.equals("true") || adjusted.equals("true")) {
            confidence = 45;
        } else if (confirm.equals("false") && adjusted.equals("false")){
            confidence = 40;
        } else if (verified.equals("false")) {
            confidence = 38;
        } else if (adjusted.equals("false")) {
            confidence = 35;
        } else if (verified.equals("true")) {
            confidence = 20;
        } else if (confirm.equals("false")) {
            confidence = 17;
        } else if ((!confirm.equals("null") && !confirm.equals("")) || (!adjusted.equals("null") && !adjusted.equals(""))) {   // 兜底，原始数据空值既有""也有"null"
            confidence = 17;
        }
        return confidence;
    }
    private void setCommonInfo(PPSchema pp, InputMessage inputMessage,TraceMsg traceMsg,Map<String, String> address_component) {
        String source = inputMessage.getSource();
        if (source.equals(Risk)){
            pp.getAdmin_info().getAdmin_division().setRegion(Region.ID_RISK);
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry(),address_component.get("unique_id")));
        } else if(source.equals(Risk_Seller)){
            pp.getAdmin_info().getAdmin_division().setRegion(Region.ID_RISK_SELLER);
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry(),address_component.get("unique_id")));
        } else if(PoiPlatform.equals(inputMessage.getSource())){
            pp.getExtra_info().put("poi_platform_trace_id",traceMsg.trace_id);
            pp.getExtra_info().put("poi_platform_task_id",address_component.getOrDefault("task_id",""));

            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (!"".equals(ods.getPp_id())) {
                pp.setPp_id(ods.getPp_id());
            } else {
                pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry()));
            }
            if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                    || PoiPlatformOperationUndelete.equals(ods.getType())) {
// 对poi的delete、undelete, set source , 直接退出
                pp.getCommon_info().setSource_name(inputMessage.getSource());
                pp.getExtra_info().put("ods_id", inputMessage.getOds_id());
                return;
            }
        } else if (inputMessage.getSource().equals(ParentChild)){
            String ppid = "";
            String is_from_poi_platform = address_component.getOrDefault("is_from_poi_platform", "");
            if (is_from_poi_platform.equalsIgnoreCase("true")) {
                // 如果是来自poi_platform，先检查是否已有存在的pp （ppid 为index_id + "parentwichchild" 后缀）
                String index_id = address_component.get("original_index_id");
                if (Strings.isEmpty(index_id)){
                    traceMsg.addEvent("no_index_id", "there is no index id in address_component for poi_platform parentwithchild");
                } else {
                    ppid = getParentChildExistedPPID("ID", index_id, traceMsg);
                }

            }
            if (ppid.length() > 0) {
                traceMsg.addEvent("get_existed_pp_id", "ppid: " + ppid);
                pp.setPp_id(ppid);
            } else {
                pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry(),inputMessage.getSource()));
            }
        }
        else {
            pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
            pp.setPp_id(GenerateID.generateIndexId(pp.GetCountry()));
        }
        traceMsg.pp_id = pp.getPp_id();
        pp.set_deleted(false);
        pp.setPlace_type(StringUtils.isNotBlank(pp.getPoiName(lang_code))? 0 : 1);
        if (inputMessage.getSource().equals(User)){
            int confidence = getUserConfidence(address_component.get("geoinfo_confirm"), address_component.get("user_adjusted"), address_component.get("user_verified"));
            pp.getLocation_info().getCenter().setConfidence(confidence);
            pp.getCommon_info().setConfidence(confidence);
        }else if(inputMessage.getSource().equals(TomTom)){
            pp.getLocation_info().getCenter().setConfidence(pp.getPlace_type() == 0?65:28);
            pp.getCommon_info().setConfidence(pp.getPlace_type() == 0?65:28);
        }else if(Stvw.equals(inputMessage.getSource())){
            // 街景：置信度完全复用算法侧 pp，不覆盖
        }else {
            pp.getLocation_info().getCenter().setConfidence(id_confidence.get(inputMessage.getSource()));
            pp.getCommon_info().setConfidence(id_confidence.get(inputMessage.getSource()));
        }
        pp.getCommon_info().setSource_name(inputMessage.getSource());
        pp.getCommon_info().setSource_version(inputMessage.getDebugInfo().getVersion());
        pp.getCommon_info().setCopyright(true);
        pp.getExtra_info().put("ods_id", inputMessage.getOds_id());
        pp.getExtra_info().put("raw_addr_admin",pp.getRawAddress() + " " + pp.GetAdmin2() + " " + pp.GetAdmin1());
        pp.getExtra_info().put("ner_result_json",address_component.getOrDefault("ner_result_json",""));
        pp.getExtra_info().put("parsed_ner_result",address_component.getOrDefault("parsed_ner_result",""));
        address_component.entrySet().stream()
                .filter( e -> e.getKey().endsWith("_other"))
                .forEach( e -> pp.getAddress_info().getAddress_component().getOthers().put(e.getKey(),e.getValue()));
        pp.getDebug_info().setVersion(inputMessage.getDebugInfo().getVersion());
        pp.getDebug_info().setCtime(System.currentTimeMillis());
        pp.getDebug_info().setMtime(System.currentTimeMillis());
        pp.getDebug_info().getTrace_id().add(inputMessage.getDebugInfo().getTrace_id());
        pp.getDebug_info().setMessage_type(inputMessage.getMessageType());

        // 增加原始数据信息-无值的透传空字符串
        pp.getExtra_info().put("admin_division_1",address_component.getOrDefault("original_admin_division_1_ods",""));
        pp.getExtra_info().put("admin_division_2",address_component.getOrDefault("original_admin_division_2_ods",""));
        pp.getExtra_info().put("admin_division_3",address_component.getOrDefault("original_admin_division_3_ods",""));
        pp.getExtra_info().put("admin_division_4",address_component.getOrDefault("original_admin_division_4_ods",""));
        pp.getExtra_info().put("raw_address",address_component.getOrDefault("original_raw_address",""));

        // ID: 通过 raw_address 查 id_llm_fmt_table，命中则用结果替换 fmtaddress、partial_fmt_address
        String rawAddress = pp.getRawAddress();
        if (StringUtils.isNotBlank(rawAddress)) {
            String llmFmtJson = PPHbase.readFromIDLLMFmtTable(rawAddress, traceMsg);
            traceMsg.addEvent("id_llm_fmt_table_read", "rawAddress: " + rawAddress + ", llmFmtJson: " + llmFmtJson);
            if (StringUtils.isNotBlank(llmFmtJson)) {
                try {
                    llmFmtSchema llmFmt = GsonUtil.GsonToBean(llmFmtJson, llmFmtSchema.class);
                    traceMsg.addEvent("id_llm_fmt_parse", "llmFmt: " + GsonUtil.BeanToJson(llmFmt));
                    if (llmFmt != null) {
                        if (StringUtils.isNotBlank(llmFmt.getFmtaddress())) {
                            pp.getAddress_info().getFormatted_address().put(lang_code, llmFmt.getFmtaddress());
                            pp.getExtra_info().put("id_llm_fmt_fmt", llmFmt.getFmtaddress());
                            traceMsg.addEvent("id_llm_fmt_replace_fmt", llmFmt.getFmtaddress());
                        }
                        if (StringUtils.isNotBlank(llmFmt.getPartialFmt())) {
                            pp.getAddress_info().getPartial_formatted_address().put(lang_code, llmFmt.getPartialFmt());
                            pp.getExtra_info().put("id_llm_fmt_pfmt", llmFmt.getPartialFmt());
                            traceMsg.addEvent("id_llm_fmt_replace_pfmt", llmFmt.getPartialFmt());
                        }
                        if (StringUtils.isNotBlank(llmFmt.getFmtaddress()) || StringUtils.isNotBlank(llmFmt.getPartialFmt())) {
                            pp.getExtra_info().put("id_llm_fmt_replace", "yes");
                        }
                    }
                } catch (Exception e) {
                    traceMsg.addEvent("id_llm_fmt_parse_exception", CommonUtil.getStackTrace(e));
                }
            }
        }

        String message_content = GsonUtil.BeanToJson(pp);
        String message_type = "final_pp_data";
        traceMsg.addEvent(message_type, message_content);
        traceMsg.formatted_address = pp.getFormattedAddress(lang_code);
        traceMsg.raw_address = pp.getRawAddress();
    }

    private String getParentChildExistedPPID(String region, String index_id, TraceMsg traceMsg) {
        try {
            String ids = PPHbase.getIndexPpsRelation(region, index_id, traceMsg);
            if (Strings.isEmpty(ids)) {
                traceMsg.addEvent("index_pps_relation_empty", "index_id: " + index_id);
                return "";
            }
            traceMsg.addEvent("index_to_pps", ids);
            Index2PPSchema index2PP = GsonUtil.GsonToBean(ids, Index2PPSchema.class);
            for (String ppid :
                    index2PP.getPp_id_list()) {
                if (ppid.endsWith(ParentChild) && !ppid.equals(index_id + ParentChild)) {
                    traceMsg.addEvent("found_strange_existed_ppid", "ppid: " + ppid);
                }
            }
            return index_id + ParentChild;
        } catch (Exception e) {
            traceMsg.addEvent("getParentChildExistedPPID_exception", CommonUtil.getStackTrace(e));
            return "";
        }


    }

    // https://confluence.shopee.io/pages/viewpage.action?pageId=2829612857
    // zipcode 标准化
    public static void updateZipcode(PPSchema pp, InputMessage inputMessage, Map<String, String> address_component, TraceMsg traceMsg, String lang_code) {
        
        // // 1. 获取 admin_division_3_rgc_id
        // String ad3RgcId = address_component.getOrDefault("admin_division_3_rgc_id", "");
        // if (ad3RgcId == null || ad3RgcId.isEmpty()) {
        //     traceMsg.addEvent("admin_division_3_rgc_id_empty", "admin_division_3_rgc_id is empty, skip zipcode std");
        //     return;
        // }

        try {

            // 使用pp的admin1、admin2获取admin2 division id
            String admin1 = pp.getAdmin1();
            String admin2 = pp.getAdmin2();
            String admin3 = pp.getAdmin3();
            long admin2DivisionId = 0L;
            try {
                admin2DivisionId = com.shopee.map.standardization.RgcUtil.getDivisionID2(
                    inputMessage.getRegion(), admin1, admin2, admin3, lang_code, traceMsg
                );
                traceMsg.addEvent("getDivisionID2_by_admin1_admin2", "admin1: " + admin1 + ", admin2: " + admin2 + ", division_id: " + admin2DivisionId);
            } catch (Exception e) {
                traceMsg.addEvent("getDivisionID2_by_admin1_admin2_exception", CommonUtil.getStackTrace(e));
            }

            if (admin2DivisionId == 0L) {
                traceMsg.addEvent("admin2DivisionId_is_0", "admin2DivisionId is 0, skip zipcode std");
                return;
            }

            // 2. 调用 RgcUtil.getZipcodeList 获取官方 zipcode 列表
            com.shopee.map.standardization.RgcUtil.ZipcodeResponse zipcodeResponse = com.shopee.map.standardization.RgcUtil.getZipcodeList(admin2DivisionId, inputMessage.getRegion(), traceMsg);
            if (zipcodeResponse == null || zipcodeResponse.zipcodes == null || zipcodeResponse.zipcodes.isEmpty()) {
                traceMsg.addEvent("official_zipcode_list_empty", "official zipcode list is empty from getZipcodeList, skip zipcode std");
                return;
            }

            String officialZipcode = zipcodeResponse.zipcodes.stream().map(zipcode -> zipcode.zipcode).collect(Collectors.joining(", "));
            List<String> officialZipcodeList = zipcodeResponse.zipcodes.stream().map(zipcode -> zipcode.zipcode).collect(Collectors.toList());
            traceMsg.addEvent("official_zipcode_list", "officialZipcode: " + officialZipcode);
            traceMsg.addEvent("official_zipcode_list_size", "officialZipcodeList size: " + officialZipcodeList.size());
            if (officialZipcodeList.size() == 0) {
                traceMsg.addEvent("official_zipcode_list_empty", "officialZipcodeList is empty, skip zipcode std");
                return;
            }

            // 3. 检查 pp 的 zipcode 是否在官方列表中
            String ppZipcode = "";
            if (pp.getAdmin_info() != null && pp.getAdmin_info().getZipcode() != null && !pp.getAdmin_info().getZipcode().isEmpty()) {
                ppZipcode = pp.getAdmin_info().getZipcode().get(0);
                traceMsg.addEvent("pp_has_zipcode", "pp has zipcode: " + ppZipcode);
            }

            if (ppZipcode == null || ppZipcode.isEmpty()) {
                ppZipcode = "";
                traceMsg.addEvent("pp_zipcode_empty", "pp zipcode is empty");
            } else {
                traceMsg.addEvent("pp_zipcode_not_empty", "pp zipcode is not empty: " + ppZipcode);
            }

            String checkedZipcode = ppZipcode;
            if (ppZipcode != null && !ppZipcode.isEmpty() && zipcodeResponse.zipcodes.stream().anyMatch(zipcode -> zipcode.zipcode.equals(checkedZipcode))) {
                // 在列表中，直接返回
                traceMsg.addEvent("pp_zipcode_in_official_list", "pp zipcode is in official list: " + ppZipcode);
                return;
            }


            // 4. pp 的 zipcode 为空， 或者不在官方列表中， 但官方列表不为空，且只有一个zipcode，直接更新
            if (officialZipcodeList.size() == 1) {
                traceMsg.addEvent("update_zipcode_when_official_zipcode_list_size_is_1", "pp zipcode is empty or not in official list and official zipcode list size is 1");
                pp.getAdmin_info().getZipcode().clear();
                pp.getAdmin_info().getZipcode().add(officialZipcodeList.get(0));
                traceMsg.addEvent("updateZipcode_done", "old zipcode: " + ppZipcode + ", update pp zipcode to: " + officialZipcodeList.get(0));
                pp.getExtra_info().put("zipcode_std_updated", "old zipcode: " + ppZipcode + ", update pp zipcode to: " + officialZipcodeList.get(0));
                Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
                pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
                pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
                return;
            }

            // 5. 官方zipcode 列表存在多个zipcode， 调用 hbase 获取 zipcode
            traceMsg.addEvent("update_zipcode_when_official_zipcode_list_size_is_more_than_1", "official zipcode list size is more than 1");
            String newZipcode = getZipcodeFromHbase(pp, inputMessage, address_component, traceMsg);
            if (!newZipcode.isEmpty()) {
                traceMsg.addEvent("new_zipcode_found_from_hbase", "new zipcode from hbase: " + newZipcode);
                // 更新 pp 的 zipcode
                String extra_msg = "old zipcode: " + ppZipcode + ", update pp zipcode to: " + newZipcode;
                if (!officialZipcodeList.contains(newZipcode)) {
                    traceMsg.addEvent("hbase_zipcode_not_in_official_list", "new zipcode is not in official list: " + newZipcode);
                    extra_msg += ", new zipcode is not in official list";
                    newZipcode = "";
                } else {
                    traceMsg.addEvent("hbase_zipcode_in_official_list", "new zipcode is in official list: " + newZipcode);
                    extra_msg += ", new zipcode is in official list";
                }
                if (!newZipcode.equals(ppZipcode)) {
                    traceMsg.addEvent("new_zipcode_not_equal_to_old_zipcode", "new zipcode is not equal to old zipcode: " + newZipcode + ", old zipcode: " + ppZipcode);
                    extra_msg += ", new zipcode is not equal to old zipcode, original zipcode: " + ppZipcode  + ", new zipcode: " + newZipcode;
                } else {
                    traceMsg.addEvent("new_zipcode_equal_to_old_zipcode", "new zipcode is equal to old zipcode: " + newZipcode + ", old zipcode: " + ppZipcode);
                    extra_msg += ", new zipcode is equal to old zipcode";
                }
                pp.getAdmin_info().getZipcode().clear();
                pp.getAdmin_info().getZipcode().add(newZipcode);
                traceMsg.addEvent("zipcode_std_updated", extra_msg);
                pp.getExtra_info().put("zipcode_std_updated", extra_msg);
                Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
                pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
                pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
            } else {
                if (!ppZipcode.isEmpty()) {
                    traceMsg.addEvent("new_zipcode_not_found_from_hbase_and_pp_has_zipcode", "not get zipcode from hbase and pp has zipcode");
                    pp.getAdmin_info().getZipcode().clear();
                    traceMsg.addEvent("zipcode_std_updated", "not get zipcode from hbase, skip zipcode std");
                    pp.getExtra_info().put("zipcode_std_updated", "not get zipcode from hbase, skip zipcode std");
                    Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
                    pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
                    pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
                } else {
                    traceMsg.addEvent("new_zipcode_not_found_from_hbase_and_pp_has_no_zipcode", "not get zipcode from hbase and pp has no zipcode");
                }
                
            }
        } catch (Exception e) {
            traceMsg.addEvent("updateZipcode_exception", CommonUtil.getStackTrace(e));
        }
    }

    public static void filterPoi(PPSchema pp, Map<String, String> address_component, TraceMsg traceMsg) {
        try {
            if (pp == null) {
                return;
            }
            String raw_address = address_component.getOrDefault("raw_address", "");
            String poi_name = pp.getPoiName(lang_code);
            if (Strings.isEmpty(poi_name)) {
                traceMsg.addEvent("poi_name_empty", "poi_name is empty, skip filter poi");
                return;
            }
            Tuple2<Integer, String> filterResult = PoiFilterUtil.filterPoi(Region.ID, poi_name, raw_address, traceMsg);
            int filter_code = filterResult.f0;
            String filter_reason = filterResult.f1;
            Map<String, String> filter_info_dict = new HashMap<>();
            filter_info_dict.put("filter_code", String.valueOf(filter_code));
            filter_info_dict.put("filter_reason", filter_reason);
            filter_info_dict.put("old_fmt", pp.getFormattedAddress(lang_code));
            filter_info_dict.put("old_pfmt", pp.getPartialFormattedAddress(lang_code));
            traceMsg.addEvent("filter_poi_result", "filter_code: " + filter_code + ", filter_reason: " + filter_reason);
            if (filterResult.f0 == 0) {
                // 不做处理，直接返回
                traceMsg.addEvent("poi_filter_result_0", "filter_code is 0, no need to filter poi");
                pp.getExtra_info().put("poi_filter_info", GsonUtil.BeanToJson(filter_info_dict));
                return;
            } else if (filter_code == 1) {
                // 替换poi_name 为空字符串
                pp.getPoi_info().getName_info().getName().put(lang_code, "");
                pp.setPlace_type(1);

                String old_fmt = pp.getFormattedAddress(lang_code);
                String old_pfmt = pp.getPartialFormattedAddress(lang_code);
                Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
                String new_fmt = addresses.f0;
                String new_pfmt = addresses.f1;
                pp.getAddress_info().getFormatted_address().put(lang_code, new_fmt);
                pp.getAddress_info().getPartial_formatted_address().put(lang_code, new_pfmt);
                filter_info_dict.put("new_fmt", new_fmt);
                filter_info_dict.put("new_pfmt", new_pfmt);
                pp.getExtra_info().put("poi_filter_info", GsonUtil.BeanToJson(filter_info_dict));
                traceMsg.addEvent("poi_filter_result_1", "filter_code is 1, need to filter poi name, update fmt and pfmt, old fmt: " + old_fmt + ", old pfmt: " + old_pfmt + ", new fmt: " + new_fmt + ", new pfmt: " + new_pfmt);
                return;
            } else if (filter_code == 2) {
                traceMsg.addEvent("poi_filter_result_2", "filter_code is 99, http error: " + filter_reason);
                pp.getExtra_info().put("poi_filter_info", GsonUtil.BeanToJson(filter_info_dict));
                // will check this filter code in filterID.java
                return;
            } else {
                traceMsg.addEvent("poi_filter_failed", "filter_code is failed: filter_code: " + filter_code + ", filter_reason: " + filter_reason);
                pp.getExtra_info().put("poi_filter_info", GsonUtil.BeanToJson(filter_info_dict));
                return;
            }
        } catch (Exception e) {
            traceMsg.addEvent("filterPoi_exception", CommonUtil.getStackTrace(e));
            return;
        }
    }

    public static String getZipcodeFromRgc(InputMessage inputMessage, Map<String, String> address_component, TraceMsg traceMsg) {
        try {
            com.shopee.map.standardization.RgcUtil.RgcInput rgcInputWithZip = new com.shopee.map.standardization.RgcUtil.RgcInput(
                    Double.parseDouble(address_component.getOrDefault("longitude", "0.0")),
                    Double.parseDouble(address_component.getOrDefault("latitude", "0.0")),
                    inputMessage.getRegion(),
                    "en",
                    4,
                    true
            );
            com.shopee.map.standardization.RgcUtil.RgcOutPut rgcOutPutWithZip = com.shopee.map.standardization.RgcUtil.RgcForZipcode(rgcInputWithZip, traceMsg);
            String newZipcode = rgcOutPutWithZip.zipcode != null ? rgcOutPutWithZip.zipcode : "";
            return newZipcode;
        } catch (Exception e) {
            traceMsg.addEvent("getZipcodeFromRgc_exception", CommonUtil.getStackTrace(e));
            return "";
        }
    }

    public static String getZipcodeFromHbase(PPSchema pp, InputMessage inputMessage, Map<String, String> address_component, TraceMsg traceMsg) {
        try {
            String longitude = address_component.getOrDefault("longitude", "0.0");
            String latitude = address_component.getOrDefault("latitude", "0.0");
            String region = inputMessage.getRegion();
            double lon = 0.0;
            double lat = 0.0;
            try {
                lon = Double.parseDouble(longitude);
            } catch (Exception e) {
                traceMsg.addEvent("parse_longitude_exception", "Failed to parse longitude: " + longitude);
            }
            try {
                lat = Double.parseDouble(latitude);
            } catch (Exception e) {
                traceMsg.addEvent("parse_latitude_exception", "Failed to parse latitude: " + latitude);
            }
            String ad1 = pp.GetAdmin1().toLowerCase(Locale.ROOT);
            String ad2 = pp.GetAdmin2().toLowerCase(Locale.ROOT);
            String ad3 = pp.GetAdmin3().toLowerCase(Locale.ROOT);
            String prefix = "";
            if (region.equals("ID")) {
                prefix = ad1 + "_" + ad2 + "_" + ad3;
            } else if (region.equals("TH")) {
                prefix = ad1 + "_" + ad2;
            } else if (region.equals("BR")) {
                prefix = ad1 + "_" + ad2;
            } 
            String zipcode = com.shopee.map.standardization.PPHbase.readFromLatLngToZipcodeMappingTable(lon, lat, region, prefix, traceMsg);
            return zipcode == null ? "" : zipcode;
        } catch (Exception e) {
            traceMsg.addEvent("getZipcodeFromHbase_exception", CommonUtil.getStackTrace(e));
            return "";
        }
    }
    private PPSchema processWaze(Map<String, String> address_component, TraceMsg traceMsg) {
        PPSchema pp = new PPSchema();
        Map<String, String> parsedField = getParsedField(address_component);
        pp.getPoi_info().getName_info().getName().put(lang_code, parsedField.get("poi_name"));
        pp.getLocation_info().getCenter().setLat(Double.parseDouble(address_component.get("latitude")));
        pp.getLocation_info().getCenter().setLon(Double.parseDouble(address_component.get("longitude")));
        pp.getAdmin_info().getAdmin_division().setRegion(Region.ID);
        pp.getAdmin_info().getAdmin_division().getAdmin_division_1().setValue(address_component.get("admin_division_1_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_2().setValue(address_component.get("admin_division_2_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_3().setValue(address_component.get("admin_division_3_rgc"));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_4().setValue(StringUtils.isNotBlank(parsedField.
                get("admin_division_4"))?
                parsedField.get("admin_division_4"):address_component.getOrDefault("admin_division_4_filled",""));
        pp.getAdmin_info().getAdmin_division().getAdmin_division_5().setValue(parsedField.get("admin_division_5"));
        pp.getAdmin_info().getZipcode().add(parsedField.get("zipcode"));
        pp.getAddress_info().getAddress_component().getArea_info().put("area_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rw", ""), lang_code, id_area_1_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("rt", ""), lang_code, id_area_2_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getArea_info().put("area_3",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.AreaValue(
                            parsedField.getOrDefault("block", ""), lang_code, id_area_3_tag
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_1",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("jalan_name", ""),
                            lang_code,
                            parsedField.getOrDefault("jalan_number", ""),
                            id_street_1_tag,
                            parsedField.getOrDefault("jalan","")
                    ));
                }});
        pp.getAddress_info().getAddress_component().getStreet_info().put("street_2",
                new HashMap<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>() {{
                    put(lang_code, new InfoSchema.AddressInfo.AddressComponent.StreetValue(
                            parsedField.getOrDefault("gang_name", ""),
                            lang_code,
                            parsedField.getOrDefault("gang_number", ""),
                            id_street_2_tag,
                            parsedField.getOrDefault("gang", "")
                    ));
                }});
        pp.getAddress_info().getAddress_component().setHouse_number(parsedField.getOrDefault("house_number", ""));
        pp.getAddress_info().getRaw_address().add
                (new InfoSchema.AddressInfo.Value(address_component.get("raw_address"), lang_code));
        Tuple2<String, String> addresses = GenerateFmt.generateFmt(pp);
        pp.getAddress_info().getFormatted_address().put(lang_code, addresses.f0);
        pp.getAddress_info().getPartial_formatted_address().put(lang_code, addresses.f1);
        return pp;
    }
}
