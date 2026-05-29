package com.shopee.map.standardization.BRProcess;

import com.google.gson.Gson;
import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.ToString;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;
import org.junit.Test;

import java.io.InputStream;
import java.util.*;

import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

import java.text.Normalizer;
import java.util.regex.Pattern;

public class StandarlizeComponentsBR extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String,String>, TraceMsg>> {
    private static final Set<String> admin_keys = new HashSet<>(Arrays.asList("admin_division_1_ods", "admin_division_2_ods", "admin_division_3_ods","admin_division_1_rgc", "admin_division_2_rgc","admin_division_3_parsed"));
    private final Set<String> origin_info_keys = new HashSet<>(Arrays.asList("category","raw_address","ner_result_json", "original_admin_division_1_ods", "original_admin_division_2_ods", "original_admin_division_3_ods", "original_admin_division_4_ods", "original_raw_address", "original_poi_name", "original_cls_id", "original_node_tp", "original_data_tp", "std_address_mapping_value"));

    //    public static final Map<String,neighbourhoodStreet> zipcode_mapping = new HashMap<>();
    @AllArgsConstructor
    @Getter
    @ToString
    static
    class neighbourhoodStreet {
        String zipcode = "";
        String neighbourhood = "";
        String full_street = "";
        String street = "";
    }


    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws Exception {
        if (input.f0.getSource().equals(AccessUtil.PointInterpolation) || input.f0.getSource().equals(AccessUtil.NoPointInterpolation)) {
            collector.collect(input);
            return;
        }

        String source = input.f0.getSource();
        Map<String, String> address_components = input.f1;
        TraceMsg traceMsg = input.f2;
        InputMessage inputMessage = input.f0;
        if (inputMessage.getSource().equals(AccessUtil.PoiPlatform)) {
            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                    || PoiPlatformOperationUndelete.equals(ods.getType())) {
// 对poi的delete、undelete操作不需要处理地址内容
                traceMsg.addEvent("skip_standardization", "for poi delete/undelete");
                collector.collect(input);
                return ;
            }
        }

        // br ULFillCoordinates由user挖掘生成，经与neo、haodi讨论，复用user处理逻辑
        if (source.equals(AccessUtil.SpxDriver) || source.equals(AccessUtil.User) || source.equals(AccessUtil.ULFillCoordinates) || source.equals(AccessUtil.Stat) || source.equals(AccessUtil.PoiPlatform)) {
            String raw_address = address_components.get("raw_address");
            String nerStreet = address_components.getOrDefault("street_parsed", "");
            String oriStreet;
            try {
                oriStreet = raw_address.split(",")[0].trim();
            } catch (ArrayIndexOutOfBoundsException e) {
                traceMsg.addEvent("split_comma_error", "raw_address: " + raw_address + ", error: " + e.getMessage());
                oriStreet = raw_address.trim();
            }
            String oriAD3 = address_components.get("admin_division_3_ods");
            String zipcode = address_components.getOrDefault("zipcode", "");

            Map<String, neighbourhoodStreet> zipcode_mapping = new HashMap<>();
            String s = PPHbase.readFromBRZipcodeStreetMappingTable(zipcode, traceMsg);
            if (s != null && s.length() > 0) {
                address_components.put("br_zipcode_street_mapping_found", zipcode); // used in filterZipcode
                traceMsg.addEvent("br_zipcode_street_mapping_found", "zipcode: " + zipcode + ", hbase data: " + s);
                neighbourhoodStreet mappingObj = GsonUtil.GsonToBean(s, neighbourhoodStreet.class);
                if (mappingObj != null && mappingObj.zipcode != null) {
                    if (mappingObj.neighbourhood == null)
                        mappingObj.neighbourhood = "";
                    if (mappingObj.full_street == null)
                        mappingObj.full_street = "";
                    if (mappingObj.street == null)
                        mappingObj.street = "";
                    traceMsg.addEvent("br_zipcode_street_mapping_obj", "" + mappingObj);
                    zipcode_mapping.put(zipcode, mappingObj);
                } else {
                    traceMsg.addEvent("br_zipcode_street_mapping_obj_bad", "zipcode: " + zipcode + ", obj: " + mappingObj);
                }
            } else {
                traceMsg.addEvent("br_zipcode_street_mapping_not_found", "zipcode: " + zipcode);
            }

            String mappingFullStreet = !"".equals(zipcode) && zipcode_mapping.containsKey(zipcode) ? zipcode_mapping.get(zipcode).getFull_street() : "";
            String mappingStreet = !"".equals(zipcode) && zipcode_mapping.containsKey(zipcode) ? zipcode_mapping.get(zipcode).getStreet() : "";
            String mappingNeighbourhood = !"".equals(zipcode) && zipcode_mapping.containsKey(zipcode) ? zipcode_mapping.get(zipcode).getNeighbourhood() : "";

            String finalStreet = "";
            if ("".equals(mappingStreet)) {
                finalStreet = nerStreet;
            } else if (checkEquals(mappingStreet, oriStreet)) {
                finalStreet = mappingStreet;
            } else if (checkEquals(mappingFullStreet, oriStreet)) {
                finalStreet = mappingFullStreet;
            } else {
                finalStreet = oriStreet;
            }
            
            address_components.put("street_name_parsed", finalStreet);
            address_components.put("street_parsed", finalStreet);
            String finalAD3 = "";
            if (StringUtils.isBlank(mappingNeighbourhood)) {
                finalAD3 = oriAD3;
            } else if (checkContains(mappingNeighbourhood, oriAD3) || StringUtils.isBlank(oriAD3)) {
                finalAD3 = mappingNeighbourhood;
            } else
                finalAD3 = oriAD3;
            address_components.put("admin_division_3_ods", finalAD3);


            String final_house_number;
            try {
                final_house_number = raw_address.split(",")[1].trim().replaceFirst("^0+", "");
                final_house_number = StringUtils.isBlank(final_house_number) ? "0":final_house_number;
            } catch (ArrayIndexOutOfBoundsException e) {
                traceMsg.addEvent("split_comma_error_house_number", "raw_address: " + raw_address + ", error: " + e.getMessage());
                final_house_number = "0";
            }
            address_components.put("house_number_parsed",final_house_number);
        } else if (source.equals(AccessUtil.Google) || source.equals(AccessUtil.GoogleCrawler)) {
            String zipcode = address_components.getOrDefault("zipcode_parsed", "");

            Map<String, neighbourhoodStreet> zipcode_mapping = new HashMap<>();
            String s = PPHbase.readFromBRZipcodeStreetMappingTable(zipcode, traceMsg);
            if (s != null && s.length() > 0) {
                address_components.put("br_zipcode_street_mapping_found", zipcode); // used in filterZipcode
                traceMsg.addEvent("br_zipcode_street_mapping_found", "zipcode: " + zipcode + ", hbase data: " + s);
                neighbourhoodStreet mappingObj = GsonUtil.GsonToBean(s, neighbourhoodStreet.class);
                if (mappingObj != null && mappingObj.zipcode != null) {
                    if (mappingObj.neighbourhood == null)
                        mappingObj.neighbourhood = "";
                    if (mappingObj.full_street == null)
                        mappingObj.full_street = "";
                    if (mappingObj.street == null)
                        mappingObj.street = "";
                    traceMsg.addEvent("br_zipcode_street_mapping_obj", "" + mappingObj);
                    zipcode_mapping.put(zipcode, mappingObj);
                } else {
                    traceMsg.addEvent("br_zipcode_street_mapping_obj_bad", "zipcode: " + zipcode + ", obj: " + mappingObj);
                }
            } else {
                traceMsg.addEvent("br_zipcode_street_mapping_not_found", "zipcode: " + zipcode);
            }

            String orinal_ad3_parsed = address_components.getOrDefault("admin_division_3_parsed", "");
            String mappingNeighbourhood = !"".equals(zipcode) && zipcode_mapping.containsKey(zipcode) ? zipcode_mapping.get(zipcode).getNeighbourhood() : "";
            if (StringUtils.isNotBlank(mappingNeighbourhood))
                address_components.put("admin_division_3_parsed",mappingNeighbourhood);
            if (!"".equals(mappingNeighbourhood)){
                address_components.put("admin_division_3_parsed_from_zipcode_mapping", "parsed by ner: " + orinal_ad3_parsed + ", mapped by mapping: " + mappingNeighbourhood);
                if (orinal_ad3_parsed.equals(mappingNeighbourhood)){
                    traceMsg.addEvent("ner_ad3_equals_mapping_ad3", "parsed by ner: " + orinal_ad3_parsed + ", mapped by mapping: " + mappingNeighbourhood);
                } else {
                    traceMsg.addEvent("ner_ad3_not_equals_mapping_ad3", "parsed by ner: " + orinal_ad3_parsed + ", mapped by mapping: " + mappingNeighbourhood);
                }
            }
            address_components.put("street_name_parsed", address_components.getOrDefault("street_parsed", ""));
        }

        for (Map.Entry<String, String> entry : address_components.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            if (!admin_keys.contains(key) && !origin_info_keys.contains(key)) {
                String capitalizedValue = CommonUtil.capitalizeVietnamese(value);
                entry.setValue(capitalizedValue);
            }
        }
        input.f1 = address_components;
        collector.collect(input);
    
    }
    public static String removeDiacriticalMarks(String input) {
        String normalizedString = Normalizer.normalize(input, Normalizer.Form.NFD);
        Pattern pattern = Pattern.compile("\\p{InCombiningDiacriticalMarks}+");
        return pattern.matcher(normalizedString).replaceAll("");
    }
    public static boolean checkEquals(String s1,String s2){
        String regex = "[.,%\\^?*]+";
        s1 = removeDiacriticalMarks(s1.replaceAll(regex,"").replaceAll(" ",""));
        s2 = removeDiacriticalMarks(s2.replaceAll(regex,"").replaceAll(" ",""));
        return s1.equals(s2);
    }
    public static boolean checkContains(String s1,String s2){
        String regex = "[.,%\\^?*]+";
        s1 = removeDiacriticalMarks(s1.replaceAll(regex,"").replaceAll(" ",""));
        s2 = removeDiacriticalMarks(s2.replaceAll(regex,"").replaceAll(" ",""));
        return s1.contains(s2);
    }

}
