package com.shopee.map.standardization.PHProcess;

import com.shopee.map.access.ODSContent;
import com.shopee.map.schema.*;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.junit.Test;

import java.util.*;
import java.util.stream.Collectors;

import static com.shopee.map.utils.AccessUtil.*;
import static com.shopee.map.utils.CommonUtil.removeGPlus;

public class GetODSContentPH extends RichFlatMapFunction<InputMessage, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {
    // phs ource枚举值：User、Here、Google
    // 全量数据（老pipeline数据）由information表导入
    public static String information = "ph_information";

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }
    @Override
    public void close() throws Exception {
        super.close();
    }
    @Override
    public void flatMap(InputMessage inputMessage, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws Exception {
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        traceMsg.priority = inputMessage.getPriority();
        traceMsg.raw_message = GsonUtil.BeanToJson(inputMessage);
        traceMsg.version = inputMessage.getDebugInfo().getVersion();
        traceMsg.trace_id = inputMessage.getDebugInfo().getTrace_id();
        traceMsg.region = inputMessage.getRegion();
        traceMsg.ods_id = inputMessage.getOds_id();
        traceMsg.source = inputMessage.getSource();

        String ods_id = inputMessage.getOds_id();

        String ods = "";
        if (Stat.equals(inputMessage.getSource())) {
            ods = inputMessage.getOds_content();
            traceMsg.addEvent("get_ods_from_mq", ods);
        } else {
            ods = PPHbase.getOds(ods_id, inputMessage.getRegion(), traceMsg);
        }

        if (StringUtils.isBlank(ods)) {
            traceMsg.has_error = true;
            traceMsg.addErrorCode("NOT FIND ODS");
            traceMsg.addEvent("NOT FIND ODS", ods_id);
            traceMsg.writeEvents();
            return;
        }
        ODSContent odsContent = GsonUtil.GsonToBean(ods, ODSContent.class);
        String originContent = odsContent.getOriginContent();

        String source = inputMessage.getSource();
        Map<String, String> result = new HashMap<>();
        if (Google.equals(source)) {
            result = processGoogle(originContent, traceMsg);
        } else if (User.equals(source)) {
            result = processUser(originContent, traceMsg);
        } else if (Here.equals(source)) {
            result = processHere(originContent, traceMsg);
        } else if (Risk.equals(source)){  //risk专用
            result = processRisk(originContent,traceMsg);
        } else if (Stat.equals(source)) {
            result = processStat(originContent, traceMsg);
        }else if (PoiPlatform.equals(source)) {
            inputMessage.setOds_content(originContent);
            result = processPoiPlatform(originContent, traceMsg);
        } else if (SpxDriver.equals(source)) {
            result = processSpxDriver(originContent, traceMsg);
        } else if (GoogleCrawler.equals(source)){
            result = processGoogleCrawler(originContent,traceMsg);
        } else if (GrabCrawler.equals(source)) {
            result = processGrabCrawler(originContent,traceMsg);
        } else if (Waze.equals(source)) {
            result = processWaze(originContent,traceMsg);
        }
        if (result != null){
            collector.collect(Tuple3.of(inputMessage, result, traceMsg));
        }

    }

    private Map<String, String> processGrabCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        GrabCrawlerSchema grab_result = GsonUtil.GsonToBean(originContent, GrabCrawlerSchema.class);
        if (StringUtils.isBlank(grab_result.getAddress()) && StringUtils.isBlank(grab_result.getRaw_address()))
            return null;
        result_map.put("raw_address",grab_result.getAddress());
        result_map.put("latitude",grab_result.getLatitude() + "");
        result_map.put("longitude",grab_result.getLongitude() + "");
        result_map.put("poi_name",grab_result.getName());
        result_map.put("zipcode",grab_result.getZipcode());

        String address = grab_result.getAddress();
        String name = grab_result.getName();

        if (!address.replaceAll("[\\s,\\-:]", "").contains(name.replaceAll("[\\s,\\-:]", ""))) {
            result_map.put("need_ner_poi","true");
        }

        // 原始信息透传
        result_map.put("original_raw_address",grab_result.getRaw_address());

        traceMsg.raw_address = grab_result.getRaw_address();
        traceMsg.addEvent("ph getods result_map",result_map.toString());
        return  result_map;
    }
    @Test
    public void test(){
        TraceMsg traceMsg = new TraceMsg();
        ODSRiskSchema odsRiskSchema = new ODSRiskSchema("123", "# 026 Santan Street, Bernabe Village, Limay, Bataan, St. Francis Ii, Limay, North Luzon, Bataan, 2103");
        System.out.println("odsRiskSchema.getReceiver_address() = " + odsRiskSchema.getReceiver_address());
        String originContent = GsonUtil.BeanToJson(odsRiskSchema);
        Map<String, String> riskRes = processRisk(originContent, traceMsg);
        System.out.println(riskRes);
        System.out.println(GsonUtil.BeanToJson(traceMsg));


    }
    private Map<String, String> processGoogleCrawler(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSGoogleSchema google_result = GsonUtil.GsonToBean(originContent, ODSGoogleSchema.class);
        if (StringUtils.isBlank(google_result.getFull_address()))
            return null;
        result_map.put("raw_address",removeGPlus(google_result.getFull_address()));
        result_map.put("address",removeGPlus(google_result.getAddress()));
        result_map.put("latitude",google_result.getLat() + "");
        result_map.put("longitude",google_result.getLon() + "");
        result_map.put("poi_name",google_result.getPoi_name());
        result_map.put("category",google_result.getCategories() != null && google_result.getCategories().size() >= 1? google_result.getCategories().get(0):"");
        result_map.put("google_crawler_data","");
        result_map.put("original_raw_address",google_result.getFull_address());

        traceMsg.raw_address = google_result.getFull_address();
        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return  result_map;
    }

    private Map<String, String> processRisk(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<>();
        ODSRiskSchema odsRiskInfo = GsonUtil.GsonToBean(originContent, ODSRiskSchema.class);
        String input = odsRiskInfo.getReceiver_address();
        String orderId = odsRiskInfo.getOrder_id();

        // receiver_address null值兜底,不需要落库
        if (input == null){
            traceMsg.addEvent("ph risk receiver_address is null","receiver_address:"+input);
            traceMsg.writeEvents();
            return null;
        }
        List<String> splitElement = Arrays.stream(input.split(",")).map(String::trim).collect(Collectors.toList());
//        String[] splitEle = input.split(", ");
        int length = splitElement.size();
        if (length>5 && StringUtils.isNumeric(splitElement.get(length-1))){
            String zipcode = splitElement.get(length-1);
            String ad2 = splitElement.get(length-2);
            String ad1 = splitElement.get(length-3);
            String ad3 = splitElement.get(length-4);
            String ad4 = splitElement.get(length-5);

            String address = StringUtils.join(splitElement.subList(0,length-5), ",");
            result_map.put("admin_division_1_ods",ad1);
            result_map.put("admin_division_2_ods",ad2);
            result_map.put("admin_division_3_ods",ad3);
            result_map.put("admin_division_4_ods",ad4);
            result_map.put("zipcode",zipcode);
            result_map.put("raw_address",address);
            result_map.put("receiver_address",input);
            result_map.put("order_id",orderId);
            traceMsg.addEvent("ph getods result_map",result_map.toString());
            return result_map;
        }
        else {
            traceMsg.addEvent("ph risk element missed or zipcode is not number","receiver_address:"+input+"  receiver_address length:"+length);
            traceMsg.writeEvents();
            return null;
        }
    }

    private Map<String, String> processInterpolation(String originContent, TraceMsg traceMsg) {
        return null;
    }

    private Map<String, String> processSpxDriver(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSFoodySchemaTH foodyInfo = GsonUtil.GsonToBean(originContent, ODSFoodySchemaTH.class);
        result_map.put("latitude", StringUtils.isNotBlank(foodyInfo.getLat())?foodyInfo.getLat():"0.0");
        result_map.put("longitude", StringUtils.isNotBlank(foodyInfo.getLng())?foodyInfo.getLng():"0.0");
        result_map.put("admin_division_1_ods", foodyInfo.getAdmin1());
        result_map.put("admin_division_2_ods", foodyInfo.getAdmin2());
        result_map.put("admin_division_3_ods", foodyInfo.getAdmin3());
        result_map.put("admin_division_4_ods", foodyInfo.getAdmin4());
        result_map.put("raw_address", foodyInfo.getRaw_address());
        result_map.put("zipcode",foodyInfo.getZipcode());

        result_map.put("original_admin_division_1_ods",result_map.get("admin_division_1_ods"));
        result_map.put("original_admin_division_2_ods",result_map.get("admin_division_2_ods"));
        result_map.put("original_admin_division_3_ods",result_map.get("admin_division_3_ods"));
        result_map.put("original_admin_division_4_ods",result_map.get("admin_division_4_ods"));
        result_map.put("original_raw_address",foodyInfo.getRaw_address());

        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;
    }

    private Map<String, String> processGoogle(String content_str, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<>();
        ODSInformationSchema odsInformationSchema = GsonUtil.GsonToBean(content_str, ODSInformationSchema.class);
        PHInformationLabel label = odsInformationSchema.getLabel();
        if (label.equals(PHInformationLabel.FULLY_INFO)){
            // 全量数据处理逻辑
            result_map = processInformation(content_str,odsInformationSchema,traceMsg);
        }
        else {
            // 增量数据处理逻辑
            result_map = processGooogleInsert(content_str,odsInformationSchema,traceMsg);
        }
        traceMsg.addEvent("ph getods result_map",result_map.toString());
        return result_map;

    }

    private Map<String, String> processUser(String content_str, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<>();
        ODSInformationSchema odsInformationSchema = GsonUtil.GsonToBean(content_str, ODSInformationSchema.class);
        PHInformationLabel label = odsInformationSchema.getLabel();
        if (label.equals(PHInformationLabel.FULLY_INFO)){
            // 全量数据处理逻辑
            result_map = processInformation(content_str,odsInformationSchema,traceMsg);
        }
        else {
            // 增量数据处理逻辑
            Map<String, List<String>> extraInfo = odsInformationSchema.getExtra_info();

            String admin_division_1_ods = getNeedEle(extraInfo,"admin_division_1");
            String admin_division_2_ods = getNeedEle(extraInfo,"admin_division_2");
            String admin_division_3_ods = getNeedEle(extraInfo,"admin_division_3");
            String admin_division_4_ods = getNeedEle(extraInfo,"admin_division_4");
            String raw_address = getNeedEle(extraInfo,"raw_address");
            String latitudeTmp = getNeedEle(extraInfo,"latitude");
            String longitudeTmp = getNeedEle(extraInfo,"longitude");
            String zipcode = getNeedEle(extraInfo,"zipcode");

            String latitude = latitudeTmp.equals("")?"0.0":latitudeTmp;
            String longitude = longitudeTmp.equals("")?"0.0":longitudeTmp;

            result_map.put("admin_division_1_ods",admin_division_1_ods);
            result_map.put("admin_division_2_ods",admin_division_2_ods);
            result_map.put("admin_division_3_ods",admin_division_3_ods);
            result_map.put("admin_division_4_ods",admin_division_4_ods);
            result_map.put("raw_address",raw_address);
            result_map.put("latitude",latitude);
            result_map.put("longitude",longitude);
            result_map.put("zipcode",zipcode);

            //保留原始信息，且后续流程不再对此字段变更
            result_map.put("original_admin_division_1_ods", admin_division_1_ods);
            result_map.put("original_admin_division_2_ods", admin_division_2_ods);
            result_map.put("original_admin_division_3_ods", admin_division_3_ods);
            result_map.put("original_admin_division_4_ods", admin_division_4_ods);
            result_map.put("original_raw_address", raw_address);

        }
        traceMsg.addEvent("ph getods result_map",result_map.toString());
        return result_map;
    }



    private Map<String, String> processHere(String content_str, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<>();
        ODSInformationSchema odsInformationSchema = GsonUtil.GsonToBean(content_str, ODSInformationSchema.class);
        PHInformationLabel label = odsInformationSchema.getLabel();
        if (label.equals(PHInformationLabel.FULLY_INFO)){
            // 全量数据处理逻辑
            result_map = processInformation(content_str,odsInformationSchema,traceMsg);
        }
        else {
            // 增量数据处理逻辑
        }
        traceMsg.addEvent("ph getods result_map",result_map.toString());
        return result_map;

    }

    private Map<String, String> processTomtom(String content_str, TraceMsg traceMsg) {
        return null;
    }

    private Map<String, String> processDataMining(String content_str, TraceMsg traceMsg) {
        return null;
    }

    private Map<String, String> processFoody(String originContent, TraceMsg traceMsg) {
        return null;
    }

    private HashMap<String,String> processInformation(String content_str,ODSInformationSchema odsInformationSchema,TraceMsg traceMsg){
        HashMap<String, String> result_map = new HashMap<>();
        result_map.put(information,content_str);
        String admin_division_1_ods = odsInformationSchema.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin_division_2_ods = odsInformationSchema.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String admin_division_3_ods = odsInformationSchema.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String admin_division_4_ods = odsInformationSchema.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        String zipcode = odsInformationSchema.getAdmin_info().getZipcode().getValue();
        double latitude,longitude;
        try {
            latitude = (double) odsInformationSchema.getLocation_info().getCenter().getLatitude();
            longitude = (double) odsInformationSchema.getLocation_info().getCenter().getLongitude();
        } catch (Exception ignored){
            latitude = 0.0;
            longitude = 0.0;
        }
        List<ODSInformationSchema.AddressInfo.Value> raw_address_list = odsInformationSchema.getAddress_info().getRaw_address();
        String raw_address;
        if (raw_address_list.size()>0){
            raw_address = raw_address_list.get(0).getValue();
        }else raw_address = "";
        result_map.put("admin_division_1_ods",admin_division_1_ods);
        result_map.put("admin_division_2_ods",admin_division_2_ods);
        result_map.put("admin_division_3_ods",admin_division_3_ods);
        result_map.put("admin_division_4_ods",admin_division_4_ods);
        result_map.put("raw_address",raw_address);
        result_map.put("latitude", String.valueOf(latitude));
        result_map.put("longitude", String.valueOf(longitude));
        result_map.put("zipcode",zipcode);

        //保留原始信息，且后续流程不再对此字段变更
        result_map.put("original_admin_division_1_ods", admin_division_1_ods);
        result_map.put("original_admin_division_2_ods", admin_division_2_ods);
        result_map.put("original_admin_division_3_ods", admin_division_3_ods);
        result_map.put("original_admin_division_4_ods", admin_division_4_ods);
        result_map.put("original_raw_address", raw_address);
        return result_map;
    }
    private HashMap<String,String> processGooogleInsert(String content_str,ODSInformationSchema odsInformationSchema,TraceMsg traceMsg){
        HashMap<String, String> result_map = new HashMap<>();
        result_map.put(Google,content_str);
        double latitude,longitude;
        try {
            latitude = Double.parseDouble(odsInformationSchema.getExtra_info().get("latitude").get(0));
            longitude = Double.parseDouble(odsInformationSchema.getExtra_info().get("longitude").get(0));
        } catch (Exception ignored){
            latitude = 0.0;
            longitude = 0.0;
        }
        String raw_address = odsInformationSchema.getExtra_info().get("formatted_address").get(0);
        result_map.put("raw_address",raw_address);
        result_map.put("latitude", String.valueOf(latitude));
        result_map.put("longitude", String.valueOf(longitude));

        //保留原始信息，且后续流程不再对此字段变更
        result_map.put("original_raw_address", raw_address);

        return result_map;
    }

    private String getNeedEle(Map<String, List<String>> extraInfo, String key) {
        String s = extraInfo.getOrDefault(key, new ArrayList<>()).size() > 0 && extraInfo.get(key).get(0) != null ? extraInfo.get(key).get(0) : "";
        return s;
    }

    private Map<String, String> processStat(String content_str, TraceMsg traceMsg) {


        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSStatSchema odsStatSchema = GsonUtil.GsonToBean(content_str, ODSStatSchema.class);
        result_map.put("latitude", String.valueOf(odsStatSchema.getLat()));
        result_map.put("longitude", String.valueOf(odsStatSchema.getLon()));
        result_map.put("admin_division_1_ods", odsStatSchema.getAdmin_division_1());
        result_map.put("admin_division_2_ods", odsStatSchema.getAdmin_division_2());
        result_map.put("admin_division_3_ods", odsStatSchema.getAdmin_division_3());
        result_map.put("admin_division_4_ods",odsStatSchema.getAdmin_division_4());
        result_map.put("zipcode",odsStatSchema.getZipcode());
        result_map.put("raw_address", odsStatSchema.getRaw_address());

        result_map.put("original_admin_division_1_ods",result_map.get("admin_division_1_ods"));
        result_map.put("original_admin_division_2_ods",result_map.get("admin_division_2_ods"));
        result_map.put("original_admin_division_3_ods",result_map.get("admin_division_3_ods"));
        result_map.put("original_admin_division_4_ods",result_map.get("admin_division_4_ods"));
        result_map.put("original_raw_address",odsStatSchema.getRaw_address());
        result_map.put("source_id", odsStatSchema.getId());


        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;


//        HashMap<String, String> result_map = new HashMap<>();
//        ODSInformationSchema odsInformationSchema = GsonUtil.GsonToBean(content_str, ODSInformationSchema.class);
//
//        Map<String, List<String>> extraInfo = odsInformationSchema.getExtra_info();
//
//        String admin_division_1_ods = getNeedEle(extraInfo,"admin_division_1");
//        String admin_division_2_ods = getNeedEle(extraInfo,"admin_division_2");
//        String admin_division_3_ods = getNeedEle(extraInfo,"admin_division_3");
//        String admin_division_4_ods = getNeedEle(extraInfo,"admin_division_4");
//        String raw_address = getNeedEle(extraInfo,"raw_address");
//        String latitudeTmp = getNeedEle(extraInfo,"latitude");
//        String longitudeTmp = getNeedEle(extraInfo,"longitude");
//        String zipcode = getNeedEle(extraInfo,"zipcode");
//
//        String latitude = latitudeTmp.equals("")?"0.0":latitudeTmp;
//        String longitude = longitudeTmp.equals("")?"0.0":longitudeTmp;
//
//        result_map.put("admin_division_1_ods",admin_division_1_ods);
//        result_map.put("admin_division_2_ods",admin_division_2_ods);
//        result_map.put("admin_division_3_ods",admin_division_3_ods);
//        result_map.put("admin_division_4_ods",admin_division_4_ods);
//        result_map.put("raw_address",raw_address);
//        result_map.put("latitude",latitude);
//        result_map.put("longitude",longitude);
//        result_map.put("zipcode",zipcode);
//
//        //保留原始信息，且后续流程不再对此字段变更
//        result_map.put("original_admin_division_1_ods", admin_division_1_ods);
//        result_map.put("original_admin_division_2_ods", admin_division_2_ods);
//        result_map.put("original_admin_division_3_ods", admin_division_3_ods);
//        result_map.put("original_admin_division_4_ods", admin_division_4_ods);
//        result_map.put("original_raw_address", raw_address);
//
//        traceMsg.addEvent("ph getods result_map",result_map.toString());
//        return result_map;
    }

    //    poi platform
    private Map<String, String> processPoiPlatform(String originContent, TraceMsg traceMsg) {
        HashMap<String, String> result_map = new HashMap<String, String>();
        ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(originContent, ODSPoiPlatformSchema.class);
        if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                || PoiPlatformOperationUndelete.equals(ods.getType())) {
// 对poi的delete、undelete 操作不需要处理地址内容
            return result_map;
        }
        result_map.put("latitude", String.valueOf(ods.getLat()));
        result_map.put("longitude", String.valueOf(ods.getLon()));
        result_map.put("admin_division_1_ods", ods.getAdmin_division_1());
        result_map.put("admin_division_2_ods", ods.getAdmin_division_2());
        result_map.put("admin_division_3_ods", ods.getAdmin_division_3());
        result_map.put("admin_division_4_ods", ods.getAdmin_division_4());
        result_map.put("raw_address", ods.getAddress());

        result_map.put("original_admin_division_1_ods",result_map.get("admin_division_1_ods"));
        result_map.put("original_admin_division_2_ods",result_map.get("admin_division_2_ods"));
        result_map.put("original_admin_division_3_ods",result_map.get("admin_division_3_ods"));
        result_map.put("original_admin_division_4_ods",result_map.get("admin_division_4_ods"));
        result_map.put("original_raw_address",ods.getAddress());
        result_map.put("source_id", ods.getTrace_id());
        result_map.put("task_id", ods.getTask_id());
        result_map.put("use_address_as_fmt", ods.getUse_address_as_fmt());

        traceMsg.addEvent("ods_content ",GsonUtil.BeanToJson(result_map));
        return result_map;
    }
    private Map<String, String> processWaze(String originContent, TraceMsg traceMsg) {
        ODSWazeSchema waze_result = GsonUtil.GsonToBean(originContent, ODSWazeSchema.class);
        HashMap<String, String> result_map = new HashMap<String, String>();
        // raw_address由name和address拼接，格式为name,address
        result_map.put("raw_address", waze_result.getName() + "," + waze_result.getAddress());
        result_map.put("latitude", String.valueOf(waze_result.getLat()));
        result_map.put("longitude", String.valueOf(waze_result.getLng()));

        // 原始信息保留
        result_map.put("original_raw_address", waze_result.getName() + "," + waze_result.getAddress());
        result_map.put("original_address", waze_result.getAddress());
        result_map.put("original_name", waze_result.getName());
        result_map.put("original_cleanname", waze_result.getCleanname());
        result_map.put("original_latitude", String.valueOf(waze_result.getLat()));
        result_map.put("original_longitude", String.valueOf(waze_result.getLng()));
        traceMsg.addEvent("waze_ods_content",GsonUtil.BeanToJson(result_map));

        return result_map;
    }

}


