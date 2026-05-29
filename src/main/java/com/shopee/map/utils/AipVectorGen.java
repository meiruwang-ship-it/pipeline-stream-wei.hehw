package com.shopee.map.utils;

import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.NerSchema;
import okhttp3.*;

import java.util.*;

class AipRequest {
    public String logid;
    public String clientip;
    public List<String> data;

    public AipRequest(String shortAddress, String longAddress) {
        this.logid = "logid";
        this.clientip = "1.1.1.1";
        this.data = new ArrayList<>(Arrays.asList(shortAddress, longAddress));
    }
}

class AipOutput {
    int err_num;
    String err_msg;
    String host;
    List<Float> result;
}

// 调用aip服务，获取vector
public class AipVectorGen {
    public String url;

    private static final OkHttpClient client = new OkHttpClient().newBuilder().build();
    private static final String idUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/id-retrieval-noads-ner31/api/process";
    private static final String thUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/recall-th-ner42-db20-new/api/process";
    private static final String vnUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/recall-vn-db20-noads/api/process";
    private static final String phUrl = "";
    private static final String myUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/recall-my-ad5-new/api/process";
    private static final int MaxRetryTimes = 3;



    private static final Map<String,String> vectorUrlMap = new HashMap<>();
    static {
        vectorUrlMap.put(Region.TH, thUrl);
        vectorUrlMap.put(Region.VN, vnUrl);
        vectorUrlMap.put(Region.PH, phUrl);
        vectorUrlMap.put(Region.MY, myUrl);
        vectorUrlMap.put(Region.ID, idUrl);
    }

    private static final MediaType mediaType = MediaType.parse("text/plain");


    public static List<Float> getVector(String region, String shortAddress, String longAddress, TraceMsg traceMsg)  {
        AipRequest aipRequest = new AipRequest(shortAddress.toLowerCase(), longAddress.toLowerCase());
        String data = GsonUtil.BeanToJson(aipRequest);
        traceMsg.addEvent("aip_body_data", data);
        RequestBody body = RequestBody.create(mediaType, data);
        Request request = new Request.Builder()
                .url(vectorUrlMap.get(region))
                .method("POST", body)
                .addHeader("Content-Type", "application/json")
                .build();
        traceMsg.addEvent("aip_request", request.toString());
        Response response = null;
        int requestTimes = 0;
        while(true){
            try {
                requestTimes++;
                if (requestTimes >= MaxRetryTimes) {
                    traceMsg.addEvent("retry_enough", "" + requestTimes);
                    return null;
                }
                if (requestTimes > 0){
                    Thread.sleep(1000);
                }
                response = client.newCall(request).execute();
                traceMsg.addEvent("aip_response", response.toString());
                String bodyS = response.body().string();
                traceMsg.addEvent("aip_response_body", bodyS);
                AipOutput aipOutput = GsonUtil.GsonToBean(bodyS, AipOutput.class);
                if (!aipOutput.err_msg.equals("OK")){
                    traceMsg.addEvent("aip_error", aipOutput.err_msg);
                    continue;
                } else {
                    return aipOutput.result;
                }
            }catch (Exception e){
                traceMsg.addEvent("get_vector_exception", CommonUtil.getStackTrace(e));
            }
        }
    }

    public static List<String> prepareInputFromPP(PPSchema pp, String region, TraceMsg traceMsg) {
        List<String> result = Collections.emptyList();
        switch (region) {
            case Region.ID:
                return prepareInputFromPPForID(pp, traceMsg);
            case Region.MY:
                return prepareInputFromPPForMY(pp, traceMsg);
            case Region.TH:
                return prepareInputFromPPForTH(pp, traceMsg);
            case Region.PH:
                return prepareInputFromPPForPH(pp, traceMsg);
            case Region.VN:
                return prepareInputFromPPForVN(pp, traceMsg);
            default:
                traceMsg.addEvent("prepareInputFromPP_not_supported_region",  region);
                result.add("");
                result.add("");
                return result;
        }
    }


    public static List<String> prepareInputFromPPForID(PPSchema pp, TraceMsg traceMsg) {
        if (pp.getExtra_info().get("fmt_ner_result_json") == null) {
            traceMsg.addEvent("pp_not_has_ner_result_json", "");
            return prepareInputFromPPForID1(pp, traceMsg);
        } else {
            traceMsg.addEvent("pp_has_ner_result_json", "");
            return prepareInputFromPPForID2(pp, traceMsg);
        }
    }

    public static List<String> prepareInputFromPPForID1(PPSchema pp, TraceMsg traceMsg) {
        String langcode = Region.getLangCode(Region.ID);
        String splitStr = "@#$*&@#";
        String fmt = pp.getFormattedAddress(langcode);
        String ad1 = "", ad2 = "", ad3 = "", zipcode = "";
        String address1 = "", address2 = "";
        List<String> result = new ArrayList<>();


        ad1 = pp.GetAdmin1();
        ad2 = pp.GetAdmin2();
        ad3 = pp.GetAdmin3();
        zipcode = pp.getZipcode();

        address1 = fmt.replace(ad1, "");
        address1 = address1.replace(ad2, "");
        address1 = address1.replace(ad3, "");
        address1 = address1.replace(zipcode, "");

        List<String> ad4List = new ArrayList<>();
        List<String> ad5List = new ArrayList<>();
        List<String> placeList = new ArrayList<>();
        List<String> jalanList = new ArrayList<>();
        List<String> gangList = new ArrayList<>();
        List<String> houseNumberList = new ArrayList<>();
        List<String> rtList = new ArrayList<>();
        List<String> rwList = new ArrayList<>();
        List<String> blockList = new ArrayList<>();
        List<String> unitList = new ArrayList<>();
        List<String> floorList = new ArrayList<>();
        List<String> roomList = new ArrayList<>();

//      prepared
//        if (pp.getExtra_info().get("ner_result_json") != null) {
        ad4List.add(pp.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue());
        ad5List.add(pp.getAdmin_info().getAdmin_division().getAdmin_division_5().getValue());
        placeList.add(pp.getPoiName(langcode));
        jalanList.add(pp.GetJalanName() + " " + pp.GetJalanNum());
        gangList.add(pp.GetGangName() + " " + pp.GetGangNum());
        houseNumberList.add(pp.getHouseNumber());
        rtList.add(pp.GetRT());
        rwList.add(pp.GetRW());
        blockList.add(pp.getArea("area_1", langcode));
        unitList.add("");
        floorList.add(pp.GetTHFloorNumber());
        roomList.add(pp.getRoomNumber());

        address2 = ad1 + splitStr
                + ad2 + splitStr
                + ad3 + splitStr
                + zipcode + splitStr
                + String.join(" ", ad4List).toLowerCase() + splitStr
                + String.join(" ", ad5List).toLowerCase() + splitStr
                + String.join(" ", placeList).toLowerCase() + splitStr
                + String.join(" ", jalanList).toLowerCase() + splitStr
                + String.join(" ", gangList).toLowerCase() + splitStr
                + String.join(" ", houseNumberList).toLowerCase() + splitStr
                + String.join(" ", rtList).toLowerCase() + splitStr
                + String.join(" ", rwList).toLowerCase() + splitStr
                + String.join(" ", blockList).toLowerCase() + splitStr
                + String.join(" ", unitList).toLowerCase() + splitStr
                + String.join(" ", floorList).toLowerCase() + splitStr
                + String.join(" ", roomList).toLowerCase();

        result.add(address1);
        result.add(address2);
        return result;
    }

    public static List<String> prepareInputFromPPForID2(PPSchema pp, TraceMsg traceMsg) {
        String langcode = Region.getLangCode(Region.ID);
        String splitStr = "@#$*&@#";
        String fmt = pp.getFormattedAddress(langcode);
        String pfmt = pp.getPartialFormattedAddress(langcode);
        String ad1 = "", ad2 = "", ad3 = "", ad4 = "", ad5 = "", zipcode = "";
        String address1 = "", address2 = "";
        List<String> result = new ArrayList<>();


        ad1 = pp.GetAdmin1();
        ad2 = pp.GetAdmin2();
        ad3 = pp.GetAdmin3();
        ad4 = pp.GetAdmin4();
        ad5 = pp.GetAdmin5();
        zipcode = pp.getZipcode();

        address1 = pfmt.replace(ad1, "");
        address1 = address1.replace(ad2, "");
        address1 = address1.replace(ad3, "");
        address1 = address1.replace(zipcode, "");

        List<String> ad4List = new ArrayList<>();
        List<String> ad5List = new ArrayList<>();
        List<String> placeList = new ArrayList<>();
        List<String> jalanList = new ArrayList<>();
        List<String> gangList = new ArrayList<>();
        List<String> houseNumberList = new ArrayList<>();
        List<String> rtList = new ArrayList<>();
        List<String> rwList = new ArrayList<>();
        List<String> blockList = new ArrayList<>();
        List<String> unitList = new ArrayList<>();
        List<String> floorList = new ArrayList<>();
        List<String> roomList = new ArrayList<>();

//        if (ad4.length() > 0) {
//            ad4List.add(ad4);
//        }
//        if (ad5.length() > 0) {
//            ad5List.add(ad5);
//        }

//      prepared
        if (pp.getExtra_info().get("fmt_ner_result_json") != null) {
            NerSchema.Result nerResult = GsonUtil.GsonToBean(pp.getExtra_info().get("fmt_ner_result_json"), NerSchema.Result.class);
            if (nerResult.getEntities() != null && nerResult.getEntities().size() > 0) {
                for (NerSchema.Entity entity: nerResult.getEntities()) {
                    if ("admin_division_4".equals(entity.getType())) {
                        ad4List.add(entity.getTarget_value());
                    }
                    if ("admin_division_5".equals(entity.getType())) {
                        ad5List.add(entity.getTarget_value());
                    }
                    if ("place_name".equals(entity.getType())) {
                        placeList.add(entity.getTarget_value());
                    }
                    if ("jalan".equals(entity.getType())) {
                        jalanList.add(entity.getTarget_value());
                    }
                    if ("gang".equals(entity.getType())) {
                        gangList.add(entity.getTarget_value());
                    }
                    if ("house_number".equals(entity.getType())) {
                        houseNumberList.add(entity.getTarget_value());
                    }
                    if ("rt".equals(entity.getType())) {
                        rtList.add(entity.getTarget_value());
                    }
                    if ("rw".equals(entity.getType())) {
                        rwList.add(entity.getTarget_value());
                    }
                    if ("block".equals(entity.getType())) {
                        blockList.add(entity.getTarget_value());
                    }
                    if ("unit".equals(entity.getType())) {
                        unitList.add(entity.getTarget_value());
                    }
                    if ("floor".equals(entity.getType())) {
                        floorList.add(entity.getTarget_value());
                    }
                    if ("room".equals(entity.getType())) {
                        roomList.add(entity.getTarget_value());
                    }
                }
            }
        }

        address2 = ad1 + splitStr
                + ad2 + splitStr
                + ad3 + splitStr
                + zipcode + splitStr
                + String.join(" ", ad4List).toLowerCase() + splitStr
                + String.join(" ", ad5List).toLowerCase() + splitStr
                + String.join(" ", placeList).toLowerCase() + splitStr
                + String.join(" ", jalanList).toLowerCase() + splitStr
                + String.join(" ", gangList).toLowerCase() + splitStr
                + String.join(" ", houseNumberList).toLowerCase() + splitStr
                + String.join(" ", rtList).toLowerCase() + splitStr
                + String.join(" ", rwList).toLowerCase() + splitStr
                + String.join(" ", blockList).toLowerCase() + splitStr
                + String.join(" ", unitList).toLowerCase() + splitStr
                + String.join(" ", floorList).toLowerCase() + splitStr
                + String.join(" ", roomList).toLowerCase();

        result.add(address1.toLowerCase());
        result.add(address2.toLowerCase());
        return result;
    }



    public static List<String> prepareInputFromPPForTH(PPSchema pp, TraceMsg traceMsg) {
        String lang_code = Region.getLangCode(Region.TH);
        String splitTag = "@#$*&@#";
        String fmt = pp.getFormattedAddress(lang_code).toLowerCase().trim();
        String ad1 = "", ad2 = "", ad3 = "", zipcode = "";
        String address1 = "", address2 = "";
        List<String> result = new ArrayList<>();


        ad1 = pp.GetAdmin1().toLowerCase().trim();
        ad2 = pp.GetAdmin2().toLowerCase().trim();
        ad3 = pp.GetAdmin3().toLowerCase().trim();
        zipcode = pp.getZipcode();

        address1 = fmt.replace(ad1, "");
        address1 = address1.replace(ad2, "");
        address1 = address1.replace(ad3, "");
        address1 = address1.replace(zipcode, "");

        ad1 = "";
        ad2 = "";
        ad3 = "";
        String placeName = "";
        String streetName = "";
        String streetNum = "";
        String alleyName = "";
        String alleyNum = "";
        String trok = "";
        String village = "";
        String group = "";
        zipcode = "";
        String houseNum = "";
        String buildingNum = "";

        List<String> componentList = new ArrayList<>();

        ad1 = pp.GetAdmin1();
        ad2 = pp.GetAdmin2();
        ad3 = pp.GetAdmin3();
        placeName = pp.GetPoiName(Region.TH);
        streetName = pp.getStreetName("street_1", lang_code);
        streetNum = pp.getStreetNumber("street_1", lang_code);
        alleyName = pp.getStreetName("street_2", lang_code);
        alleyNum = pp.getStreetNumber("street_2", lang_code);
        trok = pp.getStreetValue("street_4", lang_code);
        village = pp.getArea("area_1", lang_code);
        group = pp.getAreaNumber("area_1", lang_code);
        zipcode = pp.getZipcode();
        houseNum = pp.GetHouseNum();
        buildingNum = pp.GetBuildingNumber();


//        这个顺序不能动，很重要
        componentList.add(ad1);
        componentList.add(ad2);
        componentList.add(ad3);
        componentList.add(placeName);
        componentList.add(streetName);
        componentList.add(streetNum);
        componentList.add(alleyName);
        componentList.add(alleyNum);
        componentList.add(trok);
        componentList.add(village);
        componentList.add(group);
        componentList.add(zipcode);
        componentList.add(houseNum);
        componentList.add(buildingNum);

        String  standardisedStr = "";


        standardisedStr += componentList.get(0).toLowerCase() + splitTag;
        standardisedStr += componentList.get(1).toLowerCase() + splitTag;
        standardisedStr += componentList.get(2).toLowerCase() + splitTag;
        standardisedStr += componentList.get(3).toLowerCase() + splitTag;
        standardisedStr += componentList.get(4).toLowerCase() + splitTag;
        standardisedStr += componentList.get(5).toLowerCase() + splitTag;
        standardisedStr += componentList.get(6).toLowerCase() + splitTag;
        standardisedStr += componentList.get(7).toLowerCase() + splitTag;
        standardisedStr += componentList.get(8).toLowerCase() + splitTag;
        standardisedStr += componentList.get(9).toLowerCase() + splitTag;
        standardisedStr += componentList.get(10).toLowerCase() + splitTag;
        standardisedStr += componentList.get(11).toLowerCase() + splitTag;
        standardisedStr += componentList.get(12).toLowerCase() + splitTag;
        standardisedStr += componentList.get(13).toLowerCase();

        address2 = standardisedStr;

        result.add(address1);
        result.add(address2);
        return result;
    }

    public static List<String> prepareInputFromPPForVN(PPSchema pp, TraceMsg traceMsg) {
        String lang_code = Region.getLangCode(Region.VN);
        String splitTag = "@#$*&@#";
        String fmt = pp.getFormattedAddress(lang_code).toLowerCase().trim();
        String ad1 = "", ad2 = "", ad3 = "";
        String address1 = "", address2 = "";
        List<String> result = new ArrayList<>();


        ad1 = pp.GetAdmin1().toLowerCase().trim();
        ad2 = pp.GetAdmin2().toLowerCase().trim();
        ad3 = pp.GetAdmin3().toLowerCase().trim();

        address1 = fmt.replace(ad1, "");
        address1 = address1.replace(ad2, "");
        address1 = address1.replace(ad3, "");

        ad1 = "";
        ad2 = "";
        ad3 = "";
        String floor = "";
        String lot = "";
        String block = "";
        String roomNum = "";
        String group = "";
        String alley = "";
        String street = "";
        String streetName = "";
        String streetNum = "";
        String neighborhood = "";
        String placeName = "";
        String buildingNum = "";
        String houseNum = "";

        String standardisedStr = "";
        List<String> componentList = new ArrayList<>();

        ad1 = pp.GetAdmin1();
        ad2 = pp.GetAdmin2();
        ad3 = pp.GetAdmin3();
        floor = pp.getFloorNumber();
        lot = pp.getArea("area_3", lang_code);
        block = pp.getArea("area_4", lang_code);
        roomNum = pp.getRoomNumber();
        group = pp.getArea("area_2", lang_code);
        alley = pp.getStreetValue("street_2", lang_code);
        street = pp.getStreetValue("street_1", lang_code);
        streetName = pp.getStreetName("street_1", lang_code);
        streetNum = pp.getStreetNumber("street_1", lang_code);
        neighborhood = pp.getArea("area_1", lang_code);
        placeName = pp.GetPoiName(Region.VN);
        buildingNum = pp.GetBuildingNumber();
        houseNum = pp.GetHouseNum();

//        这个顺序不能动，很重要
        componentList.add(ad1);
        componentList.add(ad2);
        componentList.add(ad3);
        componentList.add(floor);
        componentList.add(lot);
        componentList.add(block);
        componentList.add(roomNum);
        componentList.add(group);
        componentList.add(alley);
        componentList.add(street);
        componentList.add(streetName);
        componentList.add(streetNum);
        componentList.add(neighborhood);
        componentList.add(placeName);
        componentList.add(buildingNum);
        componentList.add(houseNum);

        standardisedStr += componentList.get(0).toLowerCase() + splitTag;
        standardisedStr += componentList.get(1).toLowerCase() + splitTag;
        standardisedStr += componentList.get(2).toLowerCase() + splitTag;
        standardisedStr += componentList.get(3).toLowerCase() + splitTag;
        standardisedStr += componentList.get(4).toLowerCase() + splitTag;
        standardisedStr += componentList.get(5).toLowerCase() + splitTag;
        standardisedStr += componentList.get(6).toLowerCase() + splitTag;
        standardisedStr += componentList.get(7).toLowerCase() + splitTag;
        standardisedStr += componentList.get(8).toLowerCase() + splitTag;
        standardisedStr += componentList.get(9).toLowerCase() + splitTag;
        standardisedStr += componentList.get(10).toLowerCase() + splitTag;
        standardisedStr += componentList.get(11).toLowerCase() + splitTag;
        standardisedStr += componentList.get(12).toLowerCase() + splitTag;
        standardisedStr += componentList.get(13).toLowerCase() + splitTag;
        standardisedStr += componentList.get(14).toLowerCase() + splitTag;
        standardisedStr += componentList.get(15).toLowerCase();

        address2 = standardisedStr;

        result.add(address1);
        result.add(address2);
        return result;
    }

    public static List<String> prepareInputFromPPForMY(PPSchema pp, TraceMsg traceMsg) {
        String lang_code = Region.getLangCode(Region.MY);
        String splitTag = "@#$*&@#";
        String fmt = pp.getFormattedAddress(lang_code).toLowerCase().trim();
        String ad1 = "", ad2 = "", ad3 = "", ad4 = "", zipcode = "";
        String address1 = "", address2 = "";
        List<String> result = new ArrayList<>();


        ad1 = pp.GetAdmin1().toLowerCase().trim();
        ad2 = pp.GetAdmin2().toLowerCase().trim();
        ad3 = pp.GetAdmin3().toLowerCase().trim();
        ad4 = pp.GetAdmin4().toLowerCase().trim();
        zipcode = pp.getZipcode().toLowerCase().trim();

        address1 = fmt.replace(ad1, "");
        address1 = address1.replace(ad2, "");
        address1 = address1.replace(ad3, "");
        address1 = address1.replace(ad4, "");
        address1 = address1.replace(zipcode, "");

        ad1 = "";
        ad2 = "";
        ad3 = "";
        ad4 = "";
        String ad5 = "";
        String placeName = "";
        String jalan = "";
        String block = "";
        String houseNum = "";
        String floor = "";
        String roomNum = "";
        String lorong = "";


        String standardisedStr = "";
        List<String> componentList = new ArrayList<>();

        ad1 = pp.GetAdmin1();
        ad2 = pp.GetAdmin2();
        ad3 = pp.GetAdmin3();
        ad4 = pp.GetAdmin4();
        ad5 = pp.getAdmin5();
        zipcode = pp.getZipcode().toLowerCase().trim();
        placeName = pp.GetPoiName(Region.MY);
        jalan = pp.getStreetValue("street_1", lang_code);
        block = pp.getArea("area_1", lang_code);
        houseNum = pp.GetHouseNum();
        floor = pp.getFloorNumber();
        roomNum = pp.getRoomNumber();
        lorong = pp.getStreetValue("street_2", lang_code);


//        这个顺序不能动，很重要
        componentList.add(ad1);
        componentList.add(ad2);
        componentList.add(ad3);
        componentList.add(ad4);
        componentList.add(ad5);
        componentList.add(zipcode);
        componentList.add(placeName);
        componentList.add(jalan);
        componentList.add(block);
        componentList.add(houseNum);
        componentList.add(floor);
        componentList.add(roomNum);
        componentList.add(lorong);


        standardisedStr += componentList.get(0).toLowerCase() + splitTag;
        standardisedStr += componentList.get(1).toLowerCase() + splitTag;
        standardisedStr += componentList.get(2).toLowerCase() + splitTag;
        standardisedStr += componentList.get(3).toLowerCase() + splitTag;
        standardisedStr += componentList.get(4).toLowerCase() + splitTag;
        standardisedStr += componentList.get(5).toLowerCase() + splitTag;
        standardisedStr += componentList.get(6).toLowerCase() + splitTag;
        standardisedStr += componentList.get(7).toLowerCase() + splitTag;
        standardisedStr += componentList.get(8).toLowerCase() + splitTag;
        standardisedStr += componentList.get(9).toLowerCase() + splitTag;
        standardisedStr += componentList.get(10).toLowerCase() + splitTag;
        standardisedStr += componentList.get(11).toLowerCase() + splitTag;
        standardisedStr += componentList.get(12).toLowerCase();

        address2 = standardisedStr;

        result.add(address1);
        result.add(address2);
        return result;
    }

    public static List<String> prepareInputFromPPForPH(PPSchema pp, TraceMsg traceMsg) {
        String lang_code = Region.getLangCode(Region.PH);
        String splitTag = "@#$*&@#";
        String fmt = pp.getFormattedAddress(lang_code).toLowerCase().trim();
        String ad1 = "", ad2 = "", ad3 = "", ad4 = "", zipcode = "";
        String address1 = "", address2 = "";
        List<String> result = new ArrayList<>();


        ad1 = pp.GetAdmin1().toLowerCase().trim();
        ad2 = pp.GetAdmin2().toLowerCase().trim();
        ad3 = pp.GetAdmin3().toLowerCase().trim();
        ad4 = pp.GetAdmin4().toLowerCase().trim();
        zipcode = pp.getZipcode();

        address1 = fmt.replace(ad4, "");
        address1 = address1.replace(ad3, "");
        address1 = address1.replace(ad2, "");
        address1 = address1.replace(ad1, "");
        address1 = address1.replace(zipcode, "");

        ad1 = "";
        ad2 = "";
        ad3 = "";
        ad4 = "";
        String placeName = "";
        String street = "";
        String streetNum = "";
        String neighbourhoodName = "";
        zipcode = "";
        String houseNum = "";
        String block = "";

        List<String> componentList = new ArrayList<>();

        ad1 = pp.GetAdmin1();
        ad2 = pp.GetAdmin2();
        ad3 = pp.GetAdmin3();
        ad4 = pp.GetAdmin4();
        placeName = pp.GetPoiName(Region.PH);
        street = pp.getStreetName("street_1", lang_code);
        streetNum = pp.getStreetNumber("street_1", lang_code);

        String zone = "", purok = "", sub_district = "";
        zone = pp.getArea("area_3", lang_code);
        purok = pp.getArea("area_2", lang_code);
        sub_district = pp.getArea("area_1", lang_code);
        if (zone == null) {zone = "";}
        if (purok == null) {purok = "";}
        if (sub_district == null) {sub_district = "";}
        neighbourhoodName = zone + " " + purok + " " + sub_district;

        zipcode = pp.getZipcode();
        houseNum = pp.getHouseNumber();
        block = pp.getArea("area_4", lang_code);


//        这个顺序不能动，很重要
        componentList.add(ad1);
        componentList.add(ad2);
        componentList.add(ad3);
        componentList.add(ad4);
        componentList.add(placeName);
        componentList.add(street);
        componentList.add(streetNum);
        componentList.add(neighbourhoodName);
        componentList.add(zipcode);
        componentList.add(houseNum);
        componentList.add(block);

        String  standardisedStr = "";


        standardisedStr += componentList.get(0).toLowerCase() + splitTag;
        standardisedStr += componentList.get(1).toLowerCase() + splitTag;
        standardisedStr += componentList.get(2).toLowerCase() + splitTag;
        standardisedStr += componentList.get(3).toLowerCase() + splitTag;
        standardisedStr += componentList.get(4).toLowerCase() + splitTag;
        standardisedStr += componentList.get(5).toLowerCase() + splitTag;
        standardisedStr += componentList.get(6).toLowerCase() + splitTag;
        standardisedStr += componentList.get(7).toLowerCase() + splitTag;
        standardisedStr += componentList.get(8).toLowerCase() + splitTag;
        standardisedStr += componentList.get(9).toLowerCase() + splitTag;
        standardisedStr += componentList.get(10).toLowerCase() + splitTag;

        address2 = standardisedStr;

        result.add(address1);
        result.add(address2);
        return result;
    }
}
