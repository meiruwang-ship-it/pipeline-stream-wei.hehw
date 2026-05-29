package com.shopee.map.standardization;


import com.shopee.map.schema.Index2PPSchema;
import com.shopee.map.schema.MQSchema;
import com.shopee.map.utils.GsonUtil;
import java.io.*;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;

public class CoreTest {


    public static void main(String[] args) {



//        // merge
//        String msg = "{\"ods_id\":\"1049359541159854080\",\"source\":\"operation\",\"messageType\":\"merge\",\"debugInfo\":{\"trace_id\":\"0f482c17-3626-4a3a-bda1-fb2c07e346b3\",\"source\":\"operation\"}}";
//        InputMessage inputMessage = InputMessage.InputMessageNew(msg);
//        System.out.println("main test:" + inputMessage);
//
//        MQSchema mq = Core.processPP(inputMessage);
//
//        System.out.println("main mq:" + GsonUtil.BeanToJson(mq));

        // split
//        String msg = "{\"ods_id\":\"1049359326155636736\",\"source\":\"operation\",\"messageType\":\"split\",\"debugInfo\":{\"trace_id\":\"ea2d4159-62fa-4c04-8103-97e02d6a0704\",\"source\":\"operation\"}}";
//        InputMessage inputMessage = InputMessage.InputMessageNew(msg);
//        System.out.println("main test:" + inputMessage);
//
//        MQSchema mq = Core.processPP(inputMessage);
//
//        System.out.println("main mq:" + GsonUtil.BeanToJson(mq));

//        // new hot fix
//        String msg = "{\"ods_id\":\"1048186436404117504\",\"source\":\"hot fix\",\"messageType\":\"hot_fix_new\",\"debugInfo\":{\"trace_id\":\"2f0af961-591f-45d1-88f7-2cc0ac945cc3\",\"source\":\"hot fix\"}}";
//        InputMessage inputMessage = InputMessage.InputMessageNew(msg);
//        System.out.println("main test:" + inputMessage);
//
//        MQSchema mq = Core.processPP(inputMessage);
//
//        System.out.println("main mq:" + GsonUtil.BeanToJson(mq));

//        // update hot fix
//        String msg = "{\"ods_id\":\"1048185729349320704\",\"source\":\"hot fix\",\"messageType\":\"hot_fix_update\",\"debugInfo\":{\"trace_id\":\"a28e951b-4cba-478a-8bf1-472a132dd97f\",\"source\":\"hot fix\"}}";
//        InputMessage inputMessage = InputMessage.InputMessageNew(msg);
//        System.out.println("main test:" + inputMessage);
//
//        MQSchema mq = Core.processPP(inputMessage);
//
//        System.out.println("main mq:" + GsonUtil.BeanToJson(mq));

//        // delete hot fix
//        String msg = "{\"ods_id\":\"1048312596169490432\",\"source\":\"hot fix\",\"messageType\":\"hot_fix_delete\",\"debugInfo\":{\"trace_id\":\"ac6d0853-6606-468d-9387-0b3500f0f60d\",\"source\":\"hot fix\"}}";
//        InputMessage inputMessage = InputMessage.InputMessageNew(msg);
//        System.out.println("main test:" + inputMessage);
//
//        MQSchema mq = Core.processPP(inputMessage);
//
//        System.out.println("main mq:" + GsonUtil.BeanToJson(mq));


//        PPSchema pp = PPHbase.getPP("1048271276600197120");
//        System.out.println("pp:" + pp);
//
//        List<String> ppidList = new ArrayList<>();
//        ppidList.add("1047822153547776000");
//        ppidList.add("1048308476889006080");
//
//        Index2PPSchema index2PPSchema = new Index2PPSchema("PDEs6jVKB20ID", ppidList);
//        PPHbase.setIndexPPIDMapping("PDEs6jVKB20ID", index2PPSchema);



//        String msg_tomtom = "{\"ods_id\":\"000049443300-2800-0000-0000009cad2c\",\"source\":\"tomtom\",\"messageType\":\"update\",\"debugInfo\":{\"trace_id\":\"81a58a9a-7be5-40d4-a1f3-447bbc67294c\",\"source\":\"tomtom\"}}";
//        String msg_here = "{\"ods_id\":\"2a41b091-c016-43d0-9e74-0df2d67cecd7\",\"source\":\"here\",\"messageType\":\"new_poi\",\"debugInfo\":{\"trace_id\":\"91250f89-7117-41f4-b832-58b25d4154aa\",\"source\":\"here\"}}";
        String msg_datamining = "{\"ods_id\":\"1666232274_2022-08-0500000D052N\",\"source\":\"data_mining\",\"messageType\":\"new_poi\",\"debugInfo\":{\"source\":\"data_mining\",\"trace_id\":\"5f2fb1d6-acbe-442b-aeba-0e419a023530\",\"version\":\"20221221\"},\"priority\":\"low\"}";
//
//        System.out.println("msg_tomtom开始测试：");
//        Core.processPP(InputMessage.InputMessageNew(msg_tomtom));
//        System.out.println("msg_here开始测试：");
//        Core.processPP(InputMessage.InputMessageNew(msg_here));
        System.out.println("msg_datamining开始测试：");


    }

//    public static void main(String[] args) {
//        try {
//            HttpResponse<String> response = Unirest.post("http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner/api/process")
//                    .header("Content-Type", "application/json")
//                    .body("{\n    \"data\": \"jalan sumber mlaten rt 05 rw 13 kalirejo lawang malang\",\n    \"existing_entities\": {\n        \"admin_division_1\": \"JAWA BARAT\",\n        \"admin_division_2\": \"KAB. MALANG\",\n        \"admin_division_3\": \"LAWANG\"\n    }\n}")
//                    .asString();
//
//            System.out.println("fuck" + response.getBody());
//
//
//        } catch (Exception e) {
//            System.out.println(e);
//        }
//    }
//    public static void main(String[] args) {
//        try {
//            NerSchema.ExistingEntities existingEntities = new NerSchema.ExistingEntities(
//                    "JAWA BARAT",
//                    "KAB. MALANG",
//                    "LAWANG"
//            );
//            NerSchema.NerInput nerInput = new NerSchema.NerInput(
//                    "jalan sumber mlaten rt 05 rw 13 kalirejo lawang malang",
//                    existingEntities
//            );
//
//            NerSchema.NerOutput output = NerUtil.Ner(nerInput);
//
//            System.out.println(output);
//
//        } catch (Exception e) {
//            System.out.println(e);
//        }
//    }


//    public static void main(String[] args) {
//        try {
////            ODSPPMappingSchema m = PPHbase.getODSPPMapping("71970_1673869");
////            System.out.println(m);
//
//            String pp = PPHbaseStandardization.getPP("1047111419566227456");
//            System.out.println(pp);
//
//
//        } catch (Exception e) {
//            System.out.println(e.toString());
//        }
//    }

//    public static void main(String[] args) {
//        try {
//            RgcUtil.RgcInput rgcInput = new RgcUtil.RgcInput();
//            rgcInput.setCountry("ID");
//            rgcInput.setLang("en");
//            rgcInput.setDivision_level(3);
//            rgcInput.setRequest_type(1);
//            rgcInput.setUse_case("be.map.rgc_admin");
//            rgcInput.setLon(107.6144342);
//            rgcInput.setLat(-6.9431072);
//
//            RgcUtil.RgcOutPut rgcOutPut = RgcUtil.Rgc(rgcInput);
//
//            System.out.println("rgcOutPut:" + rgcOutPut);
//
//        } catch (Exception e) {
//            System.out.println(e.toString());
//        }
//    }

//    public static void main(String[] args) throws UnsupportedEncodingException {
//        InputStream is = Thread.currentThread().getContextClassLoader().getResourceAsStream("std.json");
//        BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
//
//        List<com.shopee.map.standardization.InputMessage> rs = new ArrayList<>();
//        Type type = new TypeToken<ArrayList<com.shopee.map.standardization.InputMessage>>() {}.getType();
//        rs = new Gson().fromJson(br, type);
//
//
//        List<MQSchema> msgInfoList = new ArrayList<>();
//        for (com.shopee.map.standardization.InputMessage msg: rs) {
//            MQSchema msgInfo = Core.processPP(msg);
//            msgInfoList.add(msgInfo);
////            break;
//        }
//
//        String path = "after_std.json";
//        try (PrintWriter out = new PrintWriter(new FileWriter(path))) {
//            Gson gson = new Gson();
//            String jsonString = gson.toJson(msgInfoList);
//            System.out.println(jsonString);
//            out.write(jsonString);
//        } catch (Exception e) {
//            e.printStackTrace();
//        }
//    }

}
