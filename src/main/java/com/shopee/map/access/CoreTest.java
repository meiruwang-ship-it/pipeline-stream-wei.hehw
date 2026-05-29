package com.shopee.map.access;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.shopee.map.fusion.HbaseUtil;
import com.shopee.map.schema.ODSFoodySchemaTH;
import com.shopee.map.schema.ODSHereSchemaVN;
import com.shopee.map.schema.ODSOldIndexSchema;
import com.shopee.map.schema.OperationOdsSchema;
import com.shopee.map.utils.GsonUtil;
import org.junit.jupiter.api.Test;
import com.shopee.map.standardization.PPHbase;

import java.io.*;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;

public class CoreTest {


    public static void main(String[] args) {
        String content_str = "{\n" +
                "\t\"admin1\": \"ha noi city\",\n" +
                "\t\"admin2\": \"nam tu liem\",\n" +
                "\t\"admin3\": \"\",\n" +
                "\t\"cluster_ratio\": \"1.0\",\n" +
                "\t\"complete_time\": \"\",\n" +
                "\t\"id\": \"1b801466e8f6405889cb86f025a4b595\",\n" +
                "\t\"lat\": \"10.7978836218417\",\n" +
                "\t\"lng\": \"106.645347416061\",\n" +
                "\t\"order_id\": \"27886347\",\n" +
                "\t\"raw_address\": \"256 cách mạng tháng 8, phường 13, tân bình, hồ chí minh, việt nam\",\n" +
                "\t\"source\": \"foody_no_aggregate\",\n" +
                "\t\"total_size\": \"1\",\n" +
                "\t\"type\": \"buyer\"\n" +
                "}";
        ODSFoodySchemaTH odsFoodySchemaTH = GsonUtil.GsonToBean(content_str, ODSFoodySchemaTH.class);
        System.out.println("done");

//        String msg = "{\"source\":\"user\",\"version\": \"20221207\",\"content_str\":\"{\\\"_hoodie_comit_time\\\": \\\"20221082531063\\\", \\\"_hoodie_commit_seqno\\\": \\\"20221031082531063_21_1528663\\\", \\\"_hoodie_record_key\\\": \\\"id:71970333,_event.database:shopee_account_address_id_db,_event.table:buyer_address_tab_00000869\\\", \\\"_hoodie_partition_path\\\": \\\"\\\", \\\"_hoodie_file_name\\\": \\\"5d595a02-a27a-47da-b49a-387f3f37ab56-0_21-40517-2599575_20221031082531063.parquet\\\", \\\"_hoodie_event_time\\\": 1667174341000, \\\"_decoded_extinfo\\\": \\\"{\\\\n  \\\\\\\"geoinfo\\\\\\\": \\\\\\\"{\\\\\\\\\\\\\\\"region\\\\\\\\\\\\\\\":{\\\\\\\\\\\\\\\"latitude\\\\\\\\\\\\\\\":-6.9431072,\\\\\\\\\\\\\\\"longitude\\\\\\\\\\\\\\\":107.6144342},\\\\\\\\\\\\\\\"user_verified\\\\\\\\\\\\\\\":false,\\\\\\\\\\\\\\\"user_adjusted\\\\\\\\\\\\\\\":false}\\\\\\\",\\\\n  \\\\\\\"place_id\\\\\\\": \\\\\\\"\\\\\\\",\\\\n  \\\\\\\"client_id\\\\\\\": 102,\\\\n  \\\\\\\"geocache\\\\\\\": {\\\\n  },\\\\n  \\\\\\\"is_invalid\\\\\\\": false,\\\\n  \\\\\\\"validation_rule_version\\\\\\\": 0\\\\n}\\\", \\\"_event\\\": {\\\"type\\\": \\\"update\\\", \\\"ts_ms\\\": 1667174341644, \\\"name\\\": \\\"debezium.898845\\\", \\\"ts\\\": 1667174341, \\\"database\\\": \\\"shopee_account_address_id_db\\\", \\\"table\\\": \\\"buyer_address_tab_00000869\\\", \\\"gtid\\\": \\\"f2c07041-e6cf-11ec-847a-4cd98fa59829:1581759471\\\", \\\"file\\\": \\\"mysql-bin.001103\\\", \\\"position\\\": 1035279358}, \\\"id\\\": 71972340, \\\"userid\\\": 1673869, \\\"name\\\": \\\"pillowfaceid\\\", \\\"phone\\\": \\\"6289609508281\\\", \\\"country\\\": \\\"ID\\\", \\\"state\\\": \\\"JAWA BARAT\\\", \\\"city\\\": \\\"KOTA BANDUNG\\\", \\\"address\\\": \\\"Jln. Kembar Timur 2 No. 8 Bandung\\\\n(PAGAR KUNING, kalau sudah sampai klakson aja ya)\\\", \\\"status\\\": 2, \\\"ctime\\\": 1447373743, \\\"mtime\\\": 1667174341, \\\"zipcode\\\": \\\"40251\\\", \\\"deftime\\\": 1447373743, \\\"full_address\\\": \\\"\\\", \\\"district\\\": \\\"REGOL\\\", \\\"town\\\": \\\"\\\", \\\"logistics_status\\\": 0, \\\"icno\\\": \\\"\\\"}\"}";
//        com.shopee.map.access.InputMessage inputMessage = InputMessage.InputMessageNew(msg);
////        System.out.println(inputMessage);
////
//        List<MsgInfo> msgInfoList = Core.processODS(inputMessage);
////
//        for (MsgInfo msgInfo: msgInfoList) {
//            if (msgInfo != null) {
//                String msgInfoStr = GsonUtil.BeanToJson(msgInfo);
//                System.out.println(msgInfoStr);
//            }
//        }
//
//        // 测试tomtom源
//        try {
//            String msgTomTom = "{\"source\":\"tomtom\",\"content_str\":\"{\\\"id\\\": \\\"000049443300-2800-0000-0000009cad2c\\\", \\\"street_name\\\": \\\"Jalan Babakan Ciparay\\\", \\\"longitude\\\": \\\"107.58441\\\", \\\"latitude\\\": \\\"-6.935207\\\", \\\"house_number\\\": \\\"170\\\", \\\"zipcode\\\": \\\"40223\\\", \\\"admin_division_1\\\": \\\"Jawa Barat\\\", \\\"admin_division_2\\\": \\\"Kota Bandung\\\", \\\"admin_division_3\\\": \\\"Babakan Ciparay\\\", \\\"admin_division_4\\\": \\\"Babakan Ciparay\\\", \\\"rw\\\": null, \\\"rt\\\": null, \\\"block\\\": null, \\\"address\\\": \\\"Jalan Babakan Ciparay, 170, , /\\\", \\\"place_nme\\\": null}\"}";
//            com.shopee.map.access.InputMessage inputMessage = InputMessage.InputMessageNew(msgTomTom);
//            Core.processODS(inputMessage);
////            System.out.println("tomtom成功");
//        } catch (RuntimeException e) {
//            e.printStackTrace();
//        }
//
//        // 测试here源
//        try {
//            String msgHere = "{\"source\":\"here\",\"content_str\":\"{\\\"place_id\\\": \\\"2a41b09-c016-43d0-9e74-0df2d67cecd7\\\", \\\"street_name\\\": \\\"\\\", \\\"longitude\\\": 110.70025, \\\"latitude\\\": -7.61667, \\\"house_number\\\": \\\"\\\", \\\"zipcode\\\": \\\"57471\\\", \\\"admin1\\\": \\\"Jawa Tengah\\\", \\\"admin2\\\": \\\"Klaten\\\", \\\"admin3\\\": \\\"Delanggu\\\", \\\"admin4\\\": NaN, \\\"rw\\\": NaN, \\\"rt\\\": NaN, \\\"block\\\": NaN, \\\"address\\\": \\\",,,\\\", \\\"place_name\\\": \\\"Src ur\\\", \\\"country\\\": \\\"ID\\\"}\"}";
//            com.shopee.map.access.InputMessage inputMessage = InputMessage.InputMessageNew(msgHere);
//            Core.processODS(inputMessage);
////            System.out.println("here成功");
//        } catch (RuntimeException e) {
//            e.printStackTrace();
//        }
//
//
//        // 测试data mining源
//        try {
//            String msgDataMing = "{\"source\":\"data_mining\",\"content_str\":\"{\\\"information_id\\\": \\\"1666232274_2022-08-0500000D052N\\\", \\\"is_deleted\\\": false, \\\"poi_info\\\": {\\\"name_info\\\": {\\\"name\\\": {\\\"id\\\": {\\\"lang_code\\\": \\\"id\\\", \\\"value\\\": \\\"toko dede\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}}, \\\"alias_name\\\": null}, \\\"category\\\": null}, \\\"address_info\\\": {\\\"formatted_address\\\": {\\\"id\\\": {\\\"lang_code\\\": \\\"id\\\", \\\"value\\\": \\\"Toko Dede, Jalan Dipati Unus No. 9, RT.3/RW.9, Cibodas, Cibodas, Kota Tangerang, Banten 15138, Indonesia\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}}, \\\"alias_formatted_address\\\": [{\\\"lang_code\\\": \\\"id\\\", \\\"value\\\": \\\"Toko Dede, Jalan Dipati Unus No. 9, RT.3/RW.9, Cibodas, Kota Tangerang, Banten 15138, Indonesia\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 15}], \\\"partial_formatted_address\\\": {\\\"id\\\": {\\\"lang_code\\\": \\\"id\\\", \\\"value\\\": \\\"Toko Dede, Jalan Dipati Unus No. 9, RT.3/RW.9, Cibodas\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}}, \\\"raw_address\\\": [{\\\"lang_code\\\": \\\"id\\\", \\\"value\\\": \\\"toko dede, jalan dipati unus no.9, rt.3/rw.9, cibodas, cibodas (samping mie ayam)\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}, {\\\"lang_code\\\": \\\"id\\\", \\\"value\\\": \\\"toko dede jl. dipati unus no. 9 rt/rw 03/09\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 15}], \\\"address_component\\\": {\\\"area_info\\\": {\\\"area_1\\\": {\\\"id\\\": {\\\"lang_code\\\": \\\"id\\\", \\\"value\\\": \\\"9\\\", \\\"tag\\\": \\\"rw\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}}, \\\"area_2\\\": {\\\"id\\\": {\\\"lang_code\\\": \\\"id\\\", \\\"value\\\": \\\"3\\\", \\\"tag\\\": \\\"rt\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}}}, \\\"street_info\\\": {\\\"street_1\\\": {\\\"id\\\": {\\\"lang_code\\\": \\\"id\\\", \\\"value\\\": \\\"jalan dipati unus\\\", \\\"street_number\\\": \\\"\\\", \\\"tag\\\": \\\"jalan\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}}}, \\\"building_number\\\": null, \\\"floor_number\\\": null, \\\"room_number\\\": null, \\\"house_number\\\": {\\\"value\\\": \\\"9\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}, \\\"others\\\": null}}, \\\"admin_info\\\": {\\\"zipcode\\\": {\\\"value\\\": \\\"15138\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}, \\\"admin_division\\\": {\\\"admin_division_1\\\": {\\\"value\\\": \\\"Banten\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}, \\\"admin_division_2\\\": {\\\"value\\\": \\\"Kota Tangerang\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}, \\\"admin_division_3\\\": {\\\"value\\\": \\\"Cibodas\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}, \\\"admin_division_4\\\": {\\\"value\\\": \\\"Cibodas\\\", \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 20}, \\\"admin_division_5\\\": null, \\\"admin_division_6\\\": null, \\\"admin_division_7\\\": null, \\\"admin_division_8\\\": null}}, \\\"location_info\\\": {\\\"center\\\": {\\\"latitude\\\": -6.189165115356445, \\\"longitude\\\": 106.60459899902344, \\\"source_version\\\": \\\"2022-08-05\\\", \\\"confidence\\\": 78}, \\\"geometry\\\": null}, \\\"algorithm_version\\\": null, \\\"extra_info\\\": {\\\"DS_source\\\": [\\\"C_cls\\\"], \\\"target_place_id\\\": [\\\"ID00000D052N\\\"], \\\"DS_score\\\": [\\\"1.0\\\"]}, \\\"ctime\\\": 1666232274, \\\"mtime\\\": 1666232274, \\\"place_type\\\": 0, \\\"is_entity\\\": \\\"false\\\"}\"}";
//            com.shopee.map.access.InputMessage inputMessage1 = InputMessage.InputMessageNew(msgDataMing);
//            System.out.println("data_mining:" + inputMessage1);
//            Core.processODS(inputMessage1);
//            System.out.println("data_mining成功");
//
//        } catch (RuntimeException e) {
//            e.printStackTrace();
//        }

        // 测试老母库id
        try {
            String msgOldIndex = "{\"ods_id\":\"0\",\"official_poi_name\":\"\",\"geocoded_level_2\":\"hồ chí minh\",\"geocoded_level_4\":\"quận 4\",\"district\":\"phường 12\",\"geocoded_street_name\":\"đường lê văn linh\",\"address\":\"đường lê văn linh 38, quận 4, việt nam\",\"geocoded_house_number\":\"38\",\"geocoded_routing_latitude\":\"\",\"geocoded_display_latitude\":10.76395,\"geocoded_routing_longitude\":\"\",\"geocoded_display_longitude\":106.70686,\"country\":\"việt nam\",\"ori_source\":\"API\",\"hash_id\":\"-1766417041\",\"unique_id\":\"-1766417041_0\"}";
//            com.shopee.map.access.InputMessage inputMessage1 = InputMessage.InputMessageNew(msgOldIndex);
//            System.out.println("old_master_db:" + inputMessage1);
//            Core.processODS(inputMessage1);
//            System.out.println("old_master_db成功");
            ODSHereSchemaVN tmp = GsonUtil.GsonToBean(msgOldIndex, ODSHereSchemaVN.class);
            System.out.println(GsonUtil.BeanToJson(tmp));



        } catch (RuntimeException e) {
            e.printStackTrace();
        }
//
//        try {
//            HbaseUtil hbaseClient = ODSHbase.getHbaseUtil();
//            AccessConfig config = AccessConfig.getInstance(true);
//
//            String value_tomtom = hbaseClient.getValue(config.hbase_table_ods, "00004944-3300-2800-0000-0000009cad2c_tomtom", "o", "info");
//            String value_here = hbaseClient.getValue(config.hbase_table_ods, "2a41b091-c016-43d0-9e74-0df2d67cecd7_here", "o", "info");
//            String value_dataMining = hbaseClient.getValue(config.hbase_table_ods,"1666232346_2022-08-0510000Q1806_data_mining", "o", "info");
//
//            System.out.println("value_tomtom:" + value_tomtom);
//            System.out.println("value_here:" + value_here);
//            System.out.println("value_dataMining" + value_dataMining);
//        } catch (Exception e) {
//            System.out.println(e);
//        }
//        InputMessage msg = new InputMessage();
//        msg.setSource("google");
//        msg.setContent_str("{\"status\":\"OK\",\"results\":[{\"address_components\":[{\"long_name\":\"ควนมะพร้าว\",\"short_name\":\"ควนมะพร้าว\",\"types\":[\"establishment\",\"point_of_interest\"]},{\"long_name\":\"Tambon Khuan Maphrao\",\"short_name\":\"Tambon Khuan Maphrao\",\"types\":[\"locality\",\"political\"]},{\"long_name\":\"Amphoe Muang Phatthalung\",\"short_name\":\"Amphoe Muang Phatthalung\",\"types\":[\"administrative_area_level_2\",\"political\"]},{\"long_name\":\"Chang Wat Phatthalung\",\"short_name\":\"Chang Wat Phatthalung\",\"types\":[\"administrative_area_level_1\",\"political\"]},{\"long_name\":\"Thailand\",\"short_name\":\"TH\",\"types\":[\"country\",\"political\"]},{\"long_name\":\"93000\",\"short_name\":\"93000\",\"types\":[\"postal_code\"]}],\"formatted_address\":\"ควนมะพร้าว, Tambon Khuan Maphrao, Amphoe Muang Phatthalung, Chang Wat Phatthalung 93000, Thailand\",\"geometry\":{\"location\":{\"lat\":7.590688899999999,\"lng\":100.1143175},\"location_type\":\"GEOMETRIC_CENTER\",\"viewport\":{\"northeast\":{\"lat\":7.592028480291502,\"lng\":100.1156714802915},\"southwest\":{\"lat\":7.589330519708497,\"lng\":100.1129735197085}}},\"place_id\":\"ChIJh_UdHA5jTTARaPHZCKQQsoY\",\"types\":[\"establishment\",\"point_of_interest\"],\"plus_code\":{\"compound_code\":\"H4R7+7P Khuan Maphrao, Mueang Phatthalung District, Phatthalung, Thailand\",\"global_code\":\"6PV2H4R7+7P\"},\"partial_match\":true},{\"address_components\":[{\"long_name\":\"โรงเรียนพัทลุง Phatthalung School\",\"short_name\":\"โรงเรียนพัทลุง Phatthalung School\",\"types\":[\"establishment\",\"point_of_interest\"]},{\"long_name\":\"Tambon Khuha Sawan\",\"short_name\":\"Tambon Khuha Sawan\",\"types\":[\"locality\",\"political\"]},{\"long_name\":\"Amphoe Muang Phatthalung\",\"short_name\":\"Amphoe Muang Phatthalung\",\"types\":[\"administrative_area_level_2\",\"political\"]},{\"long_name\":\"Chang Wat Phatthalung\",\"short_name\":\"Chang Wat Phatthalung\",\"types\":[\"administrative_area_level_1\",\"political\"]},{\"long_name\":\"Thailand\",\"short_name\":\"TH\",\"types\":[\"country\",\"political\"]},{\"long_name\":\"93000\",\"short_name\":\"93000\",\"types\":[\"postal_code\"]}],\"formatted_address\":\"โรงเรียนพัทลุง Phatthalung School, Tambon Khuha Sawan, Amphoe Muang Phatthalung, Chang Wat Phatthalung 93000, Thailand\",\"geometry\":{\"location\":{\"lat\":7.6144584,\"lng\":100.0690957},\"location_type\":\"GEOMETRIC_CENTER\",\"viewport\":{\"northeast\":{\"lat\":7.615842430291502,\"lng\":100.0705935802915},\"southwest\":{\"lat\":7.613144469708497,\"lng\":100.0678956197085}}},\"place_id\":\"ChIJY5jmJnl9TTARfM2gwM3saJU\",\"types\":[\"establishment\",\"lodging\",\"point_of_interest\"],\"partial_match\":true}]} ");
//        Core.processODS(msg);

//        // merge
//        try {
//            String msg = "{\"source\": \"operation\", \"content_str\": \"{\\\"fix_type\\\": 0, \\\"megre_info\\\": {\\\"main_index\\\": \\\"rg4FnZProL1ID\\\", \\\"other_index\\\": \\\"yOc3Ny4EM0ID\\\"}, \\\"split_info\\\": {}, \\\"timestamp\\\": 0}\"}";
//            InputMessage inputMessage = InputMessage.InputMessageNew(msg);
//            List<MsgInfo> msgInfoList = Core.processODS(inputMessage);
//
//            for (MsgInfo msgInfo: msgInfoList) {
//                if (msgInfo != null) {
//                    String msgInfoStr = GsonUtil.BeanToJson(msgInfo);
//                    System.out.println(msgInfoStr);
//                }
//            }
//        } catch (RuntimeException e) {
//            e.printStackTrace();
//        }

        // split
        try {
            String msg = "{\"source\":\"operation\",\"content_str\":\"{\\\"fix_type\\\":1,\\\"split_info\\\":{\\\"index\\\":\\\"feO929G3Uqg1BbYD\\\",\\\"ppid\\\":\\\"f1P7AM5WIgXAjX65\\\"},\\\"timestamp\\\":1683197369}\"}";
            InputMessage inputMessage = InputMessage.InputMessageNew(msg);
            System.out.println("operation:" + inputMessage);
            OperationOdsSchema oper = GsonUtil.GsonToBean(inputMessage.getContent_str(),OperationOdsSchema.class);
            System.out.println(oper);
        } catch (RuntimeException e) {
            e.printStackTrace();
        }

        // 测试 hot fix 源, 删除
//        try {
//            String msg = "{\"source\": \"hot fix\", \"content_str\": \"{\\\"fix_type\\\": 2, \\\"poi_info\\\": {}, \\\"id_info\\\": {\\\"index\\\": \\\"PDEs6jVKB20ID\\\", \\\"ppid\\\": \\\"\\\"}}\"}";
//            InputMessage inputMessage = InputMessage.InputMessageNew(msg);
//            List<MsgInfo> msgInfoList = Core.processODS(inputMessage);
//
//            for (MsgInfo msgInfo: msgInfoList) {
//                if (msgInfo != null) {
//                    String msgInfoStr = GsonUtil.BeanToJson(msgInfo);
//                    System.out.println(msgInfoStr);
//                }
//            }
//        } catch (RuntimeException e) {
//            e.printStackTrace();
//        }


//        // 测试 hot fix 源, 新增
//        try {
//            String msg = "{\"source\": \"hot fix\", \"content_str\": \"{\\\"fix_type\\\": 0, \\\"poi_info\\\": {\\\"index_id\\\": \\\"yOc3Ny4EM0ID\\\", \\\"is_deleted\\\": false, \\\"place_type\\\": 0, \\\"extra_info\\\": {\\\"location_source\\\": \\\"1047822153547776000\\\", \\\"address_source\\\": \\\"1047822153547776000\\\", \\\"poi_source\\\": \\\"1047822153547776000\\\", \\\"completeness_type\\\": \\\"0\\\"}, \\\"common_info\\\": {\\\"confidence\\\": 45, \\\"copyright\\\": true, \\\"source_name\\\": \\\"user\\\"}, \\\"poi_info\\\": {\\\"name_info\\\": {\\\"name\\\": {\\\"id\\\": \\\"kantor camat poros limbung\\\"}, \\\"alias_name\\\": [{\\\"value\\\": \\\"kantor camat poros limbung\\\", \\\"lang_code\\\": \\\"id\\\"}]}, \\\"category\\\": {\\\"value\\\": \\\"\\\", \\\"code\\\": \\\"\\\"}}, \\\"address_info\\\": {\\\"formatted_address\\\": {\\\"id\\\": \\\"Kantor Camat Poros Limbung, Limbung, Manggala, Kota Makassar, Sulawesi Selatan 90241, Indonesia\\\"}, \\\"partial_formatted_address\\\": {\\\"id\\\": \\\"Kantor Camat Poros Limbung, Limbung\\\"}, \\\"alias_formatted_address\\\": [{\\\"value\\\": \\\"Kantor Camat Poros Limbung, Limbung, Manggala, Kota Makassar, Sulawesi Selatan 90241, Indonesia\\\", \\\"lang_code\\\": \\\"id\\\"}], \\\"address_component\\\": {\\\"area_info\\\": {\\\"area_1\\\": {\\\"id\\\": {\\\"value\\\": \\\"\\\", \\\"lang_code\\\": \\\"id\\\", \\\"tag\\\": \\\"rw\\\"}}, \\\"area_3\\\": {\\\"id\\\": {\\\"value\\\": \\\"\\\", \\\"lang_code\\\": \\\"id\\\", \\\"tag\\\": \\\"block\\\"}}, \\\"area_2\\\": {\\\"id\\\": {\\\"value\\\": \\\"\\\", \\\"lang_code\\\": \\\"id\\\", \\\"tag\\\": \\\"rt\\\"}}}, \\\"street_info\\\": {\\\"street_1\\\": {\\\"id\\\": {\\\"value\\\": \\\"\\\", \\\"lang_code\\\": \\\"id\\\", \\\"street_number\\\": \\\"\\\", \\\"tag\\\": \\\"jalan\\\"}}, \\\"street_2\\\": {\\\"id\\\": {\\\"value\\\": \\\"\\\", \\\"lang_code\\\": \\\"id\\\", \\\"street_number\\\": \\\"\\\", \\\"tag\\\": \\\"gang\\\"}}}, \\\"house_number\\\": \\\"\\\", \\\"others\\\": {\\\"formatted_address\\\": \\\"Kantor Camat Poros Limbung, Limbung, Manggala, Kota Makassar, Sulawesi Selatan 90241, Indonesia\\\", \\\"partial_formatted_address\\\": \\\"Kantor Camat Poros Limbung, Limbung\\\"}}, \\\"raw_address\\\": [{\\\"value\\\": \\\"KANTOR CAMAT POROS LIMBUNG GOWA SGM 05 JEMPUT DI JNT LIMBUNG DEKAT ALFAMIDI BARU DEPAN PENJUAL BAKSO PAS SAMPING PENJUAL UBI KAKEK MERAH GOWA GOWA (SGM 05) (LIMBUNG GOWA SGM 05)\\\", \\\"lang_code\\\": \\\"id\\\"}]}, \\\"admin_info\\\": {\\\"zipcode\\\": [\\\"90241\\\"], \\\"admin_division\\\": {\\\"region\\\": \\\"ID\\\", \\\"admin_division_1\\\": {\\\"value\\\": \\\"Sulawesi Selatan\\\"}, \\\"admin_division_2\\\": {\\\"value\\\": \\\"Kota Makassar\\\"}, \\\"admin_division_3\\\": {\\\"value\\\": \\\"Manggala\\\"}, \\\"admin_division_4\\\": {\\\"value\\\": \\\"Limbung\\\"}, \\\"admin_division_5\\\": {\\\"value\\\": \\\"\\\"}, \\\"admin_division_6\\\": {\\\"value\\\": \\\"\\\"}, \\\"admin_division_7\\\": {\\\"value\\\": \\\"\\\"}, \\\"admin_division_8\\\": {\\\"value\\\": \\\"\\\"}}}, \\\"location_info\\\": {\\\"center\\\": {\\\"confidence\\\": 45, \\\"lat\\\": -5.1534537, \\\"lon\\\": 119.4632159}}, \\\"debug_info\\\": {\\\"trace_id\\\": [\\\"1047822153547776000\\\"], \\\"health_check\\\": [], \\\"ctime\\\": 1669861879040, \\\"mtime\\\": 1669861879040, \\\"message_type\\\": []}}, \\\"id_info\\\": {\\\"index\\\": \\\"\\\", \\\"ppid\\\": \\\"\\\"}}\"}";
//            InputMessage inputMessage = InputMessage.InputMessageNew(msg);
//            List<MsgInfo> msgInfoList = Core.processODS(inputMessage);
//
//            for (MsgInfo msgInfo: msgInfoList) {
//                if (msgInfo != null) {
//                    String msgInfoStr = GsonUtil.BeanToJson(msgInfo);
//                    System.out.println(msgInfoStr);
//                }
//            }
//        } catch (RuntimeException e) {
//            e.printStackTrace();
//        }

//        // 测试 hot fix 源, 更新
//        try {
//            String msg = "{\"source\": \"hot fix\", \"content_str\": \"{\\\"fix_type\\\": 1, \\\"poi_info\\\": {\\\"index_id\\\": \\\"yOc3Ny4EM0ID\\\", \\\"is_deleted\\\": false, \\\"place_type\\\": 0, \\\"extra_info\\\": {\\\"location_source\\\": \\\"1047822153547776000\\\", \\\"address_source\\\": \\\"1047822153547776000\\\", \\\"poi_source\\\": \\\"1047822153547776000\\\", \\\"completeness_type\\\": \\\"0\\\"}, \\\"common_info\\\": {\\\"confidence\\\": 45, \\\"copyright\\\": true, \\\"source_name\\\": \\\"user\\\"}, \\\"poi_info\\\": {\\\"name_info\\\": {\\\"name\\\": {\\\"id\\\": \\\"kantor camat poros limbung\\\"}, \\\"alias_name\\\": [{\\\"value\\\": \\\"kantor camat poros limbung\\\", \\\"lang_code\\\": \\\"id\\\"}]}, \\\"category\\\": {\\\"value\\\": \\\"\\\", \\\"code\\\": \\\"\\\"}}, \\\"address_info\\\": {\\\"formatted_address\\\": {\\\"id\\\": \\\"Kantor Camat Poros Limbung, Limbung, Manggala, Kota Makassar, Sulawesi Selatan 90241, Indonesia\\\"}, \\\"partial_formatted_address\\\": {\\\"id\\\": \\\"Kantor Camat Poros Limbung, Limbung\\\"}, \\\"alias_formatted_address\\\": [{\\\"value\\\": \\\"Kantor Camat Poros Limbung, Limbung, Manggala, Kota Makassar, Sulawesi Selatan 90241, Indonesia\\\", \\\"lang_code\\\": \\\"id\\\"}], \\\"address_component\\\": {\\\"area_info\\\": {\\\"area_1\\\": {\\\"id\\\": {\\\"value\\\": \\\"\\\", \\\"lang_code\\\": \\\"id\\\", \\\"tag\\\": \\\"rw\\\"}}, \\\"area_3\\\": {\\\"id\\\": {\\\"value\\\": \\\"\\\", \\\"lang_code\\\": \\\"id\\\", \\\"tag\\\": \\\"block\\\"}}, \\\"area_2\\\": {\\\"id\\\": {\\\"value\\\": \\\"\\\", \\\"lang_code\\\": \\\"id\\\", \\\"tag\\\": \\\"rt\\\"}}}, \\\"street_info\\\": {\\\"street_1\\\": {\\\"id\\\": {\\\"value\\\": \\\"\\\", \\\"lang_code\\\": \\\"id\\\", \\\"street_number\\\": \\\"\\\", \\\"tag\\\": \\\"jalan\\\"}}, \\\"street_2\\\": {\\\"id\\\": {\\\"value\\\": \\\"\\\", \\\"lang_code\\\": \\\"id\\\", \\\"street_number\\\": \\\"\\\", \\\"tag\\\": \\\"gang\\\"}}}, \\\"house_number\\\": \\\"\\\", \\\"others\\\": {\\\"formatted_address\\\": \\\"Kantor Camat Poros Limbung, Limbung, Manggala, Kota Makassar, Sulawesi Selatan 90241, Indonesia\\\", \\\"partial_formatted_address\\\": \\\"Kantor Camat Poros Limbung, Limbung\\\"}}, \\\"raw_address\\\": [{\\\"value\\\": \\\"KANTOR CAMAT POROS LIMBUNG GOWA SGM 05 JEMPUT DI JNT LIMBUNG DEKAT ALFAMIDI BARU DEPAN PENJUAL BAKSO PAS SAMPING PENJUAL UBI KAKEK MERAH GOWA GOWA (SGM 05) (LIMBUNG GOWA SGM 05)\\\", \\\"lang_code\\\": \\\"id\\\"}]}, \\\"admin_info\\\": {\\\"zipcode\\\": [\\\"90241\\\"], \\\"admin_division\\\": {\\\"region\\\": \\\"ID\\\", \\\"admin_division_1\\\": {\\\"value\\\": \\\"Sulawesi Selatan\\\"}, \\\"admin_division_2\\\": {\\\"value\\\": \\\"Kota Makassar\\\"}, \\\"admin_division_3\\\": {\\\"value\\\": \\\"Manggala\\\"}, \\\"admin_division_4\\\": {\\\"value\\\": \\\"Limbung\\\"}, \\\"admin_division_5\\\": {\\\"value\\\": \\\"\\\"}, \\\"admin_division_6\\\": {\\\"value\\\": \\\"\\\"}, \\\"admin_division_7\\\": {\\\"value\\\": \\\"\\\"}, \\\"admin_division_8\\\": {\\\"value\\\": \\\"\\\"}}}, \\\"location_info\\\": {\\\"center\\\": {\\\"confidence\\\": 45, \\\"lat\\\": -5.1534537, \\\"lon\\\": 119.4632159}}, \\\"debug_info\\\": {\\\"trace_id\\\": [\\\"1047822153547776000\\\"], \\\"health_check\\\": [], \\\"ctime\\\": 1669861879040, \\\"mtime\\\": 1669861879040, \\\"message_type\\\": []}}, \\\"id_info\\\": {\\\"index\\\": \\\"yOc3Ny4EM0ID\\\", \\\"ppid\\\": \\\"\\\"}}\"}";
//            InputMessage inputMessage = InputMessage.InputMessageNew(msg);
//            List<MsgInfo> msgInfoList = Core.processODS(inputMessage);
//
//            for (MsgInfo msgInfo: msgInfoList) {
//                if (msgInfo != null) {
//                    String msgInfoStr = GsonUtil.BeanToJson(msgInfo);
//                    System.out.println(msgInfoStr);
//                }
//            }
//        } catch (RuntimeException e) {
//            e.printStackTrace();
//        }

    }

//    public static void main(String[] args) {
//        try {
//            HbaseUtil hbaseClient = Hbase.getHbaseUtil();
//            AccessConfig config = AccessConfig.getInstance(true);
//
//            String value_tomtom = hbaseClient.getValue(config.hbase_table_ods, "00004944-3300-2800-0000-0000009cad2c_tomtom", "o", "info");
//            String value_here = hbaseClient.getValue(config.hbase_table_ods, "2a41b091-c016-43d0-9e74-0df2d67cecd7_here", "o", "info");
//            String value_dataMining = hbaseClient.getValue(config.hbase_table_ods,"1666232346_2022-08-0510000Q1806_data_mining", "o", "info");
//
//            System.out.println("value_tomtom:" + value_tomtom);
//            System.out.println("value_here:" + value_here);
//            System.out.println("value_dataMining" + value_dataMining);
//        } catch (Exception e) {
//            System.out.println(e.toString());
//        }
//    }

//    @Test
//    void getHbase(){
//        String chIJh_udHA5jTTARaPHZCKQQsoY = ODSHbase.getOds("ChIJh_UdHA5jTTARaPHZCKQQsoY_google");
//        System.out.println(chIJh_udHA5jTTARaPHZCKQQsoY);
////        ODSContent odsContent = GsonUtil.GsonToBean(chIJh_udHA5jTTARaPHZCKQQsoY, ODSContent.class);
////        ODSGoogle.ODSGoogleSchema odsGoogleSchema = GsonUtil.GsonToBean(odsContent.getOriginContent(), ODSGoogle.ODSGoogleSchema.class);
////        System.out.println(odsGoogleSchema);
//    }
//
//        public static void main(String[] args) {
//        try {
//            HbaseUtil hbaseClient = ODSHbase.getHbaseUtil();
//            AccessConfig config = AccessConfig.getInstance(true);
//
//            String value_dataMining = hbaseClient.getValue(config.hbase_table_ods,"114326123_768213775_user", "o", "info");
//
//            System.out.println("value_user" + value_dataMining);
//        } catch (Exception e) {
//            System.out.println(e.toString());
//        }
//    }

//    public static void main(String[] args) throws UnsupportedEncodingException {
//        InputStream is = Thread.currentThread().getContextClassLoader().getResourceAsStream("asscess.json");
//        BufferedReader br = new BufferedReader(new InputStreamReader(is, "utf-8"));
//
//        List<InputMessage> rs = new ArrayList<InputMessage>();
//        Type type = new TypeToken<ArrayList<InputMessage>>() {}.getType();
//        rs = new Gson().fromJson(br, type);
//
//
//        List<MsgInfo> msgInfoList = new ArrayList<>();
//        for (InputMessage msg: rs) {
//            MsgInfo msgInfo = Core.processODS(msg);
//            msgInfoList.add(msgInfo);
//        }
//
//        String path = "std.json";
//        try (PrintWriter out = new PrintWriter(new FileWriter(path))) {
//            Gson gson = new Gson();
//            String jsonString = gson.toJson(msgInfoList);
//            System.out.println(jsonString);
//            out.write(jsonString);
//        } catch (Exception e) {
//            e.printStackTrace();
//        }
//
//
//    }

}
