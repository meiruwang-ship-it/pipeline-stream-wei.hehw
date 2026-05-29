package com.shopee.map.utils;

import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;


public class MilvusUtilTest {

    public static void main(String[] args) {
    }

    @Test
    void testSearch() {
        String s = "[0.1811700016260147,1.4965100288391113,1.6986299753189087,-2.878469944000244,1.339769959449768,-0.6342700123786926,0.6870700120925903,0.9005399942398071,0.7806599736213684,2.1748499870300293,0.040130000561475754,-0.11438000202178955,-0.14361999928951263,-1.032349944114685,1.7059799432754517,1.33010995388031,0.9297400116920471,-0.2487100064754486,0.5091500282287598,-1.9052300453186035,1.0419700145721436,-0.28863999247550964,-0.5580199956893921,-0.9208999872207642,-2.289340019226074,-0.1768600046634674,-0.6309800148010254,0.08606000244617462,-1.0522700548171997,1.067370057106018,0.02745000086724758,-0.2593199908733368,1.8914799690246582,1.3150700330734253,1.1677299737930298,-1.370460033416748,-1.4869699478149414,1.374709963798523,-0.03692999854683876,-0.6843400001525879,1.1224600076675415,0.9346500039100647,1.787969946861267,-3.5618600845336914,0.12140999734401703,0.48611998558044434,-1.7819499969482422,-2.153059959411621,0.5310400128364563,0.4849399924278259,0.11924000084400177,0.5771300196647644,1.2393100261688232,0.5839999914169312,1.1693400144577026,-0.36754998564720154,-0.5948500037193298,-0.5717399716377258,-1.1292999982833862,1.4404799938201904,0.78684002161026,-0.5938799977302551,0.5676400065422058,-0.5584099888801575]";
        List<Float> vector = GsonUtil.GsonToBean(s, List.class);
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        HashMap<String, String> ret = MilvusUtil.search("ID", vector, "Ujung", traceMsg, true);
        System.out.println(ret);
    }

    @Test
    void test_upsert() {
        String j = "{\n" +
                "\t\"pp_id\": \"61ID982EdpskMYvvWa\",\n" +
                "\t\"is_deleted\": false,\n" +
                "\t\"place_type\": 1,\n" +
                "\t\"extra_info\": {\n" +
                "\t\t\"raw_addr_admin\": \"Jl. Balai Rakyat Terusan II, RT.8/RW.3, Tugu Selatan, Jakarta Utara, Daerah Khusus Ibukota Jakarta, Indonesia Kota Jakarta Utara Dki Jakarta\",\n" +
                "\t\t\"admin_division_1\": \"DKI JAKARTA\",\n" +
                "\t\t\"pp_vector_list_json\": \"[-0.17822266,0.19750977,-0.5649414,-0.8989258,0.6972656,-1.5908203,0.34814453,2.0800781,0.75683594,1.7578125,1.4863281,0.7324219,0.7993164,0.012207031,0.21240234,1.2705078,1.40625,-0.34033203,0.7080078,-2.0390625,0.021606445,-1.0146484,-1.1767578,0.88134766,-1.9082031,-0.18017578,0.16113281,-0.69140625,0.030273438,1.2382812,-1.1259766,-0.18408203,0.8623047,1.7753906,-0.51416016,-2.1738281,-2.5039062,1.28125,-0.7763672,0.071777344,1.0722656,0.74902344,2.1074219,-2.2695312,-0.17211914,-1.3066406,-0.8417969,-1.4160156,0.91552734,-0.9277344,-0.65527344,0.69628906,0.89501953,0.17602539,-0.04699707,-0.5996094,-0.72314453,-1.1210938,-0.77246094,1.4697266,1.6191406,-0.9975586,1.1035156,-1.0439453]\",\n" +
                "\t\t\"ner_result_json\": \"{\\\"entities\\\":[{\\\"type\\\":\\\"admin_division_1\\\",\\\"target_value\\\":\\\"DKI JAKARTA\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_2\\\",\\\"target_value\\\":\\\"KOTA JAKARTA UTARA\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"admin_division_3\\\",\\\"target_value\\\":\\\"KOJA\\\",\\\"confidence\\\":1.0,\\\"start\\\":-1,\\\"end\\\":-1,\\\"source\\\":\\\"input\\\"},{\\\"type\\\":\\\"rt\\\",\\\"target_value\\\":\\\"8\\\",\\\"original_value\\\":\\\"8\\\",\\\"confidence\\\":0.9,\\\"start\\\":7,\\\"end\\\":8,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"rw\\\",\\\"target_value\\\":\\\"3\\\",\\\"original_value\\\":\\\"3\\\",\\\"confidence\\\":0.9,\\\"start\\\":9,\\\"end\\\":10,\\\"source\\\":\\\"regex\\\"},{\\\"type\\\":\\\"admin_division_4\\\",\\\"target_value\\\":\\\"tugu selatan\\\",\\\"original_value\\\":\\\"tugu selatan\\\",\\\"confidence\\\":0.8,\\\"start\\\":11,\\\"end\\\":13,\\\"source\\\":\\\"model\\\"},{\\\"type\\\":\\\"jalan\\\",\\\"target_value\\\":\\\"jalan balai rakyat terusan 2\\\",\\\"original_value\\\":\\\"jalan balai rakyat terusan ii\\\",\\\"confidence\\\":0.9,\\\"start\\\":0,\\\"end\\\":5,\\\"source\\\":\\\"model\\\"}],\\\"formatted_address\\\":\\\"Jalan Balai Rakyat Terusan 2, RT.8/RW.3, Tugu Selatan, Koja, Kota Jakarta Utara, Dki Jakarta, Indonesia\\\",\\\"rest_info\\\":[[\\\"rt\\\",6.0],[\\\"rw\\\",8.0],[\\\"jakarta\\\",14.0],[\\\"utara\\\",15.0],[\\\"daerah\\\",17.0],[\\\"khusus\\\",18.0],[\\\"ibukota\\\",19.0],[\\\"jakarta\\\",20.0],[\\\"indonesia\\\",22.0]]}\",\n" +
                "\t\t\"es_recall_num\": \"10\",\n" +
                "\t\t\"es_index\": \"map_pipeline_index_vn\",\n" +
                "\t\t\"ods_id\": \"Em1KbC4gQmFsYWkgUmFreWF0IFRlcnVzYW4gSUksIFJULjgvUlcuMywgVHVndSBTZWxhdGFuLCBKYWthcnRhIFV0YXJhLCBEYWVyYWggS2h1c3VzIElidWtvdGEgSmFrYXJ0YSwgSW5kb25lc2lhIi4qLAoUChIJLbaBxaqKaS4RTXsr3IMjxfoSFAoSCVkyAsZU9WkuEaZwxUumfMJ7\",\n" +
                "\t\t\"parsed_ner_result\": \"{}\",\n" +
                "\t\t\"admin_division_4\": \"\",\n" +
                "\t\t\"admin_division_2\": \"KOTA JAKARTA UTARA\",\n" +
                "\t\t\"admin_division_3\": \"KOJA\",\n" +
                "\t\t\"raw_address\": \"Jl. Balai Rakyat Terusan II, RT.8/RW.3, Tugu Selatan, Jakarta Utara, Daerah Khusus Ibukota Jakarta, Indonesia\"\n" +
                "\t},\n" +
                "\t\"common_info\": {\n" +
                "\t\t\"confidence\": 0,\n" +
                "\t\t\"copyright\": true,\n" +
                "\t\t\"source_name\": \"statistics\",\n" +
                "\t\t\"source_version\": \"test_20240603-1046\"\n" +
                "\t},\n" +
                "\t\"poi_info\": {\n" +
                "\t\t\"name_info\": {\n" +
                "\t\t\t\"name\": {\n" +
                "\t\t\t\t\"id\": \"\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"alias_name\": []\n" +
                "\t\t},\n" +
                "\t\t\"category\": {\n" +
                "\t\t\t\"value\": \"\",\n" +
                "\t\t\t\"code\": \"\"\n" +
                "\t\t}\n" +
                "\t},\n" +
                "\t\"address_info\": {\n" +
                "\t\t\"formatted_address\": {\n" +
                "\t\t\t\"id\": \"Jalan Balai Rakyat Terusan II, RT.8/RW.3, Tugu Selatan, Koja, Kota Jakarta Utara, Dki Jakarta, Indonesia\"\n" +
                "\t\t},\n" +
                "\t\t\"partial_formatted_address\": {\n" +
                "\t\t\t\"id\": \"Jalan Balai Rakyat Terusan II, RT.8/RW.3, Tugu Selatan\"\n" +
                "\t\t},\n" +
                "\t\t\"alias_formatted_address\": [],\n" +
                "\t\t\"address_component\": {\n" +
                "\t\t\t\"area_info\": {\n" +
                "\t\t\t\t\"area_1\": {\n" +
                "\t\t\t\t\t\"id\": {\n" +
                "\t\t\t\t\t\t\"value\": \"3\",\n" +
                "\t\t\t\t\t\t\"lang_code\": \"id\",\n" +
                "\t\t\t\t\t\t\"area_number\": \"\",\n" +
                "\t\t\t\t\t\t\"tag\": \"rw\"\n" +
                "\t\t\t\t\t}\n" +
                "\t\t\t\t},\n" +
                "\t\t\t\t\"area_3\": {\n" +
                "\t\t\t\t\t\"id\": {\n" +
                "\t\t\t\t\t\t\"value\": \"\",\n" +
                "\t\t\t\t\t\t\"lang_code\": \"id\",\n" +
                "\t\t\t\t\t\t\"area_number\": \"\",\n" +
                "\t\t\t\t\t\t\"tag\": \"block\"\n" +
                "\t\t\t\t\t}\n" +
                "\t\t\t\t},\n" +
                "\t\t\t\t\"area_2\": {\n" +
                "\t\t\t\t\t\"id\": {\n" +
                "\t\t\t\t\t\t\"value\": \"8\",\n" +
                "\t\t\t\t\t\t\"lang_code\": \"id\",\n" +
                "\t\t\t\t\t\t\"area_number\": \"\",\n" +
                "\t\t\t\t\t\t\"tag\": \"rt\"\n" +
                "\t\t\t\t\t}\n" +
                "\t\t\t\t}\n" +
                "\t\t\t},\n" +
                "\t\t\t\"street_info\": {\n" +
                "\t\t\t\t\"street_1\": {\n" +
                "\t\t\t\t\t\"id\": {\n" +
                "\t\t\t\t\t\t\"street_name\": \"Jalan Balai Rakyat Terusan\",\n" +
                "\t\t\t\t\t\t\"lang_code\": \"id\",\n" +
                "\t\t\t\t\t\t\"street_number\": \"II\",\n" +
                "\t\t\t\t\t\t\"tag\": \"jalan\",\n" +
                "\t\t\t\t\t\t\"value\": \"Jalan Balai Rakyat Terusan II\"\n" +
                "\t\t\t\t\t}\n" +
                "\t\t\t\t},\n" +
                "\t\t\t\t\"street_2\": {\n" +
                "\t\t\t\t\t\"id\": {\n" +
                "\t\t\t\t\t\t\"street_name\": \"\",\n" +
                "\t\t\t\t\t\t\"lang_code\": \"id\",\n" +
                "\t\t\t\t\t\t\"street_number\": \"\",\n" +
                "\t\t\t\t\t\t\"tag\": \"gang\",\n" +
                "\t\t\t\t\t\t\"value\": \"\"\n" +
                "\t\t\t\t\t}\n" +
                "\t\t\t\t}\n" +
                "\t\t\t},\n" +
                "\t\t\t\"building_number\": \"\",\n" +
                "\t\t\t\"house_number\": \"\",\n" +
                "\t\t\t\"floor_number\": \"\",\n" +
                "\t\t\t\"room_number\": \"\",\n" +
                "\t\t\t\"others\": {}\n" +
                "\t\t},\n" +
                "\t\t\"raw_address\": [{\n" +
                "\t\t\t\"value\": \"Jl. Balai Rakyat Terusan II, RT.8/RW.3, Tugu Selatan, Jakarta Utara, Daerah Khusus Ibukota Jakarta, Indonesia\",\n" +
                "\t\t\t\"lang_code\": \"id\"\n" +
                "\t\t}]\n" +
                "\t},\n" +
                "\t\"admin_info\": {\n" +
                "\t\t\"zipcode\": [\"\"],\n" +
                "\t\t\"admin_division\": {\n" +
                "\t\t\t\"region\": \"ID\",\n" +
                "\t\t\t\"admin_division_1\": {\n" +
                "\t\t\t\t\"value\": \"Dki Jakarta\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_2\": {\n" +
                "\t\t\t\t\"value\": \"Kota Jakarta Utara\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_3\": {\n" +
                "\t\t\t\t\"value\": \"Koja\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_4\": {\n" +
                "\t\t\t\t\"value\": \"Tugu Selatan\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_5\": {\n" +
                "\t\t\t\t\"value\": \"\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_6\": {\n" +
                "\t\t\t\t\"value\": \"\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_7\": {\n" +
                "\t\t\t\t\"value\": \"\"\n" +
                "\t\t\t},\n" +
                "\t\t\t\"admin_division_8\": {\n" +
                "\t\t\t\t\"value\": \"\"\n" +
                "\t\t\t}\n" +
                "\t\t}\n" +
                "\t},\n" +
                "\t\"location_info\": {\n" +
                "\t\t\"center\": {\n" +
                "\t\t\t\"confidence\": 0,\n" +
                "\t\t\t\"lat\": 0.0,\n" +
                "\t\t\t\"lon\": 0.0\n" +
                "\t\t},\n" +
                "\t\t\"geometry\": \"\"\n" +
                "\t},\n" +
                "\t\"debug_info\": {\n" +
                "\t\t\"trace_id\": [\"3486387672358830413\"],\n" +
                "\t\t\"health_check\": [],\n" +
                "\t\t\"ctime\": 1717402096304,\n" +
                "\t\t\"mtime\": 1717402096304,\n" +
                "\t\t\"message_type\": \"statistics\",\n" +
                "\t\t\"version\": \"test_20240603-1046\"\n" +
                "\t}\n" +
                "}";
        PPSchema pp = GsonUtil.GsonToBean(j, PPSchema.class);
        List<Float> vector = GsonUtil.GsonToBean(pp.getExtra_info().get("pp_vector_list_json"), List.class);
        TraceMsg traceMsg = TraceMsg.newStandardizationTraceMsg();
        boolean upsertSucceed = MilvusUtil.upsert("ID", pp.getPp_id(), vector, "", traceMsg, true);
        System.out.println( "upsert succeed: " + upsertSucceed);
        System.out.println("done");
    }

    @Test
    public void testDelete() {
        String id = "00ID$SEP$ID0000000NXM";
        TraceMsg   traceMsg = TraceMsg.newAggregateTraceMsg();
        boolean ret = MilvusUtil.delete("ID", id, traceMsg, true);
        System.out.println("delte result: " + ret);
    }
}