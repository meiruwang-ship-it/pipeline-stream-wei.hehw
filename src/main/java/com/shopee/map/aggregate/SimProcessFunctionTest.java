package com.shopee.map.aggregate;

import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.hadoop.yarn.webapp.hamlet.Hamlet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class SimProcessFunctionTest {

    @Test
    void removeReverseIndexTest() {
//        Map<String, Double> simResult = new HashMap<String, Double>(){};
//        simResult.put("key1", 1.1d);
//        simResult.put("key2", 1.2d);
//        simResult.put("key3", 1.3d);
//        simResult.put("key4", 1.4d);
//        simResult.put("key5", 1.5d);
//
//        ArrayList<String> reverseIndex = new ArrayList<String>();
//        reverseIndex.add("key2");
//        reverseIndex.add("key4");
//
//        SimProcessFunction function = new SimProcessFunction(true);
//        ArrayList<String> removed = function.removeReverseIndex(reverseIndex, simResult);
//        System.out.println(simResult);
//        System.out.println(removed);
    }

    @Test
    void test() {
//        String json = "{\"8kc1AwQNOID\": 1.0, \"bzbhD1Z8bWID\": 1.0, \"1d9uvAaEEYID\": 1.0, \"0V2HyLeRQkID\": 1.0, \"9yBFBYwbaKID\": 1.0, \"yOc3Ny4EM0ID\": 0.0, \"ID00000DBICD\": 0.0, \"ID00000OJUQJ\": 0.0, \"ID0000180WFL\": 0.0, \"ID00000OGSNI\": 0.0, \"ID00000QR19C\": 0.0, \"ID00000GME61\": 0.0, \"ID00001KCF42\": 0.0, \"ID00001OCGY0\": 0.0, \"ID000000PSUB\": 0.0, \"ID0000071X2T\": 0.0, \"ID00000FLZ1Q\": 0.0, \"ID000015LXV8\": 0.0, \"ID0000037AJ0\": 0.0, \"ID00000Y5CI6\": 0.0, \"ID000002773V\": 0.0, \"ID00001OAGKT\": 0.0, \"ID00000SMGQG\": 0.0, \"ID00001AERF7\": 0.0, \"ID00000HUBR2\": 0.0, \"ID00000KKDPG\": 0.0, \"ID000006BDFV\": 0.0, \"ID00000K8KLY\": 0.0, \"ID00001KTUPW\": 0.0, \"ID00000RE6I3\": 0.0, \"ID0000090XKY\": 0.0, \"ID00000CEQTY\": 0.0, \"ID00000RTYNX\": 0.0, \"ID000016020H\": 0.0, \"ID000005YON4\": 0.0, \"ID00001JCZO5\": 0.0, \"ID00000X5RBT\": 0.0, \"ID00000AWWAH\": 0.0, \"ID00001OAASU\": 0.0, \"ID00000OW0SJ\": 0.0, \"ID000006D1HA\": 0.0, \"ID000005QAQH\": 0.0, \"ID00000WL1Q2\": 0.0, \"ID00001LKEF5\": 0.0, \"ID000008M203\": 0.0, \"ID00001N6DIL\": 0.0, \"ID000012KUUS\": 0.0, \"ID00000TAXWK\": 0.0, \"ID000015ORKC\": 0.0, \"ID0000109K1C\": 0.0}";
//        Map<String, Double> simResult = GsonUtil.GsonToBean(json, Map.class);
//        ArrayList<Map.Entry<String, Double>> sorted = CommonUtil.sortByValue(simResult);
//        ArrayList<String> newSorted = new ArrayList<>();
//        for (Map.Entry<String, Double> e: sorted) {
//            newSorted.add(e.getKey() + ": " + e.getValue());
//        }
//        String newJson = GsonUtil.BeanToJson(newSorted);
//        System.out.println(newJson);
    }

    @Test
    void test1() {
//        ArrayList<String> removed = new ArrayList<String>(){};
//        String r = GsonUtil.BeanToJson(removed.toArray());
//        System.out.println(r);
//
//        String input = "{\"producer\":\"CONTROL\",\"pp_id\":\"1050086992185917440\",\"send_time\":1670915583,\"debug_info\":{\"trace_id\":\"08173541-1fbe-44ac-8d45-c5128763855c\"},\"standard_info\":{\"pp_id\":\"1050086992185917440\",\"index_id\":\"zyzU1oL3vQID\",\"source\":\"operation\",\"message_type\":\"split\"},\"control_info\":{\"ControlAggregateSchema\":{\"pp_id\":\"1050086992185917440\",\"reverse_index_ids\":[\"zyzU1oL3vQID\"]},\"firstControlFusionSchema\":{\"index_id\":\"zyzU1oL3vQID\",\"pp_ids\":[\"1050434589991895040\"],\"reverse_pp_id\":\"1050086992185917440\"}}}";
//        AggregateMessage aggregateMessage = new AggregateMessage(input, "low");
//        String retJson = "{\"zyzU1oL3vQID\": 0.0, \"P2mSyKMdqGID\": 0.0, \"xnPHQbeNyGID\": 0.0, \"A7ETVo18ryID\": 0.0, \"K4Nu8Rw1p0ID\": 0.0, \"00VFkZOrYKID\": 0.0, \"ejWSXLae0dID\": 0.0, \"3Dmsey7mLmID\": 0.0, \"1LyS4q1VG0ID\": 0.0, \"xbOUQbvaoxID\": 0.0, \"ryEfXO96LrID\": 0.0, \"MWdTLZkKpxID\": 0.0, \"Y09IBY1oqVID\": 0.0, \"10ac41Bmp2ID\": 0.0, \"AM3fVRPEGdID\": 0.0, \"Bvbu46YndjID\": 0.0, \"DmVH3ob7oGID\": 0.0, \"pK3HNxvbraID\": 0.0, \"myNtr3bZmZID\": 0.0, \"bQDcw3dnb0ID\": 0.0, \"Zx4CBPq40QID\": 0.0, \"moYfrkNwL6ID\": 0.0, \"kjmUkM1DDdID\": 0.0, \"6qmixQQn41ID\": 0.0, \"RYpsEXDKzDID\": 0.0, \"BB9t46kVmkID\": 0.0, \"3wAUenjnGBID\": 0.0, \"NoZsL7XXWOID\": 0.0, \"rY1TXe9LoLID\": 0.0}";
//        Map<String, Double> simResult = GsonUtil.GsonToBean(retJson, Map.class);
//        SimProcessFunction function = new SimProcessFunction(true);
//        removed = function.removeReverseIndex(aggregateMessage.inputMessage.control_info.reverseIndexIds, simResult);
//        r = GsonUtil.BeanToJson(removed.toArray());
//        System.out.println(r);
    }


}