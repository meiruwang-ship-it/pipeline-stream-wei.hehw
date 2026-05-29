package com.shopee.map.standardization;

import com.shopee.map.aggregate.Init;
import com.shopee.map.fusion.LabelCompletenessType;
import com.shopee.map.schema.IndexSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AipVectorGen;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.token.TokenUtil;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;


public class PPHbaseTest {
    public static void main(String[] args) throws Exception{

        System.out.println("start test");
        Init.init("aggregateConfigTestEnv.json", "traceConfigTestEnv.json");
        TraceMsg trace = TraceMsg.newAggregateTraceMsg();
//        try {
        PPHbase.Init(true);
        System.out.println("init done");
        String shortAddr = "kontrakan h. marhali, jalan cemerlang ii, jatibening baru, , ,  , indonesia";
        String longAddr = "Jawa Barat@#$*&@#Kota Bekasi@#$*&@#Pondok Gede@#$*&@#17417@#$*&@#@#$*&@#@#$*&@#kontrakan h. marhali@#$*&@#cemerlang 2@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#@#$*&@#";
        String fmt = shortAddr + " " + longAddr;
        String v = "[-0.2731636166572571, -1.5138264894485474, -1.2628624439239502, -0.02997419238090515, -0.7662613391876221, 3.1483211517333984, 0.824883759021759, -1.5282974243164062, 1.2176631689071655, -0.9403091073036194, 0.21627429127693176, 2.128211259841919, 3.0977213382720947, 1.580534815788269, -0.7377955913543701, -0.8638787269592285, -1.0952173471450806, 1.643375277519226, -0.4297691583633423, 2.3460912704467773, 1.866225242614746, -0.043192267417907715, 0.38319599628448486, 1.2123392820358276, 0.43679773807525635, -0.28374719619750977, 1.6916193962097168, -1.3590519428253174, 2.2243757247924805, 0.6959483027458191, -1.8532639741897583, -0.5105047225952148, 0.045678675174713135, -0.06584060192108154, 0.6930662393569946, 0.738041877746582, 0.5269384384155273, -1.414300560951233, 2.596698760986328, -0.7394056916236877, 1.9600985050201416, 1.6894505023956299, 0.7440191507339478, 2.7482855319976807, -1.5171962976455688, -0.8295471668243408, -0.8390480279922485, 2.6175789833068848, 0.2994174361228943, 1.2477108240127563, 0.18288421630859375, -1.2329045534133911, -1.9073514938354492, -1.9971331357955933, 0.18127217888832092, -0.007806241512298584, 1.385245442390442, 0.20095407962799072, 0.8280401229858398, -1.5681068897247314, -1.3994929790496826, -0.17185354232788086, 1.9775052070617676, 2.0061216354370117]";
        trace.addEvent("vector_cache_addr", fmt);
        trace.addEvent("vector_cache_value", v);
        PPHbase.updateVector(fmt, v, "ID", trace);
        System.out.println("update done");
        String retv = PPHbase.readFromVectorTable(fmt, "ID", trace);
        System.out.println("ret: " + retv);
        trace.addEvent("get_vector_cache_result", retv);
        if (retv == null) {
            trace.addEvent("cache_resut_is_null", "");
        } else {
            if (v == retv) {
                trace.addEvent("compare", "insert vector == get vector");
            } else {
                trace.addEvent("compare", "insert vector != get vector");
            }
        }
//        } catch (Exception e) {
//            trace.addEvent("main_exception", CommonUtil.getStackTrace(e));
//        }
        PPHbase.close();
//        try {
        trace.writeEvents();
        Thread.sleep(2000);
        System.out.println("done");
//        }
//        catch (Exception e) {
//            System.out.println(CommonUtil.getStackTrace(e));
//        }

    }
}
