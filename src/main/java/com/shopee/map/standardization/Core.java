package com.shopee.map.standardization;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.StdMQSchema;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.GsonUtil;

public class Core {
    public static MQSchema processPP(InputMessage inputMessage, PPHbase ppHbase) throws Exception {
        String source = inputMessage.source;
        MQSchema mqSchema = new StdMQSchema();
        switch (source) {
            case AccessUtil.User:
                mqSchema = PPUser.processUser(inputMessage, ppHbase);
                break;
            case AccessUtil.TomTom:
            case AccessUtil.Here:
            case AccessUtil.DataMining:
                mqSchema = PPStaticSource.process(inputMessage, ppHbase);
                break;
            case AccessUtil.Google:
                mqSchema = PPGoogle.processGoogle(inputMessage, ppHbase);
                break;
            case AccessUtil.HotFix:
                mqSchema = PPHotFix.processHotFix(inputMessage, ppHbase);
                break;
            case AccessUtil.Operation:
                mqSchema = PPOperation.processOperation(inputMessage);
                break;
            case AccessUtil.OldMaterDB:
                mqSchema = PPOldIndex.processPPOldIndex(inputMessage, ppHbase);
                break;
        }
            return mqSchema;
    }
}
