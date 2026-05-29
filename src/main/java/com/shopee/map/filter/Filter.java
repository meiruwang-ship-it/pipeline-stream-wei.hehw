package com.shopee.map.filter;

import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Filter {
    public static boolean filter(PPSchema pp, TraceMsg traceMsg){
        String region = pp.getAdmin_info().getAdmin_division().getRegion();
        boolean result = false;
        switch (region) {
            case Region.ID:
                result = filterID.filter(pp, traceMsg);
                break;
            case Region.PH:
                result = filterPH.filter(pp, traceMsg);
                break;
            case Region.TH:
                result = filterTH.filter(pp, traceMsg);
                break;
            case Region.VN:
                result = filterVN.filter(pp, traceMsg);
                break;
            case Region.MY:
                result = filterMY.filter(pp, traceMsg);
                break;
            case Region.BR:
                result = filterBR.filter(pp,traceMsg);
                break;
            case Region.TW:
                result = filterTW.filter(pp,traceMsg);
                break;
            case Region.SG:
                result = filterSG.filter(pp,traceMsg);
        }
        return result;
    }

    public static void main(String[] args) {
        System.out.println(CommonUtil.sha256("117/39, Nguyễn Hữu Cảnh, Phường 25, Quận Bình Thạnh, TP. Hồ Chí Minh, Việt Nam"));
    }
}
