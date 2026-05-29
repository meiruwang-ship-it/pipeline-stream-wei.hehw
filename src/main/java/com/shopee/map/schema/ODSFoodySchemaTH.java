package com.shopee.map.schema;

import com.shopee.map.aggregate.AggregateConst;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Date;
import java.util.Map;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2023/5/8 16:22
 */

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ODSFoodySchemaTH{
    protected TraceMsg traceMsg;
    private String admin1="";
    private String admin2="";
    private String admin3="";
    private String admin4="";
//    private double cluster_ratio;
    private Object cluster_ratio;
    private String complete_time="";
    private String admin_division_4_filled = "";
    private String id="";
    private String lat="";
    private String lng="";
    private String order_id="";
    private String raw_address="";
//    private int total_size;
    private Object total_size;
    private String zipcode="";
    private String source = ""; // my_order新增
    private String type = ""; // my_order新增

    // pipeline 3.0-VN内部源增量数据修改坐标 https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
    private double algo_xy_modified_lat = 0.0;
    private double algo_xy_modified_lon = 0.0;
    private int algo_xy_loc_confidence = 0;
    // 1:拦截 0:不拦截
    private int algo_xy_is_deleted = -1;
    // 被拦截原因
    private String algo_xy_delete_reason = "";
    // 修改后坐标的生成方式
    private String algo_xy_method = "";
    // 预留字段
    private String algo_xy_ext = "";
    
    public String provideRawId()
    {
        return id;
    }

    public void initTraceMsg(TraceMsg msg, String originalMsg){
        traceMsg = msg;
        String priority;
        long timeMilli = (new Date()).getTime() / 1000;
        if (timeMilli % 2 == 0 ) {
            priority = AggregateConst.lowLable;

        } else {
            priority = AggregateConst.highLabel;
        }
        traceMsg.priority = priority;
        traceMsg.raw_message = originalMsg;
        traceMsg.pp_id = provideRawId();
    }
}
