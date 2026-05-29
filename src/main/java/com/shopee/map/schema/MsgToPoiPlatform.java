package com.shopee.map.schema;

import java.text.SimpleDateFormat;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

public class MsgToPoiPlatform {
    public String producer;
    public String trace_id;
    public String task_id;
    public String process_result; // 处理结果，成功或者失败
    public String process_detail; // 处理详情，例如处理失败时的具体原因
    public String ods_id = "";
    public String pp_id = "";
    public String index_id = "";
    public String time = "";
    public String pipeline_result = ""; // 如果某个模块认为已经不需要继续处理该数据，直接设置为done
    public String pipeline_detail = ""; // 如果某个模块认为已经不需要继续处理该数据，直接给出done的原因
    public String msg_to_control = "";  // 支持poi 编辑平台审核功能，std模块在完成标准化后，平台进入审核流程，因此std不直接下发消息给control，而是由poi编辑平台转发给control（如果通过审核的话）
    public boolean send_to_control_directly = false; // 是否需要运营平台直接发送给control，而不是通过poi_platform进行审核


    public MsgToPoiPlatform(String producer, String result, String process_detail, String trace_id, String task_id) {
        this.producer = producer;
        this.process_result = result;
        this.process_detail = process_detail;
        this.trace_id = trace_id;
        if ("".equals(task_id)) {
            this.task_id = trace_id.replace("poi_platform_task_", "");
        } else {
            this.task_id = task_id;
        }
        this.time = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new java.util.Date());
    }

    public MsgToPoiPlatform(String producer, String result, String process_detail, ODSPoiPlatformSchema odsPoiPlatformSchema) {
        this.producer = producer;
        this.process_result = result;
        this.process_detail = process_detail;
        this.trace_id = odsPoiPlatformSchema.trace_id;
        this.task_id = odsPoiPlatformSchema.task_id;
        this.time = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new java.util.Date());
    }

    public static void main(String[] args) {
        String timeStamp = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new java.util.Date());
        System.out.println(timeStamp);
    }
}


