package com.shopee.map.schema;

import lombok.*;

import java.io.Serializable;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Getter
@Setter
public class MQSchema implements Cloneable, Serializable {
    Producer producer;
    String region;
    String message_type;
    String pp_id;
    long send_time;
    DebugSchema debug_info;
    StandardSchema standard_info;
    ControlMQSchema control_info;
    AggregateMQSchema aggregate_info;
    String raw_msg;
    String priority;
    String pp_json; // 扩展用，用来直接存放pp的json， 主要用于输出在线的标准化功能
    Boolean is_need_distribute; // 标识是否需要实时分发，true为需要实时分发，false为不需要实时分发

    @Override
    public MQSchema clone() {
        try {
            MQSchema clone = (MQSchema) super.clone();
            if (this.control_info != null){
                clone.setControl_info(this.control_info.clone());
            }
            else clone.setControl_info(null);
            return clone;
        } catch (CloneNotSupportedException e) {
            throw new AssertionError();
        }
    }
}
