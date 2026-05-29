package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

/**
 * @Description Hbase同步到Hive相关参数
 * @Author wei.hehw
 * @Date 2022/11/6 16:20
 */
public class HbaseToHiveSchema {

    /**
     * @Author wei.hehw
     * @Description 在DataHub注册hbase同步hive任务所需参数
     * @Date 2022/11/6 16:25
     * @param
     * @return null
     **/
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Register {
        private String hbaseEnvironment;//test or production
        private String hbaseTableName;
        private Map<String, String> hbaseTableColumnsMap;
        private String hbaseRowKeyOriginalName;
        private String hiveSchemaName;
        private String hiveTableName;
        private Integer hiveRetentionDays = 0;
        private String inputMarker;
        private String updateFrequency = "DAILY";
        private String scheduleTime = "10:00";
        private Boolean taskPermanent = true;
        private Boolean importanceLevel = false;
        private String sla;
        private Integer retryTimes = 3;
        private Integer retryPeriodSeconds = 5;
        private String taskId;
    }

    /**
     * @Author wei.hehw
     * @Description DataHub注册任务返回结果
     * @Date 2022/11/6 16:28
     * @param
     * @return null
     **/
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class RegisterResult {
        private List<NewTasks> newTasks;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class NewTasks {
        private String taskId;
    }

    /**
     * @Author wei.hehw
     * @Description Datahub Portal上任务状态
     * @Date 2022/11/6 16:29
     * @param
     * @return null
     **/
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class TaskStatus {
        private String taskStatus;
    }
}
