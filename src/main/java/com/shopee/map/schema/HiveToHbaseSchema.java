package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/11/15 11:01
 */
public class HiveToHbaseSchema {
    /**
     * @Author wei.hehw
     * @Description 在DataHub注册hbase同步hive任务所需参数
     * @Date 2022/11/15 11:06
     * @param null null
     * @return null
     **/
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Register {
        private String hbaseColumnFamilyName;
        private Integer hbaseDataTtl;
        private String hbaseEnvironment;
        private Boolean hbaseIsSensitiveData = false;
        private String hbaseRowKeyColumns;
        private String hbaseRowKeyMultipleColumnsDelimiter = ":";
        private String hbaseTableName;
        private String hbaseTablePermission = "Read";
        private String hbaseTableUsername = "data_datahub";
        private String hbaseTeam;
        private String hiveMarkerName;
        private String hiveSchemaName;
        private Boolean hiveSelectAllColumns;
        private String hiveTableColumns;
        private String hiveTableName;
        private String scheduleTime = "10:00";
        private Boolean taskPermanent = true;
        private String frequency = "DAILY";
        private String taskId;
    }
}
