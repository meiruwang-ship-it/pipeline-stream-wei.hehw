package com.shopee.map.schema;

import com.shopee.map.utils.GsonUtil;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * @Description 用于统计的消息对象类
 * @Author wei.hehw
 * @Date 2022/11/29 11:52
 */

public class StatisticSchema {
    /**
     * @Author wei.hehw
     * @Description 标准化层覆盖度累加器对象
     * @Date 2022/12/28 14:46
     **/
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class StandardCoverSchema{
        private String version_id;
        private String region;
        private String source;
        private Map<String, Long> fieldMap = new HashMap<>();
    }

    /**
     * @Author wei.hehw
     * @Description 标准化层覆盖度统计mysql对象
     * @Date 2022/12/28 14:46
     **/
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class MysqlStandardCoverSchema{
        private String version_id;
        private String region;
        private String source;
        private String fieldName;
        private Long isNotNullCnt;
    }

    /**
     * @Author wei.hehw
     * @Description 标准化层带批次的对象
     * @Date 2022/12/28 14:46
     **/
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class StandardSchema {
        private String version_id;
        private String region;
        private String source;
        private PPSchema ppSchema;

        public StandCoverKey transStandCoverKey() {
            StandCoverKey standCoverKey = new StandCoverKey();
            standCoverKey.setVersion_id(version_id);
            standCoverKey.setRegion(region);
            standCoverKey.setSource(source);
            return standCoverKey;
        }
    }

//    @Data
//    @NoArgsConstructor
//    @AllArgsConstructor
//    public class MQSchema {
//        private String trace_id;
//        private String source;
//        private String version_id;
//        private String module;
//        private Set<String> error_code_set = new HashSet<>();//状态码
//        private Long start_time;
//
//        public MysqlSchema trans() {
//            MysqlSchema mysqlSchema = new MysqlSchema();
//            mysqlSchema.setSource(source);
//            mysqlSchema.setVersionId(version_id);
//            mysqlSchema.setModule(module);
//            mysqlSchema.setErrorCodes(error_code_set);
//            mysqlSchema.setMinuteCode(start_time);
//            mysqlSchema.setTraceId(trace_id);
//            return mysqlSchema;
//        }
//    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class MysqlSchema {
        private String traceId;
        private String source;
        private String versionId;
        private String module;
        private Long dataNums;
        private Set<String> errorCodes = new HashSet<>();//状态码
        private String errorCode = "";
        private Boolean hasError;
        private String region;

        private String dateStr;

        public Key transKey() {
            Key key = new Key();
            key.setSource(source);
            key.setModule(module);
            key.setVersionId(versionId);
            key.setDateStr(dateStr);
            key.setErrorCode(errorCode);
            key.setHasError(hasError);
            key.setRegion(region);
            return key;
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Key {
        private String source;
        private String versionId;
        private String module;

        private String errorCode;
        private String dateStr;
        private Boolean hasError;
        private String region;

        public MysqlSchema transMysqlSchema(Long num) {
            MysqlSchema mysqlSchema = new MysqlSchema();
            mysqlSchema.setErrorCode(errorCode);
            mysqlSchema.setSource(source);
            mysqlSchema.setModule(module);
            mysqlSchema.setVersionId(versionId);
            mysqlSchema.setDateStr(dateStr);
            mysqlSchema.setDataNums(num);
            mysqlSchema.setHasError(hasError);
            mysqlSchema.setRegion(region);
            return mysqlSchema;
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class StandCoverKey {
        private String version_id;
        private String region;
        private String source;
    }
}
