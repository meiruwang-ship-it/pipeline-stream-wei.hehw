package com.shopee.map.dashboard;

import com.google.gson.Gson;
import com.shopee.map.schema.StatisticSchema;
import com.shopee.map.utils.GsonUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/11/29 18:51
 */
@Slf4j
public class MysqlOperation {
    /**
     * @Author wei.hehw
     * @Description 统计标准化层字段覆盖度
     * @Date 2022/12/28 22:06
     **/
    public static class StandCover extends RichSinkFunction<StatisticSchema.StandardCoverSchema> {
        private FieldCover fieldCover = null;
        private Connection connection;

        public StandCover() {
        }

        // 打开数据库连接，只执行一次，之后一直使用这个连接
        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            connection = DriverManager.getConnection(  // 获取连接
                    "jdbc:mysql://mdb-master-map-pipeline-stream-sg1-live.shopeemobile.com:6606/shopee_map_pipeline_stream_db?serverTimezone=GMT%2B8&useSSL=false&autoReconnect=true",  // 数据库URL
                    "map_poi",  // 用户名
                    "1CN346yQAnMya3_1NfrCm");  // 登录密码
        }

        // 执行插入和更新
        @Override
        public void invoke(StatisticSchema.StandardCoverSchema value, Context ctx) throws Exception {
            //总数统计
            fieldCover = new FieldCover();
            fieldCover.handle(value, connection);
        }

        // 关闭数据库连接
        @Override
        public void close() throws Exception {
            super.close();
            if (fieldCover != null) fieldCover.close();
        }
    }

    /**
     * @Author wei.hehw
     * @Description 统计不同源不同批次各模块处理数据量，并写入diffrent_source_data_num_statistic
     * @Date 2022/11/29 18:57
     **/
    public static class HandleDataNum extends RichSinkFunction<StatisticSchema.MysqlSchema> {
        private DataNum dataNum = null;
        private ErrorNum errorNum = null;
        private DataNumEveryMinite dataNumEveryMinite = null;

        private Connection connection;

        public HandleDataNum() {
        }

        // 打开数据库连接，只执行一次，之后一直使用这个连接
        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            connection = DriverManager.getConnection(  // 获取连接
                    "jdbc:mysql://master.f8fedc2ae6cc1dfb.mysql.cloud.shopee.io:6606/shopee_map_pipeline_stream_db?serverTimezone=GMT%2B8&useSSL=false&autoReconnect=true",  // 数据库URL
                    "map_poi",  // 用户名
                    "1CN346yQAnMya3_1NfrCm");  // 登录密码
        }

        // 执行插入和更新
        @Override
        public void invoke(StatisticSchema.MysqlSchema value, Context ctx) throws Exception {
            //总数统计
            dataNum = new DataNum();
            dataNum.handle(value, connection);

            //处理错误码
            errorNum = new ErrorNum();
            errorNum.handle(value, connection);

            //分钟处理量及异常量统计
            dataNumEveryMinite = new DataNumEveryMinite();
            dataNumEveryMinite.handle(value, connection);
        }

        // 关闭数据库连接
        @Override
        public void close() throws Exception {
            super.close();
            if (dataNum != null) dataNum.close();
            if (errorNum != null) errorNum.close();
            if (dataNumEveryMinite != null) dataNumEveryMinite.close();
            if (connection != null) connection.close();
        }
    }

    private static class DataNum {
        private PreparedStatement insertStmt = null;
        private PreparedStatement updateStmt = null;
        private PreparedStatement ps = null;

        private void handle(StatisticSchema.MysqlSchema value, Connection conn) throws Exception {
            log.error("总计数处理开始:{}", GsonUtil.BeanToJson(value));
            if (!"PROCESS".equals(value.getErrorCode())) {
                log.error("总计数处理:只统计非total");
                return;
            }
            insertStmt = conn.prepareStatement(  // 获取执行语句
                    "insert into diffrent_source_data_num_statistic(source,version_id,module,data_nums,has_error,region) values (?,?,?,?,?,?) ON DUPLICATE KEY UPDATE data_nums = data_nums + ?");  // 插入数据
            updateStmt = conn.prepareStatement(  // 获取执行语句
                    "update diffrent_source_data_num_statistic set data_nums = data_nums + ? where source=? and version_id=? and module=? and has_error=? and region = ?");  // 更新数据
            String readSql = "select source,version_id,module,data_nums,has_error,region from diffrent_source_data_num_statistic where source = ? and version_id = ? and module = ? and has_error=? and region = ?";
            ps = (PreparedStatement) conn.prepareStatement(readSql);  // 需要执行的SQL语句
            //先查询
            ps.setString(1, value.getSource());
            ps.setString(2, value.getVersionId());
            ps.setString(3, value.getModule());
            ps.setBoolean(4, value.getHasError());
            ps.setString(5, value.getRegion());
            ResultSet resultSet = ps.executeQuery();
            if (resultSet.next()) {
                log.error("总计数:开始更新");
                // 每条数据到来后，直接执行更新语句
                updateStmt.setLong(1, value.getDataNums());
                updateStmt.setString(2, value.getSource());
                updateStmt.setString(3, value.getVersionId());
                updateStmt.setString(4, value.getModule());
                updateStmt.setBoolean(5, value.getHasError());
                updateStmt.setString(6, value.getRegion());
                updateStmt.execute();  // 执行更新语句
                log.error("总计数:更新成功");
            } else {
                log.error("总计数:开始插入");
                insertStmt.setString(1, value.getSource());
                insertStmt.setString(2, value.getVersionId());
                insertStmt.setString(3, value.getModule());
                insertStmt.setLong(4, value.getDataNums());
                insertStmt.setBoolean(5, value.getHasError());
                insertStmt.setString(6, value.getRegion());
                insertStmt.setLong(7, value.getDataNums());

                insertStmt.execute();  // 执行插入语句
                log.error("总计数:插入成功");
            }
            log.error("总计数处理结束");
        }

        private void close() throws Exception {
            if (insertStmt != null) insertStmt.close();
            if (updateStmt != null) updateStmt.close();
            if (ps != null) ps.close();
        }
    }

    private static class ErrorNum {
        private PreparedStatement insertStmt = null;
        private PreparedStatement updateStmt = null;
        private PreparedStatement ps = null;

        private void handle(StatisticSchema.MysqlSchema value, Connection conn) throws Exception {
            log.error("错误码计数处理开始:{}", GsonUtil.BeanToJson(value));
            insertStmt = conn.prepareStatement(  // 获取执行语句
                    "insert into diffrent_source_error_num_statistic(source,version_id,module,error_code,data_nums,has_error,region) values (?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE data_nums = data_nums + ?");  // 插入数据
            updateStmt = conn.prepareStatement(  // 获取执行语句
                    "update diffrent_source_error_num_statistic set data_nums = data_nums + ? where source=? and version_id=? and module=? and error_code=? and has_error=? and region =?");  // 更新数据

            String readSql = "select source,version_id,module,error_code,data_nums,has_error,region from diffrent_source_error_num_statistic where source = ? and version_id = ? and module = ? and error_code=? and has_error=? and region =?";
            ps = (PreparedStatement) conn.prepareStatement(readSql);  // 需要执行的SQL语句

            //先查询
            ps.setString(1, value.getSource());
            ps.setString(2, value.getVersionId());
            ps.setString(3, value.getModule());
            ps.setString(4, value.getErrorCode());
            ps.setBoolean(5, value.getHasError());
            ps.setString(6, value.getRegion());

            ResultSet resultSet = ps.executeQuery();
            if (resultSet.next()) {
                log.error("错误码计数:开始更新");
                // 每条数据到来后，直接执行更新语句
                updateStmt.setLong(1, value.getDataNums());
                updateStmt.setString(2, value.getSource());
                updateStmt.setString(3, value.getVersionId());
                updateStmt.setString(4, value.getModule());
                updateStmt.setString(5, value.getErrorCode());
                updateStmt.setBoolean(6, value.getHasError());
                updateStmt.setString(7, value.getRegion());
                updateStmt.execute();  // 执行更新语句
                log.error("错误码计数:更新成功");

            } else {
                log.error("错误码计数:开始插入");
                insertStmt.setString(1, value.getSource());
                insertStmt.setString(2, value.getVersionId());
                insertStmt.setString(3, value.getModule());
                insertStmt.setString(4, value.getErrorCode());
                insertStmt.setLong(5, value.getDataNums());
                insertStmt.setBoolean(6, value.getHasError());
                insertStmt.setString(7, value.getRegion());
                insertStmt.setLong(8, value.getDataNums());
                insertStmt.execute();  // 执行插入语句
                log.error("错误码计数:插入成功");
            }
            log.error("错误码计数处理结束");

        }

        private void close() throws Exception {
            if (insertStmt != null) insertStmt.close();
            if (updateStmt != null) updateStmt.close();
            if (ps != null) ps.close();
        }
    }

    private static class DataNumEveryMinite {
        private PreparedStatement insertStmt = null;
        private PreparedStatement updateStmt = null;
        private PreparedStatement ps = null;

        private void handle(StatisticSchema.MysqlSchema value, Connection conn) throws Exception {
            log.error("分钟计数处理开始:{}", GsonUtil.BeanToJson(value));
            insertStmt = conn.prepareStatement(  // 获取执行语句
                    "insert into diffrent_source_every_minute_data_num_statistic(source,version_id,module,minute_code,error_code,data_nums,has_error,region) values (?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE data_nums = data_nums + ?");  // 插入数据
            updateStmt = conn.prepareStatement(  // 获取执行语句
                    "update diffrent_source_every_minute_data_num_statistic set data_nums = data_nums + ? where source=? and version_id=? and module=? and minute_code=? and error_code=? and has_error=? and region =?");  // 更新数据

            String readSql = "select source,version_id,module,minute_code,error_code,data_nums,has_error,region from diffrent_source_every_minute_data_num_statistic where source = ? and version_id = ? and module = ? and minute_code=? and error_code=? and has_error=? and region =?";
            ps = (PreparedStatement) conn.prepareStatement(readSql);  // 需要执行的SQL语句

            if (null == value.getDateStr()) {
                log.error("操作有问题的，{}", GsonUtil.BeanToJson(value));
            }

            //先查询
            ps.setString(1, value.getSource());
            ps.setString(2, value.getVersionId());
            ps.setString(3, value.getModule());
            ps.setString(4, value.getDateStr());
            ps.setString(5, value.getErrorCode());
            ps.setBoolean(6, value.getHasError());
            ps.setString(7, value.getRegion());
            ResultSet resultSet = ps.executeQuery();
            if (resultSet.next()) {
                log.error("分钟计数:开始更新");
                // 每条数据到来后，直接执行更新语句
                updateStmt.setLong(1, value.getDataNums());
                updateStmt.setString(2, value.getSource());
                updateStmt.setString(3, value.getVersionId());
                updateStmt.setString(4, value.getModule());
                updateStmt.setString(5, value.getDateStr());
                updateStmt.setString(6, value.getErrorCode());
                updateStmt.setBoolean(7, value.getHasError());
                updateStmt.setString(8, value.getRegion());
                updateStmt.execute();  // 执行更新语句
                log.error("分钟计数:更新成功");
            } else {
                log.error("分钟计数:开始插入");
                insertStmt.setString(1, value.getSource());
                insertStmt.setString(2, value.getVersionId());
                insertStmt.setString(3, value.getModule());
                insertStmt.setString(4, value.getDateStr());
                insertStmt.setString(5, value.getErrorCode());
                insertStmt.setLong(6, value.getDataNums());
                insertStmt.setBoolean(7, value.getHasError());
                insertStmt.setString(8, value.getRegion());
                insertStmt.setLong(9, value.getDataNums());
                insertStmt.execute();  // 执行插入语句
                log.error("分钟计数:更新成功");
            }
            log.error("分钟计数处理结束");
        }

        private void close() throws Exception {
            if (insertStmt != null) insertStmt.close();
            if (updateStmt != null) updateStmt.close();
            if (ps != null) ps.close();
        }
    }

    private static class FieldCover {
        private PreparedStatement insertStmt = null;
        private PreparedStatement updateStmt = null;
        private PreparedStatement ps = null;

        private void handle(StatisticSchema.StandardCoverSchema value, Connection conn) throws Exception {
            log.error("PP库覆盖度统计开始:{}", GsonUtil.BeanToJson(value));
            insertStmt = conn.prepareStatement(  // 获取执行语句
                    "insert into standard_fields_cover_statistic(version_id,region,source,field_name,is_notnull_cnt) values (?,?,?,?,?) ON DUPLICATE KEY UPDATE is_notnull_cnt = is_notnull_cnt + ?");  // 插入数据
            updateStmt = conn.prepareStatement(  // 获取执行语句
                    "update standard_fields_cover_statistic set is_notnull_cnt = is_notnull_cnt + ? where version_id=? and field_name=? and region=? and source=?");  // 更新数据

            String readSql = "select version_id,region,source,field_name,is_notnull_cnt from standard_fields_cover_statistic where version_id=? and field_name=? and region=? and source=?";
            ps = (PreparedStatement) conn.prepareStatement(readSql);  // 需要执行的SQL语句

            List<StatisticSchema.MysqlStandardCoverSchema> list = value.getFieldMap().entrySet().stream().map(entry -> {
                return new StatisticSchema.MysqlStandardCoverSchema(value.getVersion_id(), value.getRegion(), value.getSource(), entry.getKey(), entry.getValue());
            }).collect(Collectors.toList());

            for (StatisticSchema.MysqlStandardCoverSchema schema : list) {
                //先查询
                ps.setString(1, schema.getVersion_id());
                ps.setString(2, schema.getRegion());
                ps.setString(3, schema.getRegion());
                ps.setString(4, schema.getFieldName());

                ResultSet resultSet = ps.executeQuery();
                if (resultSet.next()) {
                    log.error("PP库覆盖度统计:开心更新");
                    // 每条数据到来后，直接执行更新语句
                    updateStmt.setLong(1, schema.getIsNotNullCnt());
                    updateStmt.setString(2, schema.getVersion_id());
                    updateStmt.setString(3, schema.getFieldName());
                    updateStmt.setString(4,schema.getRegion());
                    updateStmt.setString(5,schema.getSource());
                    updateStmt.execute();  // 执行更新语句
                    log.error("PP库覆盖度统计:更新成功");
                } else {
                    log.error("PP库覆盖度统计:开始插入");
                    insertStmt.setString(1, schema.getVersion_id());
                    insertStmt.setString(2, schema.getRegion());
                    insertStmt.setString(3, schema.getSource());
                    insertStmt.setString(4, schema.getFieldName());
                    insertStmt.setLong(5, schema.getIsNotNullCnt());
                    insertStmt.setLong(6, schema.getIsNotNullCnt());
                    insertStmt.execute();  // 执行插入语句
                    log.error("PP库覆盖度统计:插入成功");
                }
            }
            log.error("PP库覆盖度统计结束");

        }

        private void close() throws Exception {
            if (insertStmt != null) insertStmt.close();
            if (updateStmt != null) updateStmt.close();
            if (ps != null) ps.close();
        }
    }
}
