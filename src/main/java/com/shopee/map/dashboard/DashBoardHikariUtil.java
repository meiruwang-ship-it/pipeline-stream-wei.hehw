package com.shopee.map.dashboard;


import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import lombok.extern.slf4j.Slf4j;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;


/**
 * @Description JDBC工具类，使用HikariCP做连接池
 * @Author wei.hehw
 * @Date 2022/12/26 21:52
 */
@Slf4j
public class DashBoardHikariUtil {

    //    private static Properties properties = null;
    private volatile static HikariDataSource dataSource = null;

    //1.单例模式中,应该创建私有构造方法
    public DashBoardHikariUtil() {
    }

    /**
     * 1.配置和获取数据库连接配置信息
     * 2.扩展HikariCP功能,进行配置
     * 3.获取数据库连接,提供对外获取数据库资源的方法
     */
//    private static void initConfig() throws Exception {
//        String filePath = Thread.currentThread().getContextClassLoader().getResource("dashboard/test.properties").getPath();
//        FileReader fileReader = new FileReader(filePath);
//        properties = new Properties();
//        properties.load(fileReader);
//        properties.forEach((k, v) -> {
//            log.debug(String.format("key:%s value:%S", k, v));
//        });
//        log.info("初始化配置文件成功.....");
//    }

    /**
     * 注册HikariCP
     */
    private static void registerHikariCP() {
        if (null != dataSource) {
            return;
        }
        HikariConfig config = new HikariConfig();
        config.setDriverClassName("com.mysql.cj.jdbc.Driver");
        config.setJdbcUrl("jdbc:mysql://master.shopee_location.mysql.cloud.test.shopee.io:6606/shopee_map_pipeline_stream_db?useUnicode=true&characterEncoding=UTF-8&zeroDateTimeBehavior=convertToNull&useSSL=false&autoReconnect=true");
        config.setUsername("map_test");
        config.setPassword("yvSK49A_SVroJvKgpEWG");
        config.setAutoCommit(true);
        //config.setConnectionTestQuery("select 1");
        config.setMaxLifetime(1800000);
        config.setIdleTimeout(600000);
        config.setMaximumPoolSize(30);
        dataSource = new HikariDataSource(config);
    }

    /**
     * 提供对外 获取 HikariCPDatasource 的方法
     *
     * @return
     */
    public static DataSource getHikariCPDataSource() throws Exception {
        if (null != dataSource) {
            return dataSource;
        }
        synchronized (HikariDataSource.class) {
            registerHikariCP();
            return dataSource;
        }
    }

    /**
     * 提供对外链接
     */
    public static Connection getconn() throws Exception {
        if (dataSource != null) {
            Connection conn = dataSource.getConnection();
            //设置自动提交
            conn.setAutoCommit(true);
            return conn;
        } else {
            Connection conn = getHikariCPDataSource().getConnection();
            //设置自动提交
            conn.setAutoCommit(true);
            return conn;
        }
    }


}


