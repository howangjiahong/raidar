package com.fulan.monitor.Util;


import com.alibaba.druid.pool.DruidDataSourceFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Properties;

public class DruidJDBCUtil {
    //1.获取连接池
    public static DataSource dataSource  = null;
    static {
        Properties properties = new Properties();
        try {
            /**
             * 如果系统不传参数，读取项目里面的配置
             */
            if (System.getProperty("DRUID_CONF_PATH")==null){
                properties.load(DruidJDBCUtil.class.getClassLoader().getResourceAsStream("druid.properties"));
            }else{
                properties.load(ResourceUtil.getConfigPathAsStream(System.getProperty("DRUID_CONF_PATH")));

            }

//
            dataSource = DruidDataSourceFactory.createDataSource(properties);


        } catch (Exception e) {
            e.printStackTrace();
        }


    }
    //2.通过连接池获取连接对象,从连接池里面拿连接对象
    public  static Connection  getConnection() throws SQLException{
        Connection conn = dataSource.getConnection();
        return conn;
    }
    //3.关闭资源,通过连接对象关闭连接池,这里参数传递的是上面返回出来的连接对象
    public static void close(PreparedStatement ps, Connection conn) {
        if (ps != null) {
            try {
                ps.close();
            } catch (SQLException e) {
                e.printStackTrace();
            }
            if (conn != null) {
                try {
                    conn.close();
                } catch (SQLException e) {
                    e.printStackTrace();
                }
            }
        }
    }
    public static void close(PreparedStatement ps, Connection conn,ResultSet rs){
        close(ps, conn);
        if (rs!=null) {
            try {
                rs.close();
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }
    }


}
