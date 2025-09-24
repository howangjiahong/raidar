package com.fulan.monitor.oracle;

import com.fulan.monitor.Util.DruidJDBCUtil;

import java.sql.*;
import java.util.UUID;

public class OracleApplicationMonitor {


    private PreparedStatement preparedStatement;
    private String MONITOR_TABLENAME = "SMARTCLAIMBUSI_DEV.APP_CONSUMER_ERR_MSG";

    private DruidJDBCUtil druidJDBCUtil = new DruidJDBCUtil();

    //查询spark任务重启记录是否存在
    public ResultSet exsist(String task_name) throws SQLException {
        Connection conn = druidJDBCUtil.getConnection();
        String sql = "select * from "+MONITOR_TABLENAME+" where task_name = ?";
        preparedStatement = conn.prepareStatement(sql);
        preparedStatement.setString(1,task_name);
        System.out.println(sql);
        ResultSet rs = preparedStatement.executeQuery();

        return rs;
    }

    //查询spark任务重启时间是否在30分钟以内
    public ResultSet select(String ddl) throws SQLException {
        Connection conn = druidJDBCUtil.getConnection();
        String sql = ddl;
        System.out.println(sql);
        preparedStatement = conn.prepareStatement(sql);
        ResultSet rs = preparedStatement.executeQuery();
        return rs;
    }

    //跟新spark任务重启记录时间，30分钟内重启次数
    public Boolean update(String task_name,String uuid,int retry_num) throws SQLException {
        Connection conn = druidJDBCUtil.getConnection();
        String sql = "update "+MONITOR_TABLENAME+" set upd_tm= ?,retry_num=?  where task_name= ? and uuid=?";
        System.out.println(sql);
        preparedStatement = conn.prepareStatement(sql);
        preparedStatement.setDate(1,new Date(System.currentTimeMillis()));
        preparedStatement.setInt(2, retry_num);
        preparedStatement.setString(3,task_name);
        preparedStatement.setString(4,uuid);
        int result = preparedStatement.executeUpdate();

        if(result==1) {
           return true;
        }else {
           return false;
        }
    }
//uuid  task_name crt_tm,upd_tm,retry_num
    //插入一条spark任务重启监控数据
    public boolean insert(String task_name) throws SQLException {
        Connection conn = druidJDBCUtil.getConnection();
        String sql = "insert into "+MONITOR_TABLENAME+"(uuid,task_name,crt_tm,upd_tm,retry_num) values(?,?,?,?,?)";
        System.out.println(sql);
        preparedStatement = conn.prepareStatement(sql);
        preparedStatement.setString(1, UUID.randomUUID().toString());
        preparedStatement.setString(2, task_name);
        preparedStatement.setDate(3,new Date(System.currentTimeMillis()));
        preparedStatement.setDate(4,new Date(System.currentTimeMillis()));

        Long l = 1l;
        preparedStatement.setLong(5,l);
        int result = preparedStatement.executeUpdate();

        //处理结果
        if(result==1) {
            return true;
        }else {
            return  false;
        }
    }
    //删除spark任务重启时间超过30分钟的所有数据
    public boolean delete(String ddl) throws SQLException {
        Connection conn = druidJDBCUtil.getConnection();
        String sql = ddl;
        System.out.println(sql);
        preparedStatement = conn.prepareStatement(sql);
        boolean result = preparedStatement.execute();
        System.out.println(result);
        druidJDBCUtil.close(preparedStatement,conn);
        if(result) {
            return true;
        }else {
            return false;
        }

    }
}
