package com.fulan.monitor.oracle;

import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * 实时程序异常重启监控主服务类
 * java -jar dev-oracle-ddl.jar  com.fulan.monitor.oracle.OracleApplicationMonitorService "delete from SMARTCLAIMBUSI_DEV.APP_CONSUMER_ERR_MSG"
 */

public class OracleApplicationMonitorService {

    public static void main(String[] args) {

        String ddl = args[1];

        String op = args[2];
//        String conf_path;
//        if (args.length>2){
//            conf_path = args[2];
//            System.setProperty("DRUID_CONF_PATH",conf_path);
//        }

        OracleApplicationMonitor oracleApplicationMonitor = new OracleApplicationMonitor();

        /**
         * 1.判定upd_tm<30 获取一条任务记录
         * 如果存在记录,更新数据时间,将num累加1
         * 如果不存在记录,insert into new Data
         *
         * 2.累加或者插入完成以后,删除所有upd_tm>30的记录
         */
        //uuid  task_name crt_tm,upd_tm,retry_num

        try {
//            查看Spark任务记录是否存在

            if ("delete".equals(op)){
                System.out.println("信息删除。。。");
                Boolean delete_result = oracleApplicationMonitor.delete(ddl);
                if(delete_result){
                    System.out.println("信息已删除");
                }else{
                    System.out.println("信息删除失败");
                }


            }else if("select".equals(op)){
                System.out.println("信息查询。。。");
                ResultSet result = oracleApplicationMonitor.select(ddl);
                System.out.println(result.toString());
            }


        } catch (SQLException throwables) {
            System.out.println(throwables);
        }


    }
}
