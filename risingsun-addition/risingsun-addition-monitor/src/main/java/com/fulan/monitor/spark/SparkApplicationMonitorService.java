package com.fulan.monitor.spark;

import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * 实时程序异常重启监控主服务类
 * java -jar packagenamr.jar  com.fulan.monitor.spark.SparkApplicationMonitorService task_name
 */

public class SparkApplicationMonitorService {

    public static void main(String[] args) {

        String task_name = args[1];
        String conf_path;
        if (args.length>2){
            conf_path = args[2];
            System.setProperty("DRUID_CONF_PATH",conf_path);
        }

        SparkApplicationMonitor sparkApplicationMonitor = new SparkApplicationMonitor();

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
            ResultSet task_indb = sparkApplicationMonitor.exsist(task_name);
            if (!task_indb.next()) {
                //如果不存在，插入一条新的数据
                sparkApplicationMonitor.insert(task_name);
                System.out.println("异常重启信息不存在，插入新异常的消息。。。");
            } else {
//                如果存在，查看upd_tm跟新时间是否小于30分钟
                System.out.println("异常重启信息存在，检测是否超时。。。");
                ResultSet task_result = sparkApplicationMonitor.select(task_name);
                if (task_result.next()) {
                    System.out.println("异常重启信息存在，且在30分钟内。。。");
                    //如果在库记录跟新时间小于30分钟,异常重启次数加1
                    int retry_num = task_result.getInt(5);
                    String uuid = task_result.getString(1);
                    Boolean insert_result = sparkApplicationMonitor.update(task_name,uuid, retry_num + 1);
                    System.out.println("异常重启次数累加成功。。。");
                    if (insert_result != null){
                        //插入成功后删除所有upd_tm>30的记录
                        Boolean delete_result = sparkApplicationMonitor.delete(task_name);
                        System.out.println("删除超时异常。。。");
                    }
                }else{
                    System.out.println("异常重启信息存在，已经超时，超时信息删除。。。");
                    Boolean delete_result = sparkApplicationMonitor.delete(task_name);
                    sparkApplicationMonitor.insert(task_name);
                    System.out.println("超时信息已删除，插入新数据。。。");
                }
            }
        } catch (SQLException throwables) {
            System.out.println(throwables);
        }


    }
}
