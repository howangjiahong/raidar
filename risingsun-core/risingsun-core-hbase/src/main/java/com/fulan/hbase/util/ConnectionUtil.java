package com.fulan.hbase.util;

import com.fulan.hbase.auth.ClusterAuthentication;
import com.fulan.hbase.dao.HBaseConnection;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.fulan.hbase.constants.HdpConf;
import com.fulan.core.base.constants.Constants;
import com.fulan.hbase.constants.HbaseSystemConfig;

/**
 * @Author Yunxuan.Fan
 * @Description //hbase连接创建
 * @Date 17:50 2020/8/17
 * @Param
 * @return
 **/
public class ConnectionUtil {
    private static final Logger logger = LoggerFactory.getLogger(ConnectionUtil.class);

    public static HBaseConnection getConnection() {
        HBaseConnection connection = null;
        HdpConf hdpConf = HdpConf.getInstance();
        Configuration conf = hdpConf.getConf();
        // 将该值改大，防止hbase超时退出
        conf.set("dfs.socket.timeout", "180000");
        try {
            if (Constants.ENVLOCALNAME.equals(System.getProperty("env",Constants.ENVPRONAME))) {
                String userPrincipal = HbaseSystemConfig.getInstance().getUserPrincipal();
                ClusterAuthentication.authLocal(userPrincipal);
            }
            Connection conn = ConnectionFactory.createConnection(conf);
            connection = new HBaseConnection(conn);
        } catch (Exception e) {
            logger.error(e.getMessage(), e);
            logger.error("error", e);
            String topics = System.getProperty("topic");
            if (topics == null) {
                topics = "";
            }
        }
        return connection;
    }

    public static void main(String[] args) {
        System.setProperty("env","local");

        boolean exists = HbaseOperation.isExists("LP_ODS_INDEX:SYS0001_COD_DIC_EXCHANGE_INDEX_M", "00523f|AUD|2005-01-01 00:00:00.0|2006-01-01 00:00:00.0|USD",3);

        System.out.println(exists);
    }
}
