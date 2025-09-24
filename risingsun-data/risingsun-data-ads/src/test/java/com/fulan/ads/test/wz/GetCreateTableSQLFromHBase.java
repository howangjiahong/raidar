package com.fulan.ads.test.wz;


import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.dao.HBaseConnection;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.util.ConnectionUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.kafka.common.protocol.types.Field;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * wz
 * 根据sourc和index的habse表数据建立外关联表
 * 使用方法:按 步骤一 步骤二 步骤三 执行即可
 */
public class GetCreateTableSQLFromHBase implements Serializable {
     static final long serialVersionUID = 1L;
     static volatile HBaseConnection conn;
     static Logger logger = LoggerFactory.getLogger(GetCreateTableSQLFromHBase.class);
     static HashMap<String, String> tableNameMap = new HashMap<>();






    static {
        /**
         * 步骤一:设置环境参数
         */
        System.setProperty("env","local");
        /**
         * 步骤二:设置hbase库名和hbase表名
         */

        tableNameMap.put("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","ch_zyy_zhlp_dev.ex_ods_clmbusi_prplclaimloss_index_m");
        tableNameMap.put("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","ch_zyy_zhlp_dev.ex_ods_clmbusi_prplclaimloss");
        tableNameMap.put("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ch_zyy_zhlp_dev.ex_ods_clmbusi_prplclaimloss_sign");
        tableNameMap.put("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W","ch_zyy_zhlp_dev.ex_dwd_claim_dwd_undecided_less1w");

//        tbaleNameList.add("MESSAGE_PROCESS_EXCEPTION");
//        tbaleNameList.add("SOURCE_PROCESS_EXCEPTION");
//        tbaleNameList.add("PHYSICAL_PROCESS_EXCEPTION");
//        tbaleNameList.add("SEND_KAFKA_EXCEPTION");
//        tbaleNameList.add("GRIM_PEAPER_DETAIL_EXCEPTION");
//        tbaleNameList.add("GRIM_PEAPER_EXCEPTION");
//        tbaleNameList.add("SUMMARY_PROCESS_EXCEPTION");


//        tbaleNameList.add("IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M");
//        tbaleNameList.add("IDX_CLMBUSI_PRPLACCIDENTCHECK_INDEX_M");
//        tbaleNameList.add("IDX_CLMBUSI_PRPLACCIDENTCHECK_INDEX_1");
//        tbaleNameList.add("IDX_CLMBUSI_PRPLACCIDENTCHECK_INDEX_2");



    }

    /**
     * 步骤三:执行main方法
     * @param args
     */
    public static void main(String[] args) {
        tableNameMap.entrySet().stream().forEach(entry ->{
            String hbaseTableName = entry.getKey();
            String hiveTableName = entry.getValue();
            handle(hbaseTableName,hiveTableName);

        } );




    }

    public static void handle(String hbaseTableName,String hiveTableName){
        /**
         * 2.获取随机1条hbase在库数据
         */
        boolean isTableExist = HbaseOperation.tableIsExists(hbaseTableName);
        if (!isTableExist) {
            PrintLogUtil.printLog("---->该hbase表 "+ "不存在,请确认hbase库与表是否输入正确!" );
            return;
        }
        List<Result> results = scan1Data(hbaseTableName,1);
        if (results.size()==0||results.get(0)==null) {
            PrintLogUtil.printLog(hbaseTableName+"---->habse表中不存在数据");
            return;
        }
        /**
         * 3.根据在库数据组装hbase的外关联建表语句
         */
        Result result = results.get(0);
        Map<String, String> map = HbaseOperation.transResult2Map(hbaseTableName,result);
        Set<String> columnNames = map.keySet();
        StringBuffer bulidingTableString=new StringBuffer("");
        StringBuffer hiveColumnName=new StringBuffer("");
        StringBuffer hbaseColumnName=new StringBuffer("");
        int i=0;
        for(String columnName:columnNames){
            if (columnName.contains("summery_sign_s1s_")) {
                continue;
            }
            if(i!=0){
                hiveColumnName.append(",");
                hbaseColumnName.append(",");
            }
            hiveColumnName.append(columnName+" string");
            hbaseColumnName.append("pi:"+columnName);
            i=i+1;
        }
        bulidingTableString.append("CREATE EXTERNAL TABLE IF NOT EXISTS "+hiveTableName);
        bulidingTableString.append("(key string, ");
        bulidingTableString.append(hiveColumnName.toString());
        bulidingTableString.append(") ");
        bulidingTableString.append("ROW FORMAT SERDE 'org.apache.hadoop.hive.hbase.HBaseSerDe' ");
        bulidingTableString.append("STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler' ");
        bulidingTableString.append("WITH SERDEPROPERTIES ( ");
        bulidingTableString.append("'hbase.columns.mapping'=':key,");
        bulidingTableString.append(hbaseColumnName.toString()+"',");
        bulidingTableString.append("'serialization.format'='1') ");
        bulidingTableString.append("TBLPROPERTIES ( ");
        bulidingTableString.append("'hbase.table.name'='"+hbaseTableName+"', ");
        bulidingTableString.append("'transient_lastDdlTime'='1523277710'); ");
        PrintLogUtil.printLog(hbaseTableName+" 外关联建表语句如下如示:\n"+bulidingTableString);
    }

    /**
     * hbases操作  scan1条数据
     * @param tableName
     * @param size
     * @return
     */
    public static List<Result> scan1Data(String tableName,int size) {
        Connection connection = null;
        Table table = null;
        ResultScanner rScanner = null;
        List<Result> resultList = null;
        try {
            if(conn == null || conn.isClosed()){
                conn = ConnectionUtil.getConnection();
            }
            table = conn.getTable(TableName.valueOf(tableName));
            Scan scan = new Scan();
            scan.setStartRow(Bytes.toBytes(0));
            scan.setStopRow(Bytes.toBytes("~"));
            scan.setCaching(1);
            rScanner = table.getScanner(scan);
            resultList = new ArrayList<Result>();
            for (Result r = rScanner.next(); r != null; r = rScanner.next()) {
                resultList.add(r);
            }
        }
        catch(Exception e){
            throw new BusinessException("", new String[]{tableName,BusinessException.getErrorMessage(e)});
        }
        finally {
            if (rScanner != null) {
                rScanner.close();
            }
            if (table != null) {
                try {
                    table.close();
                } catch (IOException e) {
                    logger.error("Close table failed ", e);
                }
            }
        }
        return resultList;
    }
}
