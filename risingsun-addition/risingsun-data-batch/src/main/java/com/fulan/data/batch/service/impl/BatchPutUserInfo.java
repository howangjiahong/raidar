package com.fulan.data.batch.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.data.batch.util.BasicTypeToString;
import com.fulan.hbase.dao.HbaseOperation;
import com.google.common.collect.Lists;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.datanucleus.util.StringUtils;
import scala.reflect.ClassManifestFactory;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * @CLASSNAME BatchPut
 * @DESCRIPTION 批量保存
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/10/29 21:27
 * @VSERSION 1.0
 **/
public class BatchPutUserInfo extends AbstractService {


    @Override
    protected void before() {

    }

    @Override
    protected void service(List<SQLEntity> sqlList) {
        if (sqlList == null) {
            PrintLogUtil.println("=======>>>>没有sql处理！！！！");
            return;
        }
        sqlList.forEach(sqlEntity -> {
            String sql = sqlEntity.getSql();
            Dataset<Row> df = sqlContext.sql(sql);
            PrintLogUtil.println("=================sql:"+sql);
            List<String> columns = Lists.newArrayList(df.columns());
            Broadcast<List<String>> needColumnsBroadcast = sc.broadcast(columns, ClassManifestFactory.classType(List.class));
            Properties properties = sqlEntity.getParams();
            Broadcast<Properties> paramsBroadcast = sc.broadcast(properties, ClassManifestFactory.classType(Properties.class));
            String env = System.getProperty("env");
            df.toJavaRDD().foreachPartition(rowIterator -> {
                System.setProperty("env",env);
                while (rowIterator.hasNext()) {
                    List<String> columnList = needColumnsBroadcast.getValue();
                    Properties paramProperties = paramsBroadcast.getValue();
                    String database = "";
                    if(paramProperties !=null){
                         database = paramProperties.getProperty("database");
                         database = "_" + database.toUpperCase();
                    }
                    Row row = rowIterator.next();
                    Map<String, String> data = new HashMap<>();
                    columnList.forEach(column -> {
                        if (row.getAs(column) == null) {
                            data.put(column, Constants.SPACE);
                        } else {
                            String value = BasicTypeToString.toString(row.getAs(column));
                            data.put(column, value);
                        }
                    });
                    Map<String, String> userMap = new HashMap<>();
                    userMap.putAll(data);
                    userMap.put("effective", "1");
                    userMap.put("etl_inst_dttm", DateUtil.getCurrentDateTime(""));
                    userMap.put("etl_job", "");
                    userMap.put("etl_src", "CLMBUSI");
                    userMap.put("etl_stat_cd", "");
                    userMap.put("etl_sys_cd", "");
                    userMap.put("etl_upd_dttm", DateUtil.getCurrentDateTime(""));
                    userMap.put("operationType", "I");
                    userMap.put("scn", "A000000000000000000000000000");
                    userMap.put("scn_original", "0");
                    userMap.put("seqid", "0");
                    userMap.put("priority", "A00");
                    userMap.put("priority_original", "A00");
                    userMap.put("owner", "CLMBUSI");
                    userMap.put("src_sys", "CLMBUSI");
                    userMap.put("opTs", DateUtil.getCurrentDateTime(""));

                    String fullTableName = "CB_ZJC" + database + ":" + "CLMBUSI_PRPDUSER";
                    String usercode = data.get("usercode");
                    if (StringUtils.isEmpty(data.get("usercode"))) {
                        return;
                    }
                    usercode = usercode.replace("\"","");
                    String rowKey = Md5Utils.md5(usercode).substring(0, 6) + Constants.ROWKEY_DEMILITER + usercode;
                    HbaseOperation.putOne(fullTableName, Constants.HBASE_TABLES_FAMILY, rowKey, userMap, 3);
                    PrintLogUtil.println("=======fullTableName:" + fullTableName + ";rowKey=" + rowKey + "");

                    //索引表保存
                    String comcode = data.get("comcode");
                    if (StringUtils.isEmpty(comcode)) {
                        return;
                    }
                    String indexProfixKey = Md5Utils.md5(comcode).substring(0, 6) + Constants.ROWKEY_DEMILITER + comcode;
                    String indexKey = indexProfixKey + Constants.ROWKEY_DEMILITER + rowKey;
                    String indexTableName = "CB_ZYY_ZHLP" + database + ":" + "IDX_CLMBUSI_PRPDUSER_INDEX_1";

                    Map<String, String> userIndexMap = new HashMap<>();
                    userIndexMap.put("effective", "1");
                    userIndexMap.put("etl_inst_dttm", DateUtil.getCurrentDateTime(""));
                    userIndexMap.put("etl_job", "");
                    userIndexMap.put("etl_src", "");
                    userIndexMap.put("etl_stat_cd", "");
                    userIndexMap.put("etl_sys_cd", "");
                    userIndexMap.put("etl_upd_dttm", DateUtil.getCurrentDateTime(""));
                    userIndexMap.put("operationType", "I");
                    userIndexMap.put("scn", "A000000000000000000000000000");
                    userIndexMap.put("source_key", rowKey);
                    userIndexMap.put("comcode", comcode);
                    HbaseOperation.putOne(indexTableName, Constants.HBASE_TABLES_FAMILY, indexKey, userIndexMap, 3);

                    PrintLogUtil.println("=======indexTableName:" + indexTableName + ";indexKey=" + indexKey + "");
                }
            });
        });
    }

    @Override
    protected void after() {

    }
}
