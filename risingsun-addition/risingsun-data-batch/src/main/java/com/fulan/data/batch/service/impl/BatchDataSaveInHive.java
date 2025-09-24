package com.fulan.data.batch.service.impl;

import com.alibaba.fastjson.JSON;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.data.batch.model.JsonEntity;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.data.batch.util.BasicTypeToString;
import com.google.common.collect.Lists;
import org.apache.commons.lang.StringUtils;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import scala.reflect.ClassManifestFactory;

import java.security.Timestamp;
import java.util.*;

/**
 * @CLASSNAME BatchDataSaveOrgInfo
 * @DESCRIPTION
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/1/15 15:08
 * @VSERSION 1.0
 **/
public class BatchDataSaveInHive extends AbstractService {
    @Override
    protected void before() {

    }

    @Override
    protected void service(List<SQLEntity> sqlList) {
        for (SQLEntity entity : sqlList) {
            String sql = entity.getSql();
            PrintLogUtil.printLog("---------->>>>>sql:"+sql);
            Dataset<Row> df = sqlContext.sql(sql);
            List<String> columns = Lists.newArrayList(df.columns());
            Broadcast<List<String>> needColumnsBroadcast = sc.broadcast(columns, ClassManifestFactory.classType(List.class));
            Properties properties = entity.getParams();
            String hiveTableName = properties.getProperty("hiveTableName");
            Broadcast<Properties> paramsBroadcast = sc.broadcast(properties, ClassManifestFactory.classType(Properties.class));

            JavaRDD<JsonEntity> jsonEntityJavaRDD = df.toJavaRDD().mapPartitions(rowIterator -> {
                List<JsonEntity> jsonEntityList = new ArrayList<>();
                try {
                    List<String> columnList = needColumnsBroadcast.getValue();
                    Properties paramProperties = paramsBroadcast.getValue();
                    String tableName = paramProperties.getProperty("tableName");
                    String system = paramProperties.getProperty("system");
                    while (rowIterator.hasNext()) {
                        Row row = rowIterator.next();
                        Map<String, String> data = new HashMap<>();
                        columnList.forEach(column -> {
                            if(row.getAs(column) == null){
                                data.put(column, Constants.SPACE);
                            }else{
                                String value = BasicTypeToString.toString(row.getAs(column));
                                data.put(column, value);
                            }
                        });
                        data.remove("key");
                        JsonEntity jsonEntity = convertJson(data,tableName,system);
                        jsonEntityList.add(jsonEntity);
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                }
                return jsonEntityList.iterator();
            });

            Dataset dataFrame = sqlContext.createDataFrame(jsonEntityJavaRDD, JsonEntity.class);
            dataFrame.write().mode(SaveMode.Overwrite).saveAsTable(hiveTableName);

        }
    }


    public JsonEntity convertJson(Map<String,String> dataMap, String tableName, String system){
        Map<String,Object> resultMap = new HashMap<>();
        resultMap.put("owner", system);
        resultMap.put("tableName", tableName.toUpperCase());
        resultMap.put("loaderTime", DateUtil.getCurrentDateTime(""));
        resultMap.put("opTs", DateUtil.getCurrentDateTime(""));


        String timestamp = null;
        if (StringUtils.isNotEmpty(dataMap.get("lastmondify_time"))){
            timestamp = String.valueOf(DateUtil.cString2Timestamp(dataMap.get("lastmondify_time"),"").getTime());
        }else if (StringUtils.isNotEmpty(dataMap.get("insert_time"))){
            timestamp = String.valueOf(DateUtil.cString2Timestamp(dataMap.get("insert_time"),"").getTime());
        }else{
            timestamp = "000000000000000";
        }

        if("D".equals(dataMap.get("dml_type"))){
            timestamp = timestamp+"1";
        }else{
            timestamp = timestamp+"0";
        }
        resultMap.put("operationType", dataMap.get("dml_type"));
        resultMap.put("PRIORITY", "A00");
        resultMap.put("seqid", "0");
        resultMap.put("scn",timestamp);
        resultMap.put("rowid", "0");
        resultMap.put("tranid", "0");
        resultMap.put("columnNum",dataMap.size());

        List<Map<String,String>> afterColumnList = new ArrayList<>();
        afterColumnList.add(dataMap);
        resultMap.put("afterColumnList",afterColumnList);

        String json = JSON.toJSONString(resultMap);
        JsonEntity jsonEntity = new JsonEntity();
        jsonEntity.setJson(json);
        jsonEntity.setKey(Long.toString(System.currentTimeMillis()));

        return jsonEntity;
    }


    @Override
    protected void after() {
        PrintLogUtil.printLog("-----------------finish job time:"+DateUtil.getCurrentDateTime("")+"------------------");
    }
}
