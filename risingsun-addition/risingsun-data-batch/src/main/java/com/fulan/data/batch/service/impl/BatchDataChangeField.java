package com.fulan.data.batch.service.impl;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.data.batch.model.JsonEntity;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.data.batch.util.BasicTypeToString;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.producer.KafkaDriver;
import com.fulan.kafka.service.impl.DataSync2KafkaImpl;
import com.google.common.collect.Lists;
import org.apache.commons.lang.StringUtils;
import org.apache.kafka.clients.producer.Producer;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import scala.reflect.ClassManifestFactory;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * @CLASSNAME BatchDataChangeField
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/2/23 9:54
 * @VSERSION 1.0
 **/
public class BatchDataChangeField extends AbstractService {
    @Override
    protected void before() {

    }

    @Override
    protected void service(List<SQLEntity> sqlList) {
        for (SQLEntity entity : sqlList) {
            String sql = entity.getSql();
            PrintLogUtil.printLog("---------->>>>>sql:" + sql);
            Dataset<Row> df = sqlContext.sql(sql);
            Properties properties = entity.getParams();
            String hiveTableName = properties.getProperty("hiveTableName");
            JavaRDD<JsonEntity> jsonEntityJavaRDD = df.toJavaRDD().mapPartitions(rowIterator -> {
                List<JsonEntity> jsonEntityList = new ArrayList<>();
                try {
                    while (rowIterator.hasNext()) {
                        Row row = rowIterator.next();
                        String json = BasicTypeToString.toString(row.getAs("json"));
                        JsonEntity jsonEntity = convertJson(json);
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


    public JsonEntity convertJson(String json) {
        JSONObject jsonObject = JSONObject.parseObject(json);
        JSONObject columnListObject = jsonObject.getJSONArray("afterColumnList").getJSONObject(0);
        columnListObject.fluentPut("operate_type","0");
        columnListObject.fluentPut("operate_time","2021-02-23 06:37:32");

        JSONArray jsonArray = new JSONArray();
        jsonArray.add(columnListObject);
        jsonObject = jsonObject.fluentPut("afterColumnList",columnListObject);

        String newJson = jsonObject.toJSONString();
        JsonEntity jsonEntity = new JsonEntity();
        jsonEntity.setJson(newJson);
        jsonEntity.setKey(Long.toString(System.currentTimeMillis()));
        return jsonEntity;
    }


    @Override
    protected void after() {
        PrintLogUtil.printLog("-----------------finish job time:" + DateUtil.getCurrentDateTime("") + "------------------");
    }

}
