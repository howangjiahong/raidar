package com.fulan.data.batch.service.impl;

import com.alibaba.fastjson.JSON;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.data.batch.util.BasicTypeToString;
import com.fulan.kafka.producer.SendKafkaSubInfo;
import com.fulan.kafka.service.ISendKafkaService;
import com.fulan.kafka.service.impl.SendKafkaServiceImpl;
import com.google.common.collect.Lists;
import org.apache.commons.lang.StringUtils;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import scala.reflect.ClassManifestFactory;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * @CLASSNAME BatchDataSendZHLP
 * @DESCRIPTION 将数据转化为json,供系统内部消费
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/10/15 14:40
 * @VSERSION 1.0
 **/
public class BatchDataSendZHLP extends AbstractService {
    @Override
    protected void before() {

    }

    @Override
    protected void service(List<SQLEntity> sqlList) {
        if (sqlList == null) {
            return;
        }
        for (SQLEntity entity : sqlList) {
            String sql = entity.getSql();
            PrintLogUtil.printLog("---------->>>>>sql:"+sql);
            Dataset<Row> df = sqlContext.sql(sql);
            List<String> columns = Lists.newArrayList(df.columns());
            Broadcast<List<String>> needColumnsBroadcast = sc.broadcast(columns, ClassManifestFactory.classType(List.class));
            Properties properties = entity.getParams();
            Broadcast<Properties> paramsBroadcast = sc.broadcast(properties, ClassManifestFactory.classType(Properties.class));

            df.toJavaRDD().foreachPartition(rowIterator -> {
                try {
                    List<String> columnList = needColumnsBroadcast.getValue();
                    Properties paramProperties = paramsBroadcast.getValue();
                    String tableName = paramProperties.getProperty("tableName");
                    String topic = paramProperties.getProperty("topic");
                    String system = paramProperties.getProperty("system");
                    ISendKafkaService sendKafkaService = new SendKafkaServiceImpl();
                    List<SendKafkaSubInfo> sendKafkaSubInfoList = new ArrayList<>();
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
                        String json = convertJson(data,tableName,system);
                        String key = StringUtils.defaultIfEmpty(row.getAs("key"),
                                DateUtil.formatDateToString(new Date(), DateUtil.PATTERN_DATE));
                        SendKafkaSubInfo sendKafkaSubInfo = new SendKafkaSubInfo();
                        sendKafkaSubInfo.setRowkey(key);
                        sendKafkaSubInfo.setTableName(tableName);
                        sendKafkaSubInfo.setTarTopic(topic);
                        sendKafkaSubInfo.setType("zhlp_convertJson");
                        sendKafkaSubInfo.setJson(json);
                        sendKafkaSubInfo.setSysCode(system);
                        sendKafkaSubInfoList.add(sendKafkaSubInfo);
                    }
                    sendKafkaService.batchSendKafka(sendKafkaSubInfoList);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
        }
    }

    @Override
    protected void after() {
        PrintLogUtil.printLog("-----------------finish job time:"+DateUtil.getCurrentDateTime("")+"------------------");
    }

    public  String  convertJson(Map<String,String> dataMap,String tableName,String system){
        Map<String,Object> resultMap = new HashMap<>();
        resultMap.put("owner", system);
        resultMap.put("tableName", tableName.toUpperCase());
        resultMap.put("loaderTime",DateUtil.getCurrentDateTime(""));
        resultMap.put("opTs", DateUtil.getCurrentDateTime(""));
        resultMap.put("operationType", "I");
        resultMap.put("PRIORITY", "A00");
        resultMap.put("seqid", "0");
        resultMap.put("scn",Long.toString(new Date().getTime()));
        resultMap.put("rowid", "0");
        resultMap.put("tranid", "0");
        resultMap.put("columnNum",dataMap.size());

        List<Map<String,String>> afterColumnList = new ArrayList<>();
        afterColumnList.add(dataMap);
        resultMap.put("afterColumnList",afterColumnList);

        String json = JSON.toJSONString(resultMap);
        return json;
    }




}
