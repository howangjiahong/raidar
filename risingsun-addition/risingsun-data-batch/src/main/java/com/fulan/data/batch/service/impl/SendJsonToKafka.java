package com.fulan.data.batch.service.impl;

import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.kafka.producer.SendKafkaSubInfo;
import com.fulan.kafka.service.ISendKafkaService;
import com.fulan.kafka.service.impl.SendKafkaServiceImpl;
import org.apache.commons.lang.StringUtils;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import scala.reflect.ClassManifestFactory;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Properties;

/**
 * @CLASSNAME SendJsonToKafka
 * @DESCRIPTION 将json投递到指定topic
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/29 15:17
 * @VSERSION 1.0
 **/
public class SendJsonToKafka extends AbstractService {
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
            PrintLogUtil.printLog("---------->>>>>sql:" + sql);
            Dataset<Row> df = sqlContext.sql(sql);
            Properties properties = entity.getParams();
            Broadcast<Properties> paramsBroadcast = sc.broadcast(properties, ClassManifestFactory.classType(Properties.class));

            df.toJavaRDD().foreachPartition(rowIterator -> {
                try {
                    Properties paramProperties = paramsBroadcast.getValue();
                    String tableName = paramProperties.getProperty("tableName");
                    String topic = paramProperties.getProperty("topic");
                    ISendKafkaService sendKafkaService = new SendKafkaServiceImpl();
                    List<SendKafkaSubInfo> sendKafkaSubInfoList = new ArrayList<>();
                    while (rowIterator.hasNext()) {
                        Row row = rowIterator.next();
                        String key = StringUtils.defaultIfEmpty(row.getAs("key"),
                                DateUtil.formatDateToString(new Date(), DateUtil.PATTERN_DATE));
                        String json = StringUtils.defaultIfEmpty(row.getAs("json"),"");
                        if(StringUtils.isEmpty(json)){
                            continue;
                        }
                        SendKafkaSubInfo sendKafkaSubInfo = new SendKafkaSubInfo();
                        sendKafkaSubInfo.setRowkey(key);
                        sendKafkaSubInfo.setJson(json);
                        sendKafkaSubInfo.setType("sendJson");
                        sendKafkaSubInfo.setTarTopic(topic);
                        sendKafkaSubInfo.setTableName(tableName);
                        sendKafkaSubInfoList.add(sendKafkaSubInfo);
                    }
                    sendKafkaService.batchSendKafka(sendKafkaSubInfoList);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
            PrintLogUtil.println(">>>>>>>>>>>>>>>>>>>>>>>>> 投递拉取的数据量："+df.count());
        }
    }

    @Override
    protected void after() {

    }
}
