package com.fulan.data.batch.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.producer.KafkaDriver;
import com.fulan.kafka.producer.SendKafkaSubInfo;
import com.fulan.kafka.service.ISendKafkaService;
import com.fulan.kafka.service.impl.SendKafkaServiceImpl;
import org.apache.commons.lang.StringUtils;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.kafka.clients.producer.Producer;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import scala.reflect.ClassManifestFactory;
import java.util.List;
import java.util.Properties;

/**
 * @CLASSNAME SyncJsonToKafka
 * @DESCRIPTION 定时将数据同步到前端
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/11/25 10:29
 * @VSERSION 1.0
 **/
public class SyncJsonToKafka extends AbstractService {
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
            PrintLogUtil.println(">>>>>>>>>>>>>>>>>>>>>>>>> 投递拉取的数据量："+df.count());

            df.toJavaRDD().foreachPartition(rowIterator -> {
                try {
                    ISendKafkaService sendKafkaService = new SendKafkaServiceImpl();
                    Producer<String, String> producer = KafkaDriver.getKafkaProducer();
                    while (rowIterator.hasNext()) {
                        Row row = rowIterator.next();
                        String key = StringUtils.defaultIfEmpty(row.getAs("key"),Constants.SPACE);
                        String json = StringUtils.defaultIfEmpty(row.getAs("json"),Constants.SPACE);
                        String topic = StringUtils.defaultIfEmpty(row.getAs("topic"),Constants.SPACE);
                        String tableName = StringUtils.defaultIfEmpty(row.getAs("tableName"),Constants.SPACE);

                        String rowlock = StringUtils.defaultIfEmpty(row.getAs(Constants.ROWLOCK),Constants.SPACE);
                        if(StringUtils.isEmpty(json) || StringUtils.isEmpty(key)|| StringUtils.isEmpty(rowlock)){
                            continue;
                        }
                        SendKafkaSubInfo sendKafkaSubInfo = new SendKafkaSubInfo();
                        sendKafkaSubInfo.setRowkey(key);
                        sendKafkaSubInfo.setJson(json);
                        sendKafkaSubInfo.setType("SyncJsonToKafka");
                        sendKafkaSubInfo.setTarTopic(topic);
                        sendKafkaSubInfo.setTableName(tableName);
                        boolean isSuccess = sendKafkaService.sendKafka(producer,sendKafkaSubInfo);
                        if(isSuccess){
                            HbaseOperation.checkAndDelete(Constants.DATA_TO_BACKUP_OR_KANBAN_UPD_5M,
                                    Constants.HBASE_TABLES_FAMILY,
                                    key,
                                    null,
                                    Constants.ROWLOCK,
                                    rowlock,
                                    CompareOperator.EQUAL,
                                    3);
                        }
                    }
                    KafkaDriver.closeKafkaProducer(producer);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
        }
    }

    @Override
    protected void after() {

    }
}