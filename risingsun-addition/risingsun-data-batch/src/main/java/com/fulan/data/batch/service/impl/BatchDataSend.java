package com.fulan.data.batch.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.data.batch.common.GetMultiLevelComCodeServiceImpl;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.data.batch.util.BasicTypeToString;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.producer.KafkaDriver;
import com.fulan.kafka.service.impl.DataSync2KafkaImpl;
import com.google.common.collect.Lists;
import org.apache.commons.lang.StringUtils;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import scala.reflect.ClassManifestFactory;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/19 13:54
 * @Description: 批量数据投递kafka
 * @Version: 1.0
 */
public class BatchDataSend extends AbstractService {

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
            if("intermediate process".equals(entity.getStage())){
                continue;
            }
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
                    String ifSaveHbase = paramProperties.getProperty("ifSaveHbase");
                    Producer<String, String> producer = KafkaDriver.getKafkaProducer();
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
                        String key = StringUtils.defaultIfEmpty(row.getAs("key"),
                                DateUtil.formatDateToString(new Date(), DateUtil.PATTERN_DATE));
                        data.remove("key");
                        if("1".equals(ifSaveHbase)){
                            String hbaseTableName = Constants.DEST_PARTION + tableName.toUpperCase();
                            HbaseOperation.putOne(hbaseTableName,Constants.HBASE_TABLES_FAMILY,key,data,3);
                        }
                        DataSync2KafkaImpl.sendSyncJsonToKafka(producer, topic, tableName, key, data);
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
        PrintLogUtil.printLog("-----------------finish job time:"+DateUtil.getCurrentDateTime("")+"------------------");
    }

}
