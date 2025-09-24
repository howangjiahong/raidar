package com.fulan.kafka.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.dao.IOffsetDao;
import com.fulan.kafka.dao.impl.OffsetDaoImpl;
import com.fulan.kafka.service.IOffsetService;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.spark.streaming.kafka010.OffsetRange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Serializable;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class OffsetServiceHBaseImpl implements Serializable,IOffsetService {

    private static Logger logger = LoggerFactory.getLogger(OffsetServiceHBaseImpl.class);
    IOffsetDao offsetDao = new OffsetDaoImpl();

    @Override
    public void deleteOffsetDetailInfo(String topic, String partition, String offset) {
        String rowkey = Md5Utils.md5(topic).substring(0, 6) + Constants.ROWKEY_DEMILITER
                + offset + Constants.ROWKEY_DEMILITER
                + partition + Constants.ROWKEY_DEMILITER
                + topic;
        offsetDao.deleteOffsetDetailInfo(rowkey);
    }


    @Override
    public void batchSaveOffsetDetailInfo(List<ConsumerRecord<String,String>> consumerRecordList) {
        List<Put> putList = new ArrayList<Put>();
        consumerRecordList.forEach(consumerRecord -> {
            String topic = consumerRecord.topic();
            String offset = Long.toString(consumerRecord.offset());
            String partition = Long.toString(consumerRecord.partition());

            String rowkey = Md5Utils.md5(topic).substring(0, 6) + Constants.ROWKEY_DEMILITER
                    + offset + Constants.ROWKEY_DEMILITER
                    + partition + Constants.ROWKEY_DEMILITER
                    + topic;
            Put put = new Put(Bytes.toBytes(rowkey));
            HbaseOperation.addColumn(put,Constants.HBASE_TABLES_FAMILY,
                    Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(""));
            HbaseOperation.addColumn(put,Constants.HBASE_TABLES_FAMILY,
                    "json", consumerRecord.value());
            putList.add(put);
        });
        offsetDao.batchSaveOffsetDetailInfo(putList);
    }

    @Override
    public void batchDeleteOffsetDetailInfo(List<String> rowKeyList){
        offsetDao.batchDeleteOffsetDetailInfo(rowKeyList);
    }

    @Override
    public void saveOffsetDetailInfo(String topic, String partition, String offset) {
        try {
            String rowkey = Md5Utils.md5(topic).substring(0, 6) + "|"
                    + offset + Constants.ROWKEY_DEMILITER
                    + partition + Constants.ROWKEY_DEMILITER
                    + topic;
            Map<String, String> offsetMap = new HashMap<String, String>();
            offsetMap.put(Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(""));
            offsetDao.saveOffsetDetailInfo(rowkey, offsetMap);
        } catch (Exception e) {
            logger.error(e.getMessage(),e);
        }
    }

    @Override
    public void saveOffsetInfo(OffsetRange offsetRange) {
        try {
            String fromOffset = String.valueOf(offsetRange.fromOffset());
            String untilOffset = String.valueOf(offsetRange.untilOffset());
            String partition = String.valueOf(offsetRange.partition());
            String topic = offsetRange.topic();
            String rowkey = fromOffset + Constants.ROWKEY_DEMILITER + untilOffset +
                    Constants.ROWKEY_DEMILITER + partition + Constants.ROWKEY_DEMILITER + topic;
            String etl_crt_tm = DateUtil.formatDateToString(new Date(), DateUtil.DEFAULT_DATE_FORMAT);

            Map<String, String> dataMap = new HashMap<String, String>();
            dataMap.put(Constants.ETL_CRT_TM, etl_crt_tm);
            offsetDao.saveOffsetInfo(rowkey, dataMap);
        } catch (Exception e) {
            logger.error(e.getMessage(), e);
        }
    }

    @Override
    public void deleteOffsetInfo(OffsetRange offsetRange) {
        String fromOffset = String.valueOf(offsetRange.fromOffset());
        String untilOffset = String.valueOf(offsetRange.untilOffset());
        String partition = String.valueOf(offsetRange.partition());
        String topic = offsetRange.topic();
        String rowkey = fromOffset + Constants.ROWKEY_DEMILITER + untilOffset +
                Constants.ROWKEY_DEMILITER + partition + Constants.ROWKEY_DEMILITER + topic;
        offsetDao.deleteOffsetInfo(rowkey);
    }



}
