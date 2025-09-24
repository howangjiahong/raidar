package com.fulan.kafka.service.impl;

import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.addition.chain.AbstractChainHandler;
import com.fulan.kafka.constants.TopicConfig;
import com.fulan.kafka.dao.IOffsetDao;
import com.fulan.kafka.dao.impl.OffsetDaoImpl;
import com.fulan.kafka.enumeration.SyncTypeEnum;
import com.fulan.kafka.producer.KafkaDriver;
import com.fulan.kafka.producer.SendKafkaSubInfo;
import com.fulan.kafka.service.ISendKafkaService;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME DataSync2KafkaImpl
 * @DESCRIPTION 数据变更同步
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/3 15:22
 * @VSERSION 1.0
 **/
public class DataSync2KafkaImpl {
    protected static Logger logger = LoggerFactory.getLogger(DataSync2KafkaImpl.class);
    public static volatile Map<String, HashSet<String>> dataChangeMap_toKafka = new HashMap<String, HashSet<String>>();
    public static final String DELIMITER = "_KFKFL_";
    public static final String tableName = Constants.DATA_TO_BACKUP_OR_KANBAN_UPD;
    public static ISendKafkaService sendKafkaService = new SendKafkaServiceImpl();

    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description //数据同步
     * @Date 16:46 2020/9/3
     * @Param []
     **/
    public static void dataSync(AbstractChainHandler filter) {
        sendSyncJsonToKafka(getThreadId(), filter);
    }

    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description //判定是否进行为同步的数据表,并记录相关同步信息
     * @Date 15:54 2020/9/3
     * @Param [tableName, rowKey ,incTopic]
     **/
    public static void topicDistribute(String tableName, String rowKey) {
        String shortTableName = getShotTableName(tableName);
        String syncTopics = getSyncTopic(shortTableName);
        if (StringUtils.isNotEmpty(syncTopics)) {
            String[] arrTopic = syncTopics.split(Constants.COMMA);
            for (String syncTopic : arrTopic) {
                SendKafkaSubInfo sendInfo = new SendKafkaSubInfo();
                sendInfo.setTarTopic(syncTopic);
                sendInfo.setTableName(tableName);
                sendInfo.setRowkey(rowKey);
                sendInfo.setJson("");
                storedDataChanged(getThreadId(), sendInfo);
            }
        }
    }

    /**
     * @return boolean
     * @Author Yunxuan.Fan
     * @Description //判定表是否是需要同步的表
     * @Date 15:49 2020/9/3
     * @Param [tableName]
     **/
    private static String getSyncTopic(String tableName) {
        String topic = TopicConfig.getInstance().getTopic(getShotTableName(tableName));
        return topic;
    }

    /**
     * @Author JiangDexiang
     * @Version 1.0
     * @Date 2020/9/18 15:55
     * @Description 返回不带空间名的表名
     */
    private static String getShotTableName(String tableName) {
        if (tableName.contains(Constants.COLON_DEMILITER)) {
            int demiliter = tableName.lastIndexOf(Constants.COLON_DEMILITER);
            return tableName.substring(demiliter + 1);
        }
        return tableName;
    }

    /**
     * @return java.lang.String
     * @Author Yunxuan.Fan
     * @Description 提取线程信息
     * @Date 15:52 2020/9/3
     * @Param []
     **/
    public static String getThreadId() {
        StringBuffer sb = new StringBuffer("");
        sb.append(ManagementFactory.getRuntimeMXBean().getName());
        sb.append("_");
        sb.append(Thread.currentThread().getName());
        sb.append("_");
        sb.append(Thread.currentThread().getId());
        return sb.toString();
    }

    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description //记录数据变更
     * @Date 15:39 2020/9/3
     * @Param [threadName, sendInfo]
     **/
    private static void storedDataChanged(String threadName, SendKafkaSubInfo sendInfo) {
        sendInfo.setThreadName(threadName);
        saveSendBkInfo(sendInfo);
        StringBuffer sb = new StringBuffer("");
        sb.append(sendInfo.getTableName());
        sb.append(DELIMITER);
        sb.append(sendInfo.getRowkey());
        sb.append(DELIMITER);
        sb.append(sendInfo.getTarTopic());
        HashSet<String> toKafka = dataChangeMap_toKafka.get(threadName);
        if (toKafka == null) {
            toKafka = new HashSet<String>();
            dataChangeMap_toKafka.put(threadName, toKafka);
        }
        toKafka.add(sb.toString());
        /**
         * 是否保存标记
         */
        if (dataChangeMap_toKafka.get(threadName).contains(sb.toString())) {
            changeSendBkInfoType(SyncTypeEnum.SYNC_MARK.getSyncType(), sendInfo);
        }
    }

    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description //同步触发记录保存
     * @Date 16:15 2020/9/3
     * @Param [sendInfo]
     **/
    public static void saveSendBkInfo(SendKafkaSubInfo sendInfo) {
        List<Put> puts = new ArrayList<>();
        String md5RowKey = sendInfo.getBakRowkey();
        Put put = new Put(Bytes.toBytes(md5RowKey));
        put.setTTL(7 * 24 * 60 * 60 * 1000L);
        String familyName = Constants.HBASE_TABLES_FAMILY;
        HbaseOperation.addColumn(put, familyName, "topic", sendInfo.getTarTopic());
        HbaseOperation.addColumn(put, familyName, "tablename", sendInfo.getTableName());
        HbaseOperation.addColumn(put, familyName, "pk", sendInfo.getRowkey());
        HbaseOperation.addColumn(put, familyName, "threadname", sendInfo.getThreadName());
        HbaseOperation.addColumn(put, familyName, "json", sendInfo.getJson());
        HbaseOperation.addColumn(put, familyName, "create_tm", DateUtil.formatDateToString(new Date(), DateUtil.DEFAULT_DATE_FORMAT));
        HbaseOperation.addColumn(put, familyName, "type", sendInfo.getType());
        puts.add(put);
        HbaseOperation.batchPut(puts, tableName, 3);
    }

    public static void deleteSendBkInfo(SendKafkaSubInfo sendInfo) {
        HbaseOperation.deleteRow(tableName, sendInfo.getBakRowkey());
    }

    /**
     * @return void
     * @Author
     * @Description 实时消费程序同步线程数据
     * @Date 15:39 2020/9/4
     * @Param [threadName]
     **/
    public static void sendSyncJsonToKafka(String threadName, AbstractChainHandler fieldFileterHandler) {
        HashSet<String> set = dataChangeMap_toKafka.get(threadName);
        if (set == null || set.isEmpty()) {
            return;
        }
        /**
         * 读取数据，生成JSON
         */
        Producer<String, String> producer = null;
        try {
            IOffsetDao offsetDao = new OffsetDaoImpl();
            producer = KafkaDriver.getKafkaProducer();
            for (String dataInfo : set) {
                String[] arr = dataInfo.split(DELIMITER);
                String tableName = arr[0];
                String rowkey = arr[1];
                String topic = arr[2];
                try {
                    /**
                     *开始数据的投递操作
                     */
                    SendKafkaSubInfo subInfo = new SendKafkaSubInfo();
                    subInfo.setTableName(tableName);
                    subInfo.setTarTopic(topic);
                    subInfo.setThreadName(threadName);
                    subInfo.setRowkey(rowkey);
                    changeSendBkInfoType(SyncTypeEnum.SYNC_START.getSyncType(), subInfo);

                    Map<String, String> phyMap = offsetDao.resultMap(tableName, rowkey);
                    String lastTableName = getShotTableName(tableName);
                    Map<String, Object> result = new HashMap<>();
                    fieldFileterHandler.execute(topic, lastTableName, rowkey, phyMap, result);
                    /**
                     * 判定最终数据是否不进行投递
                     */
                    if (result.containsKey(Constants.RETURN_EMPTY)) {
                        boolean ifreturnEmpty = (boolean) result.get(Constants.RETURN_EMPTY);
                        if (ifreturnEmpty) {
                            deleteSendBkInfo(subInfo);
                            continue;
                        }
                    }
                    /**
                     *判定是否通过相应的filter,没有直接以在库数据集合为准
                     */
                    Map<String, String> filterDataMap = phyMap;
                    if (result.containsKey(Constants.HAS_FILTER)) {
                        boolean hasFilter = (boolean) result.get(Constants.HAS_FILTER);
                        if (hasFilter) {
                            filterDataMap = (Map<String, String>) result.get(Constants.SEND_COLUMN_MAP);
                            lastTableName = (String) result.get(Constants.TABLENAME);
                        }
                    }
                    /**
                     * 过滤成功标记为filer_success
                     */
                    if (filterDataMap.isEmpty()) {
                        changeSendBkInfoType(SyncTypeEnum.FILTER_SUCCESS.getSyncType(), subInfo);
                    }
                    String json = convertJson(lastTableName, rowkey, filterDataMap);
                    /**
                     *将数据进行投递
                     */
                    syncJsonToKafka(producer, threadName, dataInfo, json);
                } catch (Exception ex) {
                    SendKafkaSubInfo sendInfo = new SendKafkaSubInfo();
                    sendInfo.setTarTopic(topic);
                    sendInfo.setTableName(tableName);
                    sendInfo.setThreadName(threadName);
                    sendInfo.setRowkey(rowkey);
                    sendInfo.setExceptionInfo(ex);
                    changeSendBkInfoType(SyncTypeEnum.FOREACH_DATAINFO_ERROR.getSyncType(), sendInfo);
                }
            }
        } catch (Exception ex) {
            set.forEach(info -> {
                SendKafkaSubInfo sendInfo = new SendKafkaSubInfo();
                String key = StringUtils.defaultIfEmpty(info, DateUtil.getCurrentDateTime(""));
                sendInfo.setRowkey(key);
                sendInfo.setExceptionInfo(ex);
                sendKafkaService.saveException("", key, "", sendInfo);
            });
        } finally {
            /**
             *  删除不用的数据
             */
            dataChangeMap_toKafka.remove(threadName);
            KafkaDriver.closeKafkaProducer(producer);
        }

    }

    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description //将数据投递到kafka用于外部数据投递
     * @Date 15:39 2020/9/25
     * @Param [producer, topic, tableName, rowKey, data]
     **/
    public static void sendSyncJsonToKafka(Producer<String, String> producer, String topic, String tableName, String rowKey, Map<String, String> dataMap) {
        StringBuffer sb = new StringBuffer("");
        sb.append(tableName);
        sb.append(DELIMITER);
        sb.append(rowKey);
        sb.append(DELIMITER);
        sb.append(topic);
        String lastTableName = getShotTableName(tableName);
        String json = convertJson(lastTableName, rowKey, dataMap);
        syncJsonToKafka(producer, Thread.currentThread().getName(), sb.toString(), json);
    }

    /**
     * 发送消息到kafka
     *
     * @param producer
     * @param threadName
     * @param dataInfo
     * @param json
     */
    private static void syncJsonToKafka(Producer<String, String> producer, String threadName, String dataInfo, String json) {
        /**
         *没有json越过后面的处理逻辑
         */
        if (StringUtils.isEmpty(json)) {
            return;
        }
        String[] arr = dataInfo.split(DELIMITER);
        String tableName = arr[0];
        String rowkey = arr[1];
        String topic = arr[2];
        /**
         * 投递消息
         */
        SendKafkaSubInfo subInfo = new SendKafkaSubInfo();
        subInfo.setTableName(tableName);
        subInfo.setTarTopic(topic);
        subInfo.setJson(json);
        subInfo.setThreadName(threadName);
        subInfo.setRowkey(rowkey);
        changeSendBkInfoType(SyncTypeEnum.SYNC_READY.getSyncType(), subInfo);
        try {
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, rowkey, json);
            producer.send(record, new Callback() {
                @Override
                public void onCompletion(RecordMetadata recordMetadata, Exception e) {
                    if (e != null || recordMetadata == null || recordMetadata.topic() == null) {
                        /**
                         * 存储异常表
                         */
                        subInfo.setExceptionInfo(e);
                        changeSendBkInfoType(SyncTypeEnum.SYNC_KAFKA_CALLBACK_FAIL.getSyncType(), subInfo);
                    } else {
//                        subInfo.setPartition(""+recordMetadata.partition());
//                        subInfo.setOffset(""+recordMetadata.offset());
//                        changeSendBkInfoType(SyncTypeEnum.SYNC_SUCCESS.getSyncType(), subInfo);
                        /**
                         * 删除BAK表
                         */
                        deleteSendBkInfo(subInfo);
                    }
                }
            });
        } catch (Exception ex) {
            subInfo.setExceptionInfo(ex);
            changeSendBkInfoType(SyncTypeEnum.SYNC_KAFKA_UNKNOWN_ERROR.getSyncType(), subInfo);
            logger.error(ex.getMessage(), ex);
        }
    }

    /**
     * 将数据集合转换为json
     *
     * @param tableName
     * @param rowKey
     * @param dataMap
     * @return
     */
    private static String convertJson(String tableName, String rowKey, Map<String, String> dataMap) {
        try {
            if (dataMap == null) {
                return null;
            }
            Map<String, Object> resultMap = new HashMap<String, Object>();
            resultMap.put("tableName", tableName);
            resultMap.put("key", rowKey);
            resultMap.put("opTs", DateUtil.formatDateToString(new Date(), DateUtil.DEFAULT_DATE_FORMAT));
            long time = System.currentTimeMillis();
            resultMap.put("rowlock", Long.toString(time));

            dataMap.entrySet().removeIf(m ->
                    m.getKey().startsWith("sk_tab_")
                            || m.getKey().startsWith("scn_tab_")
                            || m.getKey().startsWith("target_scn_")
                            || m.getKey().startsWith("summery_sign_")
                            || m.getKey().startsWith("opertype_tab_")
                            || m.getKey().startsWith("ori_opertype_")
                            || m.getKey().startsWith("scn_opertype_")
                            || m.getKey().startsWith("district_scheduling_num_")
                            || m.getKey().startsWith("district_online_num_")
                            || m.getKey().startsWith("scn_")
                            || m.getKey().startsWith("oprationType_"));
            /**
             *将日期格式进行处理
             */
            String etlCrtTm = dataMap.get(Constants.ETL_CRT_TM);
            if (StringUtils.isNotEmpty(etlCrtTm) && etlCrtTm.length() > 19) {
                dataMap.put(Constants.ETL_CRT_TM, etlCrtTm.substring(0, 19));
            }
            String etlUpdTm = dataMap.get(Constants.ETL_UPD_TM);
            if (StringUtils.isNotEmpty(etlUpdTm) && etlUpdTm.length() > 19) {
                dataMap.put(Constants.ETL_UPD_TM, etlUpdTm.substring(0, 19));
            }
            /**
             * 操作类型设定
             */
            if (dataMap.isEmpty()) {
                resultMap.put("operationType", "D");
            }else{
                resultMap.put("operationType", "U");
            }
            if (dataMap.containsKey("rowlock")) {
                resultMap.put("rowlock", dataMap.remove("rowlock"));
            }
            if (dataMap.containsKey("operationType")) {
                resultMap.put("operationType", dataMap.remove("operationType"));
            }
            dataMap.put("rowkey", rowKey);
            List<Map<String, String>> list = new ArrayList<Map<String, String>>();
            list.add(dataMap);
            resultMap.put("afterColumnList", list);
            String json = JSONObject.toJSONString(resultMap);
            return json;
        } catch (Exception ex) {
            return null;
        }
    }

    /**
     * 标记投递数据
     *
     * @param type
     * @param sendKafkaSubInfo
     */
    public static void changeSendBkInfoType(String type, SendKafkaSubInfo sendKafkaSubInfo) {
        Map<String, String> dataMap = new HashMap<>();
        dataMap.put("type", type);
        dataMap.put("exceptionInfo", sendKafkaSubInfo.getExceptionInfo());
        dataMap.put("json", sendKafkaSubInfo.getJson());

        if (StringUtils.isNotEmpty(sendKafkaSubInfo.getPartition())) {
            dataMap.put("partition_id", sendKafkaSubInfo.getPartition());
            dataMap.put("offset_id", sendKafkaSubInfo.getOffset());
        }

//        HbaseOperation.putOne(tableName, Constants.HBASE_TABLES_FAMILY, sendKafkaSubInfo.getBakRowkey(), dataMap, 3);
    }

}
