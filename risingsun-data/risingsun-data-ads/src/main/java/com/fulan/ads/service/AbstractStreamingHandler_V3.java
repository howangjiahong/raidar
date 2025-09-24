package com.fulan.ads.service;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.auth.ClusterAuthentication;
import com.fulan.hbase.constants.HbaseSystemConfig;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.kafka.constants.KafkaSystemConfig;
import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.kafka.util.ZookeeperUtil;
import com.fulan.ods.exception.service.impl.GrimReaperExceptionServiceImpl;
import com.fulan.ods.exception.service.impl.MessageExceptionServiceImpl;
import com.fulan.ods.model.OriginalMessage;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.spark.SparkConf;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka010.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Tuple2;

import java.io.IOException;
import java.io.Serializable;
import java.net.URISyntaxException;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

/**
 * @Author JiangDexiang
 * @Version 1.0
 * @Date 2020/11/25 17:00
 * @Description 使用 transform 对数据进行初步转换，并且保存批次信息到 AtomicReference<OffsetRange[]>对象
 * 使用reduceByKey对当前数据进行去重，所有的流程执行完成后，通过 AtomicReference<OffsetRange[]>对象提交批次信息到ZK
 */
public abstract class AbstractStreamingHandler_V3 implements Serializable, IConsumerStreamingService{
    private static final long serialVersionUID = 5451421051424059942L;
    protected Logger logger = LoggerFactory.getLogger(AbstractStreamingHandler.class);
    private String stopGracefullyOnshutdown = "false";
    private IOffsetService iOffsetService;
    private transient JavaStreamingContext jssc = null;
    private String env = "";
    private String system = "";
    private String topic = "";
    private String brokers = "";
    private String groupid = "";
    private String offsetReset = "latest";
    private String runModel = "async";
    private String batchTime = "";
    private String appName = "";
    final AtomicReference<OffsetRange[]> atomicOffsetRanges = new AtomicReference<>();

    public AbstractStreamingHandler_V3() {
    }

    private boolean initializationParameters(String[] args) {
        if (args != null && args.length >= 6) {
            String env = args[0];
            String topic = args[1];
            String groupId = args[2];
            String appName = args[3];
            String autoOffset = args[4];
            String batchTime = args[5];
            String runMode = args[6];
            this.env = env.trim();
            System.setProperty("env", this.env);
            this.topic = topic.trim();
            this.brokers = KafkaSystemConfig.getInstance().getKafkaBrokers();
            this.groupid = groupId.trim();
            this.offsetReset = autoOffset.trim();
            this.runModel = runMode.trim();
            this.batchTime = batchTime.trim();
            this.appName = appName.trim();
            this.iOffsetService = new OffsetServiceHBaseImpl();
            PrintLogUtil.printLog("----------->> env : " + env);
            PrintLogUtil.printLog("----------->> topic : " + topic);
            PrintLogUtil.printLog("----------->> groupId : " + groupId);
            PrintLogUtil.printLog("----------->> appName : " + appName);
            PrintLogUtil.printLog("----------->> autoOffset : " + autoOffset);
            PrintLogUtil.printLog("----------->> batchTime : " + batchTime);
            PrintLogUtil.printLog("----------->> runModel : " + runMode);
            if (!StringUtils.equals(env, "dev") && !StringUtils.equals(env, "local") && !StringUtils.equals(env, "pro") && !StringUtils.equals(env, "pro_test")) {
                return false;
            } else if (!StringUtils.equals(autoOffset, "latest") && !StringUtils.equals(autoOffset, "earliest")) {
                return false;
            } else {
                return StringUtils.equalsIgnoreCase(runMode, "async") || StringUtils.equalsIgnoreCase(runMode, "sync");
            }
        } else {
            return false;
        }
    }

    private void doAuth() {
        try {
            if ("local".equals(this.env)) {
                PrintLogUtil.println("--------------------------->>>>>local auth !!!!!");
                String userPrincipal = HbaseSystemConfig.getInstance().getUserPrincipal();
                ClusterAuthentication.authLocal(userPrincipal);
            } else {
                PrintLogUtil.println("--------------------------->>>>>cluster Auth !!!!!");
            }

            PrintLogUtil.println("--------------------------->>>>>Cluster Auth success!!!!!");
        } catch (IOException var2) {
            this.logger.error(var2.getMessage(), var2);
        } catch (URISyntaxException var3) {
            this.logger.error(var3.getMessage(), var3);
        }

    }

    private void initializeConnection(String[] args) {
        try {
            Duration batchDuration = Durations.seconds(Long.parseLong(this.batchTime));
            SparkConf conf = (new SparkConf()).setAppName(this.appName);
            conf.set("spark.hbase.obtainToken.enabled", "true");
            conf.set("spark.inputFormat.cache.enabled", "false");
            conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer");
            conf.set("spark.streaming.stopGracefullyOnShutdown", this.stopGracefullyOnshutdown);
            if ("local".equals(this.env)) {
                conf.setMaster("local[2]");
            }

            this.jssc = new JavaStreamingContext(conf, batchDuration);
        } catch (Exception var4) {
            var4.printStackTrace();
            this.logger.error(var4.getMessage(), var4);
        }

    }

    private void defineProcess() {
        try {
            Map<TopicPartition, Long> fromOffsets = ZookeeperUtil.getTopicOffsetFromZk(this.topic, this.groupid, this.offsetReset);
            HashMap<String, Object> kafkaParams = new HashMap();
            kafkaParams.put("metadata.broker.list", this.brokers);
            kafkaParams.put("bootstrap.servers", this.brokers);
            kafkaParams.put("group.id", this.groupid);
            kafkaParams.put("auto.offset.reset", this.offsetReset);
            kafkaParams.put("key.deserializer", StringDeserializer.class);
            kafkaParams.put("value.deserializer", StringDeserializer.class);
            JavaInputDStream<ConsumerRecord<String, String>> stream = KafkaUtils.createDirectStream(this.jssc, LocationStrategies.PreferConsistent(), ConsumerStrategies.Assign(fromOffsets.keySet(), kafkaParams, fromOffsets));


            JavaDStream<OriginalMessage> javaReduceStream = stream.transform(rdd -> {
                final OffsetRange[] offsetRanges = ((HasOffsetRanges) rdd.rdd()).offsetRanges();
                atomicOffsetRanges.set(offsetRanges);
                JavaPairRDD<String, OriginalMessage> javaPairRDD = rdd.mapPartitionsToPair(it -> {
                    Integer taskPartition = TaskContext.getPartitionId();
                    OffsetRange offsetRange = offsetRanges[taskPartition];
                    Map<String, String> offsetRangeInfo = getOffsetRange(offsetRange, this.groupid);
                    List<Tuple2<String, OriginalMessage>> tuple2List = new ArrayList<>();
                    List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<>();
                    while (it.hasNext()) {
                        ConsumerRecord<String, String> consumerRecord = it.next();
                        consumerRecordList.add(consumerRecord);
                        String offset = Long.toString(consumerRecord.offset());
                        PrintLogUtil.println_monitor("consumer","foreach","partition:"+consumerRecord.partition()+";offset:"+offset);
                        OriginalMessage message = new OriginalMessage(initSystemCode(), consumerRecord.value(), offsetRangeInfo,offset);
                        message.setConsumerRecord(consumerRecord);
                        String key = message.getSourceSystem()
                                + message.getTableName()
                                + message.getSourceRowkey();
                        Tuple2<String, OriginalMessage> tuple2 = new Tuple2(key,message);
                        tuple2List.add(tuple2);
                    }
                    /**
                     * 保存所有数据的offset_detail_info
                     */
                    if(consumerRecordList.size()>0){
                        IOffsetService iOffsetService = new OffsetServiceHBaseImpl();
                        iOffsetService.batchSaveOffsetDetailInfo(consumerRecordList);
                    }
                    return tuple2List.iterator();
                });
                JavaPairRDD<String, OriginalMessage> javaPairRDD1 = javaPairRDD.reduceByKey((message1, message2) -> {
                    OriginalMessage resultOriginalMessage = message1;
                    String offsetNotNeedKey = getOffsetDetailKey(message2.getConsumerRecord());
                    String scn1 = StringUtils.defaultIfEmpty(message1.getScn(),Constants.SPACE);
                    String scn2 = StringUtils.defaultIfEmpty(message2.getScn(),Constants.SPACE);

                    if (scn2.compareTo(scn1)>=0) {
                        resultOriginalMessage = message2;
                        offsetNotNeedKey = getOffsetDetailKey(message1.getConsumerRecord());
                    }

                    /**
                     * 将被过滤的数据删除offsetDetailInfo
                     */
                    PrintLogUtil.println_monitor("reduceByKey","notNeed",offsetNotNeedKey);
                    List<String> offsetNotNeedList = new ArrayList<>();
                    offsetNotNeedList.add(offsetNotNeedKey);
                    IOffsetService iOffsetService = new OffsetServiceHBaseImpl();
                    iOffsetService.batchDeleteOffsetDetailInfo(offsetNotNeedList);
                    return resultOriginalMessage;
                });

                JavaRDD<OriginalMessage> messageRdd = javaPairRDD1.mapPartitions(it -> {
                    List<OriginalMessage> originalMessageList = new ArrayList<>();
                    while (it.hasNext()) {
                        OriginalMessage originalMessage = it.next()._2;
                        originalMessageList.add(originalMessage);
                    }
                    return originalMessageList.iterator();
                });
                return messageRdd;
            });
            javaReduceStream.foreachRDD(rdd -> {
                boolean isRddSuccess = true;
                try {
                    if (KafkaEnvConstant.RUN_MODEL_ASYNC.equals(this.runModel)) {
                        rdd.foreachPartitionAsync(it -> {
                            handleBatchData(it);
                        });
                    } else {
                        rdd.foreachPartition(it -> {
                           handleBatchData(it);
                        });
                    }
                } catch (Exception e) {
                    isRddSuccess = false;
                }
                if(isRddSuccess){
                    /*
                     * @Author JiangDexiang
                     * @Version  1.0
                     * @Date 2020/11/25 16:38
                     * @Description 由于reduceByKey会过滤一批数据，该部分数据不会执行提交zk的操作，因此在transform内通过
                     *  atomicOffsetRanges 保存下所有的批次信息，在流程执行完成后统一提交zk
                     */
                    ZookeeperUtil.saveOffsetToZK(atomicOffsetRanges.get(), this.groupid);
                }
            });
        } catch (Exception var8) {
            var8.printStackTrace();
            this.logger.error(var8.getMessage(), var8);
        }

    }

    private void startStreamProcessing() {
        if (this.jssc != null) {
            try {
                this.jssc.start();
                this.jssc.awaitTermination();
            } catch (Exception var2) {
                this.logger.error(var2.getMessage(), var2);
            }
        }
    }

    @Override
    public void sparkStreamingProcess(String[] args) {
        boolean initSuccess = this.initializationParameters(args);
        if (initSuccess) {
            this.doAuth();
            this.initializeConnection(args);
            this.defineProcess();
            this.startStreamProcessing();
        }
    }


    private boolean handleBatchData(Iterator<OriginalMessage> iterator) {
        try {
            int batchSize = 100;
            List<ConsumerRecord<String, String>> dataList = new ArrayList();
            this.system = this.initSystemCode();
            Map<String,String> batchOffsetMap = new HashMap<>();
            iterator.forEachRemaining(originalMessage -> {
                ConsumerRecord<String, String> consumerRecord = originalMessage.getConsumerRecord();
                PrintLogUtil.println_monitor("handleData","foreach","partition:"+consumerRecord.partition()+";"+"offset:"+consumerRecord.offset());
                dataList.add(consumerRecord);
                if (dataList.size() % batchSize == 0) {
                    this.handle(this.system, dataList, batchOffsetMap);
                    dataList.clear();
                }
            });
            if (!dataList.isEmpty()) {
                this.handle(this.system, dataList, batchOffsetMap);
                dataList.clear();
            }
            return true;
        }catch (Exception var8) {
            PrintLogUtil.println("----------------->>>>> handle RDD data error : " + var8.getMessage());
            this.logger.error(var8.getMessage(), var8);
            return false;
        }
    }

    public Map<String, String> getOffsetRange(OffsetRange offsetRange, String groupid) {
        Map<String, String> map = new HashMap();
        map.put("k_partitionid", String.valueOf(offsetRange.partition()));
        map.put("k_topicid", offsetRange.topic());
        map.put("k_start_offset", String.valueOf(offsetRange.fromOffset()));
        map.put("k_end_offset", String.valueOf(offsetRange.untilOffset()));
        map.put("k_groupId", groupid);
        return map;
    }

    public String getTopic() {
        return this.topic;
    }

    public void setStopGracefullyOnshutdown(String stopGracefullyOnshutdown) {
        this.stopGracefullyOnshutdown = stopGracefullyOnshutdown;
    }


    /**
     * 将过滤数据的offsetDetail表主键进行拼接
     * @param consumerRecord
     * @return
     */
    private String getOffsetDetailKey(ConsumerRecord consumerRecord){
        String topic = consumerRecord.topic();
        Long offset = consumerRecord.offset();
        Integer partition = consumerRecord.partition();

        String rowkey = Md5Utils.md5(topic).substring(0, 6) + Constants.ROWKEY_DEMILITER
                + offset + Constants.ROWKEY_DEMILITER
                + partition + Constants.ROWKEY_DEMILITER
                + topic;
        return rowkey;
    }
}
