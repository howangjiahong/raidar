package com.fulan.ads.service;

import com.fulan.ads.exception.StreamingException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.auth.ClusterAuthentication;
import com.fulan.hbase.constants.HbaseSystemConfig;
import com.fulan.kafka.constants.KafkaSystemConfig;
import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.kafka.util.ZookeeperUtil;
import com.fulan.ods.model.OriginalMessage;
import java.io.IOException;
import java.io.Serializable;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.spark.SparkConf;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFlatMapFunction;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaPairDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka010.ConsumerStrategies;
import org.apache.spark.streaming.kafka010.HasOffsetRanges;
import org.apache.spark.streaming.kafka010.KafkaUtils;
import org.apache.spark.streaming.kafka010.LocationStrategies;
import org.apache.spark.streaming.kafka010.OffsetRange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Tuple2;

/**
 * @Author JiangDexiang
 * @Version  1.0
 * @Date 2020/11/25 17:00
 * @Description  使用 transform 对数据进行初步转换，并且保存批次信息到 AtomicReference<OffsetRange[]>对象
 *  使用reduceByKey对当前数据进行去重，所有的流程执行完成后，通过 AtomicReference<OffsetRange[]>对象提交批次信息到ZK
 */
public abstract class AbstractStreamingHandler_V2 implements Serializable, IConsumerStreamingService {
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
    public AbstractStreamingHandler_V2() {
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

            JavaDStream<OriginalMessage> stream2 = stream.transform(new Function<JavaRDD<ConsumerRecord<String, String>>, JavaRDD<OriginalMessage>>() {
                @Override
                public JavaRDD<OriginalMessage> call(JavaRDD<ConsumerRecord<String, String>> consumerRecordJavaRDD) throws Exception {
                    final OffsetRange[] offsetRanges = ((HasOffsetRanges)consumerRecordJavaRDD.rdd()).offsetRanges();
                    atomicOffsetRanges.set(offsetRanges);
                    JavaRDD<OriginalMessage> rdd = consumerRecordJavaRDD.mapPartitions(new FlatMapFunction<Iterator<ConsumerRecord<String, String>>, OriginalMessage>() {
                        @Override
                        public Iterator<OriginalMessage> call(Iterator<ConsumerRecord<String, String>> consumerRecordIterator) throws Exception {
                            Map<String, String> offsetInfo = new HashMap();
                            ArrayList resultList = new ArrayList();
                            Integer taskPartition = TaskContext.getPartitionId();
                            while(consumerRecordIterator.hasNext()) {
                                ConsumerRecord<String, String> consumerRecord = consumerRecordIterator.next();
                                offsetInfo.put("k_start_offset", consumerRecord.offset() + "");
                                offsetInfo.put("k_end_offset", consumerRecord.offset() + "");

                                offsetInfo.put("groupId", groupid);
                                OriginalMessage message = new OriginalMessage(initSystemCode(), consumerRecord.value(), false);
                                message.setConsumerRecord(consumerRecord);
                                message.setOffsetRanges(offsetRanges);
                                message.setTaskPartition(taskPartition);
                                resultList.add(message);
                            }
                            return resultList.iterator();
                        }
                    });
                    return rdd;
                }
            });
            JavaPairDStream<String, OriginalMessage> pairDStream = stream2.mapPartitionsToPair(new PairFlatMapFunction<Iterator<OriginalMessage>, String, OriginalMessage>() {
                @Override
                public Iterator<Tuple2<String, OriginalMessage>> call(Iterator<OriginalMessage> consumerRecordIterator) {
                    Map<String, String> offsetInfo = new HashMap();
                    ArrayList resultList = new ArrayList();

                    while(consumerRecordIterator.hasNext()) {
                        OriginalMessage consumerRecord = consumerRecordIterator.next();
                        offsetInfo.put("k_start_offset", consumerRecord.getConsumerRecord().offset() + "");
                        offsetInfo.put("k_end_offset", consumerRecord.getConsumerRecord().offset() + "");
                        offsetInfo.put("groupId", AbstractStreamingHandler_V2.this.groupid);
                        Tuple2<String, OriginalMessage> tuple2 = new Tuple2(
                                consumerRecord.getSourceSystem()
                                        + consumerRecord.getTableName()
                                        + consumerRecord.getSourceRowkey()
                                , consumerRecord);
                        resultList.add(tuple2);
                    }
                    return resultList.iterator();
                }
            });
            /**
             * @Author JiangDexiang
             * @Version  1.0
             * @Date 2020/11/25 16:37
             * @Description 这个操作过滤一部分数据
             */
            JavaPairDStream<String, OriginalMessage> reducePairDStream = pairDStream.reduceByKey(new Function2<OriginalMessage, OriginalMessage, OriginalMessage>() {
                @Override
                public OriginalMessage call(OriginalMessage sourceRecode, OriginalMessage sourceRecode2) {
                    if (sourceRecode.getScn().compareTo(sourceRecode2.getScn()) > 0) {
                       return sourceRecode;
                    } else {
                        return sourceRecode2;
                    }
                }
            });
            reducePairDStream.foreachRDD((consumerRdd) -> {
                if ("async".equals(this.runModel)) {
                    consumerRdd.foreachPartitionAsync((consumerRecords) -> {
                        System.setProperty("env", this.env);
                        while(consumerRecords.hasNext()) {
                            Tuple2<String, OriginalMessage> tuple2 = consumerRecords.next();
                            this.handleRDD(tuple2, tuple2._2.getOffsetRanges(),
                                    tuple2._2.getTaskPartition(), this.groupid);
                        }
                        /*
                         * @Author JiangDexiang
                         * @Version  1.0
                         * @Date 2020/11/25 16:38
                         * @Description 由于reduceByKey会过滤一批数据，该部分数据不会执行提交zk的操作，因此在transform内通过
                         *  atomicOffsetRanges 保存下所有的批次信息，在流程执行完成后统一提交zk
                         */
                        ZookeeperUtil.saveOffsetToZK(atomicOffsetRanges.get(), this.groupid);
                    });
                } else {
                    consumerRdd.foreachPartition((consumerRecords) -> {
                        System.setProperty("env", this.env);
                        while(consumerRecords.hasNext()) {
                            Tuple2<String, OriginalMessage> tuple2 = consumerRecords.next();
                            this.handleRDD(tuple2, tuple2._2.getOffsetRanges(),
                                    tuple2._2.getTaskPartition(), this.groupid);
                        }
                        /*
                         * @Author JiangDexiang
                         * @Version  1.0
                         * @Date 2020/11/25 16:38
                         * @Description 由于reduceByKey会过滤一批数据，该部分数据不会执行提交zk的操作，因此在transform内通过
                         *  atomicOffsetRanges 保存下所有的批次信息，在流程执行完成后统一提交zk
                         */
                        ZookeeperUtil.saveOffsetToZK(atomicOffsetRanges.get(), this.groupid);
                    });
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



    private final void handleRDD(Tuple2<String, OriginalMessage> stringJavaRDD, OffsetRange[] offsetRanges, int partitionSign, String groupId) throws StreamingException {
        try {
            OffsetRange offsetRange = offsetRanges[partitionSign];
            this.iOffsetService.saveOffsetInfo(offsetRange);
            Map<String, String> batchOffsetInfo = this.getOffsetRange(offsetRange, groupId);
            boolean result = this.handleBatchData(stringJavaRDD, batchOffsetInfo);
            if (result) {
                ZookeeperUtil.saveOffsetToZK(offsetRanges, partitionSign, groupId);
                this.iOffsetService.deleteOffsetInfo(offsetRange);
            }
        } catch (Exception var8) {
            var8.printStackTrace();
            this.logger.error(var8.getMessage(), var8);
        }

    }

    private boolean handleBatchData(Tuple2<String, OriginalMessage> stringJavaRDD, Map<String, String> batchOffsetInfo) {
        try {
            int batchSize = 100;
            List<ConsumerRecord<String, String>> dataList = new ArrayList();
            this.system = this.initSystemCode();
            ConsumerRecord<String, String> consumerRecord = stringJavaRDD._2.getConsumerRecord();
            String value = consumerRecord.value();
            if (StringUtils.isEmpty(value)) {
                return true;
            } else {
                dataList.add(consumerRecord);
                if (dataList.size() % batchSize == 0) {
                    this.handle(this.system, dataList, batchOffsetInfo);
                    dataList.clear();
                }

                if (!dataList.isEmpty()) {
                    this.handle(this.system, dataList, batchOffsetInfo);
                    dataList.clear();
                }

                return true;
            }
        } catch (OffsetOutOfRangeException var7) {
            var7.printStackTrace();
            return true;
        } catch (Exception var8) {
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
}
