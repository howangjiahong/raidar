package com.fulan.ads.service;

import com.fulan.ads.constants.EnvConstant;
import com.fulan.ads.exception.StreamingException;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.auth.ClusterAuthentication;
import com.fulan.hbase.constants.HbaseSystemConfig;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.kafka.constants.KafkaSystemConfig;
import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.kafka.util.ZookeeperUtil;
import com.fulan.ods.util.CreateSourceExternalTableUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.TopicPartition;
import org.apache.spark.SparkConf;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.function.VoidFunction;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.JavaInputDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka010.ConsumerStrategies;
import org.apache.spark.streaming.kafka010.HasOffsetRanges;
import org.apache.spark.streaming.kafka010.KafkaUtils;
import org.apache.spark.streaming.kafka010.LocationStrategies;
import org.apache.spark.streaming.kafka010.OffsetRange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.io.Serializable;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * @Author Yunxuan.Fan
 * @Description //spark streaming
 * @Date 16:48 2020/8/26
 * @Param
 * @return
 **/
public abstract class AbstractStreamingHandler implements Serializable, IConsumerStreamingService {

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

    /**
     * @Author Yunxuan.Fan
     * @Description //对于连接参数进行初始化
     * @Date 11:32 2020/8/31
     * @Param [args]
     * @return void
     **/
    private boolean initializationParameters(String[] args){
        if (args == null || args.length < 6) {
            return false;
        }
        String env = args[0];
        String topic = args[1];
        String groupId = args[2];
        String appName = args[3];
        String autoOffset = args[4];
        String batchTime = args[5];
        String runMode = args[6];

        this.env = env.trim();
        System.setProperty("env",this.env);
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
        //校验env
        if (!(StringUtils.equals(env, Constants.ENVDEVNAME)
                || StringUtils.equals(env, Constants.ENVLOCALNAME)
                || StringUtils.equals(env, Constants.ENVPRONAME)
                || StringUtils.equals(env, Constants.ENVPRONAME_TEST))) {
            return false;
        }
        //校验auto.offset.reset
        if (!(StringUtils.equals(autoOffset, KafkaEnvConstant.AUTO_OFFSET_RESET_LARGE)
                || StringUtils.equals(autoOffset, KafkaEnvConstant.AUTO_OFFSET_RESET_SMALL))) {
            return false;
        }
        // 校验runMode
        if (!(StringUtils.equalsIgnoreCase(runMode, KafkaEnvConstant.RUN_MODEL_ASYNC)
                || StringUtils.equalsIgnoreCase(runMode, KafkaEnvConstant.RUN_MODEL_SYNC))) {
            return false;
        }
        return true;
    }



    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description // 集群认证
     * @Date 17:45 2020/8/26
     * @Param []
     **/
    private void doAuth() {
        try {
            if(Constants.ENVLOCALNAME.equals(env)){
                PrintLogUtil.println("--------------------------->>>>>local auth !!!!!");
                String userPrincipal = HbaseSystemConfig.getInstance().getUserPrincipal();
                ClusterAuthentication.authLocal(userPrincipal);
            }else{
                PrintLogUtil.println("--------------------------->>>>>cluster Auth !!!!!");
                /**
                 * 生产环境下不需要认证操作
                 */
//                ClusterAuthentication.auth();
            }
            PrintLogUtil.println("--------------------------->>>>>Cluster Auth success!!!!!");
        } catch (IOException e) {
            logger.error(e.getMessage(), e);
        } catch (URISyntaxException e) {
            logger.error(e.getMessage(), e);
        }
    }

    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description //初始化spark连接
     * @Date 17:46 2020/8/26
     * @Param [args]
     **/
    private void initializeConnection(String[] args) {
        try {
            Duration batchDuration = Durations.seconds(Long.parseLong(batchTime));
            final SparkConf conf = new SparkConf().setAppName(appName);
            conf.set("spark.hbase.obtainToken.enabled", "true");
            conf.set("spark.inputFormat.cache.enabled", "false");
            conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer");
            conf.set(EnvConstant.SPARK_STREAM_STOP_GRACEFULLY_ONSHUTDOWN, stopGracefullyOnshutdown);
            //本地调试代码
            if (Constants.ENVLOCALNAME.equals(this.env)) {
                conf.setMaster("local[2]");
            }
            jssc = new JavaStreamingContext(conf, batchDuration);
            
        } catch (Exception e) {
        	e.printStackTrace();
            //PrintLogUtil.printStackTrace(e);
            logger.error(e.getMessage(), e);
        }
    }

    /***
     * @Author Yunxuan.Fan
     * @Description // Define the process
     * @Date 18:00 2020/8/26
     * @Param []
     * @return void
     **/
    private void defineProcess() {
        try {
            Map<TopicPartition, Long> fromOffsets = ZookeeperUtil.getTopicOffsetFromZk(topic, groupid, offsetReset);
            
            HashMap<String, Object> kafkaParams = new HashMap<>();
            kafkaParams.put("metadata.broker.list", brokers);
            kafkaParams.put("bootstrap.servers", brokers);
            kafkaParams.put("group.id", groupid);
            kafkaParams.put("auto.offset.reset", offsetReset);
            kafkaParams.put("key.deserializer", org.apache.kafka.common.serialization.StringDeserializer.class);
            kafkaParams.put("value.deserializer", org.apache.kafka.common.serialization.StringDeserializer.class);

            JavaInputDStream<ConsumerRecord<String, String>> stream = KafkaUtils.createDirectStream(
                    jssc,
                    LocationStrategies.PreferConsistent(),
                    ConsumerStrategies.<String, String>Assign(fromOffsets.keySet(), kafkaParams, fromOffsets));
            stream.foreachRDD(consumerRdd->{
                OffsetRange[] offsetRanges = ((HasOffsetRanges) consumerRdd.rdd()).offsetRanges();
                if (KafkaEnvConstant.RUN_MODEL_ASYNC.equals(runModel)) {
                    consumerRdd.foreachPartitionAsync(consumerRecords -> {
                        System.setProperty("env",env);
                        handleRDD(consumerRecords, offsetRanges, TaskContext.get().partitionId(), groupid);
                    });
                } else {
                    consumerRdd.foreachPartition(consumerRecords -> {
                        System.setProperty("env",env);
                        handleRDD(consumerRecords, offsetRanges, TaskContext.get().partitionId(), groupid);
                    });
                }
            });
        } catch (Exception e) {
        	e.printStackTrace();
            logger.error(e.getMessage(), e);
        }
    }

    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description // start spark-streaming
     * @Date 18:01 2020/8/26
     * @Param []
     **/
    private void startStreamProcessing() {
        if (jssc != null) {
            try {
                jssc.start();
                jssc.awaitTermination();
            } catch (Exception e) {
                logger.error(e.getMessage(), e);
            }
        }
    }

    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description //streaming processing flow
     * @Date 16:35 2020/8/26
     * @Param [jssc, brokers, topic, groupid, offsetReset]
     **/
    public void sparkStreamingProcess(String[] args) {
        boolean initSuccess = initializationParameters(args);
        if(initSuccess == false){
        	return;
        }
        doAuth();
        initializeConnection(args);
        defineProcess();
        startStreamProcessing();

    }

    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description // batch rdd data
     * @Date 17:09 2020/8/26
     * @Param [stringJavaRDD, offsetRanges, partitionSign, groupId]
     **/
    private final void handleRDD(Iterator<ConsumerRecord<String, String>> stringJavaRDD, OffsetRange[] offsetRanges,

                                 int partitionSign, String groupId) throws StreamingException {
        try {
            OffsetRange offsetRange = offsetRanges[partitionSign];
            iOffsetService.saveOffsetInfo(offsetRange);
            Map<String,String> batchOffsetInfo = getOffsetRange(offsetRange,groupId);
            //保存一个批次开始执行
            // 将处理结果持久化
            boolean result = handleBatchData(stringJavaRDD,batchOffsetInfo);
            // 保存offset信息
            if (result == true) {
                //一个批次执行成功
                ZookeeperUtil.saveOffsetToZK(offsetRanges, partitionSign, groupId);
                iOffsetService.deleteOffsetInfo(offsetRange);
            }
        } catch (Exception e) {
        	e.printStackTrace();
            logger.error(e.getMessage(), e);
        }
    }

    /**
     * @return void
     * @Author Yunxuan.Fan
     * @Description // batch data processing
     * @Date 20:07 2020/8/26
     * @Param [dataList, offsetRanges, partitionSign, groupId]
     **/
    private boolean handleBatchData(Iterator<ConsumerRecord<String, String>> stringJavaRDD,Map<String,String> batchOffsetInfo) {
        try {
            //一次处理多少条 配置多少数据存储一次hbase
            int batchSize = 100;
            List<ConsumerRecord<String, String>> dataList = new ArrayList<ConsumerRecord<String, String>>();
            this.system = initSystemCode();
            while (stringJavaRDD.hasNext()) {
                ConsumerRecord<String, String> consumerRecord = stringJavaRDD.next();
                String value = consumerRecord.value();
                if (StringUtils.isEmpty(value)) {
                    continue;
                }
                dataList.add(consumerRecord);
                if (dataList.size() % batchSize == 0) {
                    //保存一个批次开始执行
                    // 将处理结果持久化
                    handle(system,dataList,batchOffsetInfo);
                    dataList.clear();
                }
            }
            if (dataList.isEmpty() == false) {
                //保存一个批次开始执行
                // 将处理结果持久化
                handle(system,dataList,batchOffsetInfo);
                dataList.clear();
            }
        } 
        catch(OffsetOutOfRangeException e){
        	e.printStackTrace();
        	return true;
        }
        catch (Exception e) {
            PrintLogUtil.println("----------------->>>>> handle RDD data error : " + e.getMessage());
            logger.error(e.getMessage(), e);
            return false;
        }
         
        return true;
    }

    /**
     * @return java.util.Map<java.lang.String, java.lang.String>
     * @Author Yunxuan.Fan
     * @Description //get offset from offsetRange
     * @Date 19:34 2020/8/26
     * @Param [offsetRange, i]
     **/
    public Map<String, String> getOffsetRange(OffsetRange offsetRange,String groupid) {
        Map<String, String> map = new HashMap<String, String>();
        map.put(KafkaEnvConstant.PARTITION, String.valueOf(offsetRange.partition()));
        map.put(KafkaEnvConstant.TOPIC, offsetRange.topic());
        map.put(KafkaEnvConstant.START_OFFSET, String.valueOf(offsetRange.fromOffset()));
        map.put(KafkaEnvConstant.END_OFFSET, String.valueOf(offsetRange.untilOffset()));
        map.put(KafkaEnvConstant.GROUPID,groupid);
        return map;
    }

    public String getTopic() {return topic;}

    public void setStopGracefullyOnshutdown(String stopGracefullyOnshutdown) {
        this.stopGracefullyOnshutdown = stopGracefullyOnshutdown;
    }
}
