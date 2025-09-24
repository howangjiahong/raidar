package com.fulan.kafka.util;

import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.kafka.constants.KafkaSystemConfig;
import com.fulan.kafka.constants.TopicPartitionConfig;

import org.apache.commons.lang3.StringUtils;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryUntilElapsed;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.kafka.common.TopicPartition;
import org.apache.spark.streaming.kafka010.OffsetRange;
import org.codehaus.jackson.map.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * @CLASSNAME ZookeeperUtil
 * @DESCRIPTION Partition information storage of Kafka
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/26 14:04
 * @VSERSION 1.0
 **/
@Deprecated
public class ZookeeperUtil_bak implements Serializable {

    private static final long serialVersionUID = 452144752636062491L;
    private static Logger logger = LoggerFactory.getLogger(ZookeeperUtil_bak.class);
    /**
     * @Author Yunxuan.Fan
     * @Description // get the partition offset of topic
     * @Date 14:28 2020/8/26
     * @Param [topic, groupId, offsetReset]
     * @return java.util.Map<org.apache.kafka.common.TopicPartition,java.lang.Long>
     **/
    public static Map<TopicPartition, Long> getTopicOffsetsByZkClient(String topic, String groupId,String offsetReset) {
        CuratorFramework curatorFramework = null;
        Map<TopicPartition, Long> retVals = null;
        try {
            KafkaSystemConfig kafkaConfig = KafkaSystemConfig.getInstance();
            String zookeeperServer = kafkaConfig.getZookeeperServer();
            String kafkaBrokers = kafkaConfig.getKafkaBrokers();
            retVals = new HashMap<>();
            /**
             * Curator框架通过CuratorFrameworkFactory以工厂模式和builder模式创建CuratorFramework实例。
             * CuratorFramework实例都是线程安全的，我们应该当在ZooKeeper Cluster中共享同一个CuratorFramework实例。
             * 工厂方法newClient() 提供了简便创建client实例方式，使用start和close方法启动和关闭客户端
             *
             * curator连接zk的策略：RetryUntilElapsed
             *
             * RetryUntilElapsed(int maxElapsedTimeMs, int sleepMsBetweenRetries)
             * maxElapsedTimeMs：最大重试时间
             * sleepMsBetweenRetries：每次重试间隔
             * 重试时间超过maxElapsedTimeMs后，就不在重试
             */
            curatorFramework = CuratorFrameworkFactory.builder().connectString(zookeeperServer)
                    .connectionTimeoutMs(1000).sessionTimeoutMs(10000).retryPolicy(new RetryUntilElapsed(1000, 1000))
                    .build();
            curatorFramework.start();
            /**
             * zookeeper中，节点的组织类似于linux的文件系统，使用path来标识每个节点（znode），
             * znode作为保存数据的容器，数据量限制在1M以内
             *
             * client.create().forPath("/head", new byte[0]);
             * client.delete().inBackground().forPath("/head");
             * client.create().withMode(CreateMode.EPHEMERAL_SEQUENTIAL).forPath("/head/child", new byte[0]);
             * client.getData().watched().inBackground().forPath("/test");
             *
             */
            String nodePath = "/kafka/consumers/" + groupId + "/offsets/" + topic;
            if (curatorFramework.checkExists().forPath(nodePath) == null) {
                // 创建zookeeper节点
                curatorFramework.create().creatingParentsIfNeeded().forPath(nodePath);
            }
            Map<TopicPartition, Long> topicPartitionLongMap = KafkaOffsetTool.getInstance()
                    .getLastOffset(kafkaBrokers, topic, groupId);
            //-------------------
            Set<TopicPartition> pks=topicPartitionLongMap.keySet();
            for(TopicPartition patitionInfo:pks){
            	Long tempLog=topicPartitionLongMap.get(patitionInfo);
            	//PrintLogUtil.println("---XXXXXXXXXXXXXXXXXXXXXXXXXXXXXX:"+patitionInfo.topic()+":"+patitionInfo.partition()+":"+tempLog.toString());
            }
            //-------------------
            ObjectMapper objectMapper = new ObjectMapper();
            for (TopicPartition topicPartition : topicPartitionLongMap.keySet()) {
                String partitionPath = "/kafka/consumers/" + groupId + "/offsets/" + topic + "/" + topicPartition.partition();
                final byte[] offsetBytes = objectMapper.writeValueAsBytes(0L);
                if (curatorFramework.checkExists().forPath(partitionPath) == null) {
                    curatorFramework.create().creatingParentsIfNeeded().forPath(partitionPath, offsetBytes);
                    retVals.put(topicPartition,0L);
                    continue;
                }
                byte[] bytes = curatorFramework.getData().forPath(partitionPath);
                Long offset = objectMapper.readValue(bytes, Long.class);
                //如果配置了偏移量，则直接从当前的偏移量开始
                //读取topic_partiton.properties
                long configOffset = getFromOffsetStartConfig(topic, Integer.toString(topicPartition.partition()));
                //配置了offset，且大于当前的offset，才更新为当前的offset
                if (configOffset != -1 && configOffset > offset) {
                    offset = configOffset;
                }
                if (offset > topicPartitionLongMap.get(topicPartition)) {
                    // fromoffset为offset初始值0
                    retVals.put(topicPartition, topicPartitionLongMap.get(topicPartition));
                }else{
                    if (offset == 0) {
                        if (StringUtils.equals(offsetReset, KafkaEnvConstant.AUTO_OFFSET_RESET_LARGE)) {
                            offset = topicPartitionLongMap.get(topicPartition);
                        }
                    }
                    retVals.put(topicPartition, offset);
                }
            }
            logger.warn("获得offset信息");
            for (Map.Entry<TopicPartition, Long> entry : retVals.entrySet()) {
                logger.warn(entry.getKey().topic() + "\t" + entry.getKey().partition() + "\t" + entry.getValue());
                PrintLogUtil.printLog(entry.getKey().topic() + "\t" + entry.getKey().partition() + "\t" + entry.getValue());
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            closeCuratorFramework(curatorFramework);
        }
        return retVals;
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //save offset to zookeeper
     * @Date 14:36 2020/8/26
     * @Param [offsetRanges, partition, groupId]
     * @return void
     **/
    public static void saveOffset2Zookeeper(OffsetRange[] offsetRanges, int partition, String groupId){
        CuratorFramework curatorFramework = null;
        try {
            KafkaSystemConfig kafkaConfig = KafkaSystemConfig.getInstance();
            String zookeeperServer = kafkaConfig.getZookeeperServer();
            String kafkaBrokers = kafkaConfig.getKafkaBrokers();

            ObjectMapper objectMapper = new ObjectMapper();
            /*
             *Curator框架通过CuratorFrameworkFactory以工厂模式和builder模式创建CuratorFramework实例。
             *CuratorFramework实例都是线程安全的，我们应该当在ZooKeeper Cluster中共享同一个CuratorFramework实例。
             *工厂方法newClient() 提供了简便创建client实例方式，使用start和close方法启动和关闭客户端
             */
            curatorFramework = CuratorFrameworkFactory.builder().connectString(zookeeperServer)
                    .connectionTimeoutMs(10000).sessionTimeoutMs(10000).retryPolicy(new RetryUntilElapsed(5000, 1000))
                    .build();
            /*
             *zookeeper中，节点的组织类似于linux的文件系统，使用path来标识每个节点（znode），
             *znode作为保存数据的容器，数据量限制在1M以内
             */
            curatorFramework.start();
            OffsetRange offsetRange = offsetRanges[partition];

            if (offsetRange.fromOffset() == offsetRange.untilOffset()) {
                return;
            }
            final byte[] offsetBytes = objectMapper.writeValueAsBytes(offsetRange.untilOffset());
            String nodePath = "/kafka/consumers/"+ groupId+ "/offsets/"+ offsetRange.topic()+"/"+ offsetRange.partition();

            if (curatorFramework.checkExists().forPath(nodePath) != null) {
                /**
                 * 如果当前zk中存储的offset比要存储的offset大就不存储
                 */
                byte[] bytes = curatorFramework.getData().forPath(nodePath);
                Long originalOffset = objectMapper.readValue(bytes, Long.class);
                if (originalOffset.longValue() < Long.parseLong(Bytes.toString(offsetBytes))) {
                    curatorFramework.setData().forPath(nodePath, offsetBytes);
                }
            } else {
                curatorFramework.create().creatingParentsIfNeeded().forPath(nodePath, offsetBytes);
            }

        } catch (Exception e) {
            logger.error(e.getMessage(), e);
        } finally {
            closeCuratorFramework(curatorFramework);
        }
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //TODO
     * @Date 14:38 2020/8/26
     * @Param [topic, partition]
     * @return long
     **/
    private static long getFromOffsetStartConfig(String topic, String partition) {
        //从配置中获取到每个partition的offset
        String key = topic + "." + partition;
        String startOffset = TopicPartitionConfig.getProperty(key, "-1");
        return Long.valueOf(startOffset);
    }

    /**
     * @Author Yunxuan.Fan
     * @Description //close curatorFramework
     * @Date 14:26 2020/8/26
     * @Param [curatorFramework]
     * @return void
     **/
    private static void closeCuratorFramework(CuratorFramework curatorFramework) {
        if (curatorFramework != null) {
            try {
                curatorFramework.close();
            } catch (Exception e) {
                logger.error(e.getMessage(), e);
            }
        }
    }
}
