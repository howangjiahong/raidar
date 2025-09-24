package com.fulan.kafka.util;

import java.io.Serializable;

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

import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.kafka.constants.KafkaSystemConfig;
import com.fulan.kafka.constants.TopicPartitionConfig;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 提取zk的数据
 * @author Administrator
 *
 */
public class ZookeeperUtil implements Serializable {
	private static Logger logger = LoggerFactory.getLogger(ZookeeperUtil.class);
	/**
	 * 
	 * @param topic
	 * @param groupID
	 * @param consumType
	 * @return
	 */
	public static Map<TopicPartition,Long> getTopicOffsetFromZk(String topic,String groupID,String consumType){
		CuratorFramework curatorFramework = null;
		try{
			/**
			 * 创建连接zk的框架
			 */
			curatorFramework=createCuratorFramework();
			/**
			 * 初始化zk中的partition信息
			 */
			boolean flag=initOffsetToZK(topic,groupID,curatorFramework);
			if(flag==false){
				return new HashMap<TopicPartition, Long>();
			}
			/**
			 * 从ZK中提取对应的offset
			 */
			Map<TopicPartition, Long> returnMap=getOffsetFromZK(topic, groupID, consumType, curatorFramework);
			/**
			 * 读取提取的offset数据
			 * 测试使用
			 */
			for(TopicPartition partition:returnMap.keySet()){
				PrintLogUtil.println_1("XXXXXXXXXX---"+partition.topic()+":"+partition.partition()+":"+returnMap.get(partition));
			}
			return returnMap;
		}
		catch(Exception ex){
			ex.printStackTrace();
			return new HashMap<TopicPartition, Long>();
		}
		finally{
			/**
			 * 关闭
			 */
			closeCuratorFramework(curatorFramework);
		}
	}
	/**
	 * 保存offset到zk
	 * @param offsetRanges
	 * @param partition
	 * @param groupID
	 */
	public static void saveOffsetToZK(OffsetRange[] offsetRanges, int partition, String groupID){
		CuratorFramework curatorFramework = null;
		try
		{
			/**
			 * 创建连接zk的框架
			 */
			curatorFramework=createCuratorFramework();
			OffsetRange offsetRange = offsetRanges[partition];
			if (offsetRange.fromOffset() == offsetRange.untilOffset()) {
                return;
            }
			
			ObjectMapper objectMapper = new ObjectMapper();
			final byte[] offsetBytes = objectMapper.writeValueAsBytes(offsetRange.untilOffset());
			String nodePath = "/kafka/consumers/"+ groupID+ "/offsets/"+ offsetRange.topic()+"/"+ offsetRange.partition();
			/**
			 * 提取当前zk中的offset
			 */
			byte[] inZKbytes = curatorFramework.getData().forPath(nodePath);
			Long inzkOffset = objectMapper.readValue(inZKbytes, Long.class);
			if (inzkOffset.longValue() < Long.parseLong(Bytes.toString(offsetBytes))) {
				curatorFramework.setData().forPath(nodePath, offsetBytes);
			}
			//---------------------------
			//PrintLogUtil.println("XXXXXXXXXXXXXXXXXXXXXXXXXXX-save--offsetToZK--"+groupID+":"+partition+":"+offsetRange.untilOffset());
			//---------------------------
		}
		catch(Exception ex){
			ex.printStackTrace();
		}
		finally{
			/**
			 * 关闭
			 */
			closeCuratorFramework(curatorFramework);
		}
	}

	public static void saveOffsetToZK(OffsetRange[] offsetRanges, String groupID){
		CuratorFramework curatorFramework = null;
		try
		{
			/**
			 * 创建连接zk的框架
			 */
			curatorFramework=createCuratorFramework();

			ObjectMapper objectMapper = new ObjectMapper();
			for (OffsetRange offsetRange : offsetRanges) {
				if (offsetRange.fromOffset() == offsetRange.untilOffset()) {
					continue;
				}
				PrintLogUtil.println_1("XXXXXXXXXX end---topic:"+offsetRange.topic()+":offsetRange.partition()"+offsetRange.partition()+";offset:"+offsetRange.untilOffset());
				final byte[] offsetBytes = objectMapper.writeValueAsBytes(offsetRange.untilOffset());
				String nodePath = "/kafka/consumers/"+ groupID+ "/offsets/"+ offsetRange.topic()+"/"+ offsetRange.partition();
				/**
				 * 提取当前zk中的offset
				 */
				byte[] inZKbytes = curatorFramework.getData().forPath(nodePath);
				Long inzkOffset = objectMapper.readValue(inZKbytes, Long.class);
				if (inzkOffset.longValue() < Long.parseLong(Bytes.toString(offsetBytes))) {
					curatorFramework.setData().forPath(nodePath, offsetBytes);
				}
			}
		}
		catch(Exception ex){
			ex.printStackTrace();
		}
		finally{
			/**
			 * 关闭
			 */
			closeCuratorFramework(curatorFramework);
		}
	}

	/**
	 * 初始化zk中的数据
	 * @param topic
	 * @param groupID
	 * @param curatorFramework
	 */
	private static boolean initOffsetToZK(String topic,String groupID,CuratorFramework curatorFramework){
		try
		{
			
			
			String nodePath = "/kafka/consumers/" + groupID + "/offsets/" + topic;
			if(curatorFramework.checkExists().forPath(nodePath)==null){
				/**
				 * 创建根节点
				 */
				curatorFramework.create().creatingParentsIfNeeded().forPath(nodePath);
			}
			
			/**
			 * 从ZK中提取partition的信息
			 */
			Map<TopicPartition, Long> partitionInfo=getPartitionInfoFromKafka(topic,groupID);
			if(partitionInfo==null||partitionInfo.isEmpty()){
				/**
				 * 保存数据到死神异常
				 */
				return false;
			}
			
			List<String> partitionList = curatorFramework.getChildren().forPath(nodePath);
			if(partitionList!=null&&partitionList.size()==partitionInfo.size())
			{
				/**
				 * ZK的partition个数与kafka的一致不处理
				 */
				return true;
			}
			/**
			 * 进行partition相关初始化操作
			 */
			ObjectMapper objectMapper = new ObjectMapper();
			for(TopicPartition partition : partitionInfo.keySet()){
				String partitionPath = "/kafka/consumers/" + groupID + "/offsets/" + topic + "/" + partition.partition();
				if (curatorFramework.checkExists().forPath(partitionPath) == null) {
					final byte[] offsetBytes = objectMapper.writeValueAsBytes(0L);
					curatorFramework.create().creatingParentsIfNeeded().forPath(partitionPath, offsetBytes);
				}
			}
			return true;
		}
		catch(Exception ex){
			ex.printStackTrace();
			return false;
		}
		
	}
	/**
	 * 从zk中读取对应的offset的值
	 * @param topic
	 * @param groupID
	 * @param consumType 消费类型
	 * @param curatorFramework
	 * @return
	 */
	private static Map<TopicPartition, Long> getOffsetFromZK(String topic,String groupID,String consumType,CuratorFramework curatorFramework){
		try
		{
			Map<TopicPartition, Long> returnMap = new HashMap<TopicPartition, Long>();
			Map<TopicPartition, Long> partitionMap=getPartitionInfoFromKafka(topic,groupID);
			
			ObjectMapper objectMapper = new ObjectMapper();
			for(TopicPartition partition : partitionMap.keySet()){
				 String partitionPath = "/kafka/consumers/" + groupID + "/offsets/" + topic + "/" + partition.partition();
				 byte[] bytes = curatorFramework.getData().forPath(partitionPath);
				 Long offset = objectMapper.readValue(bytes, Long.class);
				 /**
				  * 从配置中读取offset
				  */
				 long configOffset = getFromOffsetStartConfig(topic, String.valueOf(partition.partition()));
				 /**
				  * 如果外部配置文件配置了对应的offset
				  * 采用外部配置文件为准
				  */
				 if (configOffset != -1 && configOffset > offset) {
					 offset = configOffset;
				 }
				 /**
				  * 如果offset比当前最大值还大，使用最大值
				  */
				 if (offset > partitionMap.get(partition)){
					 offset=partitionMap.get(partition);
				 }
				 if(offset ==0 && StringUtils.equals(consumType, KafkaEnvConstant.AUTO_OFFSET_RESET_LARGE)){
					 offset=partitionMap.get(partition);
				 }
				 returnMap.put(partition, offset);
			}
			return returnMap;
		}
		catch(Exception ex){
			return new HashMap<TopicPartition, Long>();
		}
	}
	/**
	 * 从kafka中读取相关partition信息
	 * @param topic
	 * @param groupID
	 * @return
	 */
	public static Map<TopicPartition, Long> getPartitionInfoFromKafka(String topic,String groupID){
		KafkaSystemConfig kafkaConfig = KafkaSystemConfig.getInstance();
		String kafkaBrokers = kafkaConfig.getKafkaBrokers();
		Map<TopicPartition, Long> topicPartitionLongMap = KafkaOffsetTool.getInstance()
                .getLastOffset(kafkaBrokers, topic, groupID);
		return topicPartitionLongMap;
	}
	/**
	 * 创建CuratorFramework
	 * 连接zookeeper服务的框架
	 * @return
	 */
	private static CuratorFramework createCuratorFramework(){
		CuratorFramework curatorFramework = null;
		KafkaSystemConfig kafkaConfig = KafkaSystemConfig.getInstance();
		String zookeeperServer = kafkaConfig.getZookeeperServer();
		curatorFramework = CuratorFrameworkFactory.builder().connectString(zookeeperServer)
                .connectionTimeoutMs(1000).sessionTimeoutMs(10000).retryPolicy(new RetryUntilElapsed(1000, 1000))
                .build();
        curatorFramework.start();
		return curatorFramework;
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
    /**
     * 从配置文件中读取offset
     * @param topic
     * @param partition
     * @return
     */
    private static long getFromOffsetStartConfig(String topic, String partition) {
        //从配置中获取到每个partition的offset
        String key = topic + "." + partition;
        String startOffset = TopicPartitionConfig.getProperty(key, "-1");
        return Long.valueOf(startOffset);
    }
}
