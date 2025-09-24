package com.fulan.data.batch.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.data.batch.common.MonitorDao;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.kafka.producer.KafkaDriver;
import com.fulan.kafka.service.ISendKafkaService;
import com.fulan.kafka.service.impl.DataSync2KafkaImpl;
import com.fulan.kafka.service.impl.SendKafkaServiceImpl;
import com.fulan.kafka.util.ZookeeperUtil;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.TopicPartition;
import sun.awt.windows.WPrinterJob;

import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

/**
 * kafka消费积压监控
 * @author Administrator
 * 1、从ZK中读取当前groupid对应topic,每个partition消费的offset
 * 2、从kafka中读取topic对应每个partition的值
 * 3、将消费情况存储到hbase中
 * 4、每20分钟提取一次APP_MSG_RETRY_BAK_1119
 */
public class KafkaConsumerMonitorServiceImpl extends AbstractService {
	private static final long serialVersionUID = 7206996076526858782L;

	private static String CONSUMER_DETAIL_INFO_TABLE = Constants.DEST_PARTION+"MON_KAFKA_CONSUMER_TRACE";
	private static String CONSUMER_LAST_INFO_TABLE = Constants.DEST_PARTION+"MON_KAFKA_CONSUMER";
	private static String CLAIM_MONITOR = Constants.DEST_PARTION+"CLAIM_MONITOR";
	private static MonitorDao monitorDao;
	private static Map<String,String> cmlbusi_partitionMap = new HashMap<>();
	Map<String,String> groupIdMapping = new HashMap<>();
	private String sendTopic = "";

	public KafkaConsumerMonitorServiceImpl(){
		monitorDao = new MonitorDao();
		groupIdMapping.put("ZHLP_CLMBUSI_V20201015","3002");
		groupIdMapping.put("ZHLP_T003_V202107","3005");
		groupIdMapping.put("OBD_T001_V2020102801","3004");
		groupIdMapping.put("ZHLP_YDLPBUSI_C_V1823","3003");
		groupIdMapping.put("ZHLP_OMCC_PRO0326A","3001");
	}



	@Override
	protected void before() {

	}

	@Override
	protected void service(List<SQLEntity> sqlList) {
		for (SQLEntity sqlEntity : sqlList) {
			String sql = sqlEntity.getSql();
			Properties properties = sqlEntity.getParams();
			sendTopic = properties.getProperty("topic");
			System.out.println(sendTopic);
			System.out.println(sql);
			getConsumerOverstock(sql);
		}

	}



	@Override
	protected void after() {

	}



	/**
	 * 获取kafka消费积压的情况
	 * @param monitorInfo:格式为 groupID|topic|consumType||groupID|topic|consumType
	 */

	public void getConsumerOverstock(String monitorInfo){
		List<String> consumerList = Arrays.asList(monitorInfo.split("\n"));
		System.out.println(consumerList.toString());
		Producer<String, String> producer = KafkaDriver.getKafkaProducer();

		try{
			consumerList.forEach(consumer->{
				if (!StringUtil.isEmpty(consumer)) {
					List<String> consumerMetadata = Arrays.asList(consumer.split("\\|"));
					System.out.println(consumerMetadata.toString());
					String groupId = consumerMetadata.get(0).trim();
					String topic = consumerMetadata.get(1);
					String consumType = consumerMetadata.get(2);
					System.out.println("Monitor Info:"+topic+","+groupId);
					Map<TopicPartition, Long> offsetInfos_kafak = getLastOffsetFromKafka(groupId,topic);
					Map<TopicPartition, Long> getLastConsumerOffsetFromZK = getLastConsumerOffsetFromZK(groupId,topic,consumType);
					saveMonitorInfo(groupId,offsetInfos_kafak,getLastConsumerOffsetFromZK,consumType);

					//积压监控同步到应用端
					saveMonitorInforTotal(producer,groupId,offsetInfos_kafak,getLastConsumerOffsetFromZK,consumType);
				}

			});
		}catch (Exception e){
			System.out.println("当前消费积压获取失败！ConsumerInfo:"+monitorInfo);
			e.printStackTrace();
		}

	}
	
	/**
	 * 从topic中读取每个partition当前最大的offset
	 * @param topic
	 */
	private Map<TopicPartition, Long> getLastOffsetFromKafka(String groupID,String topic){
		Map<TopicPartition, Long> offsetInfos=ZookeeperUtil.getPartitionInfoFromKafka(topic, groupID);
		return offsetInfos;
	}

	/**
	 * 根据groupID和topic的从ZK中提取每个partition当前消费的offset的值
	 * @param groupID
	 * @param topic
	 */
	private Map<TopicPartition, Long> getLastConsumerOffsetFromZK(String groupID,String topic,String consumType){
		Map<TopicPartition, Long> offsetInfos=ZookeeperUtil.getTopicOffsetFromZk(topic, groupID, consumType);
		return offsetInfos;
	}
	
	/**
	 * 保存监控信息
	 * 1、流水表  Constants.DEST_PARTION+"_MON_KAFAK_CONSUMER_TRACE"
	 *   主键：topic|partition|统计时间yyyyMMddHHmiss
	 *   消费groupID:groupID
	 *   topic名称:topic
	 *   partition名称:partition
	 *   对应的表名:tableName
	 *   当前kafka中最大的offset:max_offset
	 *   当前消费的offset:consumer_offset
	 *   当前积压状态:overstock_num (max_offset-consumer_offset)
	 *   当前消费类型:consumType
	 *   统计时间:etl_crt_tm
	 *   
	 * 2、最新情况表  Constants.DEST_PARTION+"_MON_KAFAK_CONSUMER"
	 *   主键：topic|partition
	 *   消费groupID:groupID
	 *   topic名称:topic
	 *   partition名称:partition
	 *   对应的表名:tableName
	 *   当前kafka中最大的offset:max_offset
	 *   当前消费的offset:consumer_offset
	 *   当前积压状态:overstock_num (max_offset-consumer_offset)
	 *   当前消费类型:consumType
	 *   统计时间:etl_crt_tm
	 */
	private void saveMonitorInfo(String groupId,Map<TopicPartition, Long> offsetInfos_kafak,Map<TopicPartition, Long> offsetInfos_zk,String consumType ){

		String statistc_time = DateUtil.DateToString(new Date(),DateUtil.DATETIME_FORMAT);
		//保留kafka每个分区最大的一条
		Map<TopicPartition, Long> kafak_offset = this.getMaxOffset(offsetInfos_kafak);

		Map<String,String> dataMap = new HashMap<>();

		List<Map<String,String>> emailRemindList = new ArrayList<>();

		kafak_offset.forEach((topicPartition,offset)->{
			String topic = topicPartition.topic();
			String partition = String.valueOf(topicPartition.partition());
//			String tableName = this.getTopicMatchPartition(topicPartition);
			Long max_offset = offset;
			Long consumer_offset =offsetInfos_zk.get(topicPartition);
			Long overstock_num = max_offset-consumer_offset;
			dataMap.put("groupID",groupId);
			dataMap.put("topic",topic);
			dataMap.put("partition",partition);
//			dataMap.put("tableName",tableName);
			dataMap.put("max_offset",String.valueOf(max_offset));
			dataMap.put("consumer_offset",String.valueOf(consumer_offset));
			dataMap.put("overstock_num",String.valueOf(overstock_num));
			dataMap.put("consumType",String.valueOf(consumType));
			dataMap.put("etl_crt_tm", DateUtil.DateToString(new Date(),DateUtil.DEFAULT_DATE_FORMAT));


			//如果积压大于5000，将该partition添加到Email提示
//			if (overstock_num>5000){
//				emailRemindList.add(dataMap);
//			}

			//流水表主键：topic|partition|统计时间yyyyMMddHHmiss
			String consumerInfoKey = topic+Constants.ROWKEY_DEMILITER+partition+Constants.ROWKEY_DEMILITER+statistc_time;
			//最新表主键：topic|partition
			String lastInfoKey = topic+Constants.ROWKEY_DEMILITER+partition;

			/**
			 * 保存监控流水信息
			 */
			try {
				monitorDao.putOne(consumerInfoKey, CONSUMER_DETAIL_INFO_TABLE, dataMap);
			}catch (Exception e){
				PrintLogUtil.printLog("kafka消费流水信息监控入库失败！rowkey:"+consumerInfoKey+",tableName"+CONSUMER_DETAIL_INFO_TABLE);
			}


			/**
			 * 保存分区最新监控消息
			 */
			try{
				Boolean insert = monitorDao.checkAndInsert(CONSUMER_LAST_INFO_TABLE,lastInfoKey,dataMap,partition);
				if (insert==false){
					monitorDao.checkAndUpdate(CONSUMER_LAST_INFO_TABLE, lastInfoKey, dataMap, partition, partition, CompareOperator.EQUAL);
				}
			}catch (Exception e){
				PrintLogUtil.printLog("kafka消费最新数据监控入库失败！rowkey:"+consumerInfoKey+",tableName"+CONSUMER_LAST_INFO_TABLE);
			}
		});


	}


	private void saveMonitorInforTotal(Producer<String, String> producer,String groupId, Map<TopicPartition, Long> offsetInfos_kafak, Map<TopicPartition, Long> offsetInfos_zk, String consumType) {


		//保留kafka每个分区最大的一条
		Map<TopicPartition, Long> kafak_offset = this.getMaxOffset(offsetInfos_kafak);
		AtomicReference<Long> topic_overstock_num = new AtomicReference<>(0L);

		kafak_offset.forEach((topicPartition, offset) -> {
			String partition = String.valueOf(topicPartition.partition());
			String topic = topicPartition.topic();
			Long max_offset = offset;
			Long consumer_offset = offsetInfos_zk.get(topicPartition);
			Long paritition_overstock_num = max_offset - consumer_offset;
			topic_overstock_num.updateAndGet(v -> v + paritition_overstock_num);
		});
		String etl_Inst_Dttm = DateUtil.DateToString(new Date(), DateUtil.DEFAULT_DATE_FORMAT);
		Map<String,String> dataMap = new HashMap<>();
		String monitor_type = groupIdMapping.get(groupId);
		String rowkey = Md5Utils.md5(etl_Inst_Dttm+"|"+monitor_type);
		dataMap.put("rowkey",rowkey);
		dataMap.put("stat_dt",DateUtil.DateToString(new Date(), DateUtil.PATTERN_DATE));
		dataMap.put("stat_dt_hh",DateUtil.DateToString(new Date(), DateUtil.YYYY_MM_DD_HH_FORMAT));
		dataMap.put("code_no","");
		dataMap.put("name_cm","");
		dataMap.put("stat_num_amt",topic_overstock_num.toString());
		dataMap.put("monitor_type",monitor_type);
		dataMap.put("etl_stat_cd","");
		dataMap.put("etl_sys_cd","");
		dataMap.put("etl_job","ZHLP_CLAIM_MONITOR.sh");
		dataMap.put("etl_src","");
		dataMap.put("etl_inst_dttm",etl_Inst_Dttm);
		dataMap.put("etl_upd_dttm",etl_Inst_Dttm);

		try{
			System.out.println("send info to kafka......");

			//直接同步到应用端
			DataSync2KafkaImpl.sendSyncJsonToKafka(producer, sendTopic, CLAIM_MONITOR, rowkey, dataMap);
			Boolean insert = monitorDao.checkAndInsert(CLAIM_MONITOR,rowkey,dataMap,rowkey);
			if (insert==false){
				monitorDao.checkAndUpdate(CLAIM_MONITOR, rowkey, dataMap, rowkey, rowkey, CompareOperator.EQUAL);
			}
		}catch (Exception e){
			System.out.println("kafka消费最新数据监控入库失败！rowkey:"+rowkey+",tableName"+CONSUMER_LAST_INFO_TABLE);
		}
	}



	/**
	 * Map根据key去重，保留value值大的
	 * @param offsetInfo
	 * @return
	 */
	protected Map<TopicPartition, Long> getMaxOffset(Map<TopicPartition, Long> offsetInfo) {
		Set<Map.Entry<TopicPartition, Long>> set = offsetInfo.entrySet();
		List<Map.Entry<TopicPartition, Long>> list = new ArrayList<>(set);
		Collections.sort(list, new Comparator<Map.Entry<TopicPartition, Long>>() {
			@Override
			public int compare(Map.Entry<TopicPartition, Long> entry1, Map.Entry<TopicPartition, Long> entry2) {
				return Integer.valueOf(entry2.getValue().hashCode() - entry1.getValue().hashCode());
			}
		});
		for (int i = 0; i < list.size(); i++) {//删除重复的元素
			TopicPartition key = list.get(i).getKey();
			Long value = list.get(i).getValue();
			int j = i + 1;//map中的下一个
			if (j < list.size()) {
				TopicPartition next_key = list.get(j).getKey();
				Long next_value = list.get(j).getValue();
				if (value .equals(next_value) ) {
					if (key.hashCode() < next_key.hashCode()) {
						offsetInfo.remove(key);
						list.remove(j);
					} else {
						offsetInfo.remove(next_key);
						list.remove(i);
					}
					i--;
				}
			}
		}
		return offsetInfo;
	}


}
