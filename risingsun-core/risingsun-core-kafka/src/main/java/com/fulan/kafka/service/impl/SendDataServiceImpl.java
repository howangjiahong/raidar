package com.fulan.kafka.service.impl;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.client.Result;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import com.fulan.core.base.util.DateUtil;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.kafka.constants.TopicConfig;
import com.fulan.kafka.model.SendDataVO;
import com.fulan.kafka.producer.KafkaDriver;
import com.fulan.kafka.service.ISendDataExceptionService;
import com.fulan.kafka.service.ISendDataService;

public class SendDataServiceImpl implements ISendDataService{
	
	private static final long serialVersionUID = 8862413171392064802L;
	/**
	 * 存储那些数据的变化需要生成JSON 投递到下游
	 * key:线程ID
	 * value:表名+rowkey
	 */
    private ISendDataExceptionService sendDataExceptionService;
    private IBaseDao baseHBaseDao;
    public SendDataServiceImpl(){
    	sendDataExceptionService=new SendDataExceptionServiceImpl();
    	baseHBaseDao=new BaseHBaseDaoImpl();
    }
    /**
     * 记录下发数据信息
     * 本方法不实现判断这个数据需要下发到哪些TOPIC，只是单纯的记录这个数据需要下发
     * @param hbaseTableName 待下发的数据表名
     * @param rowkey 待下发的主键
     */
    public void recordDataToDownstreamSystem(String hbaseTableName,String rowkey){
    	/**
    	 * 判断表是否需要同步
    	 */
    	boolean isDown=TopicConfig.getInstance().isDown(hbaseTableName);
    	if(isDown==false){
    		return;
    	}
    	/**
    	 * 拼接字符串-记录数据信息
    	 */
    	StringBuffer sb=new StringBuffer("");
    	sb.append(hbaseTableName);
    	sb.append(SendDataUtil.DELIMITER);
    	sb.append(rowkey);
    	/**
    	 * 将表信息计入到dataChangeMap_toKafka
    	 */
    	String threadName=SendDataUtil.getThreadId();
    	SendDataUtil.addSendDataInfo(threadName, sb.toString());
    }
    /**
     * 发生数据到下游对应的TOPIC
     * @param threadName
     */
    public void sendDataToDownstreamSystem(String threadName){
    	/**
    	 * 创建投递的JSON对象
    	 */
    	Map<String,List<SendDataVO>> sendMap=createDataToDownstreamSystem(threadName);
    	/**
    	 * 执行数据投递操作
    	 */
    	Producer<String, String> producer =null;
    	try
    	{
    		producer = KafkaDriver.getKafkaProducer();
    		for(String topic:sendMap.keySet()){
    			List<SendDataVO> lists=sendMap.get(topic);
    			for(SendDataVO sendData:lists){
    				String json=sendData.getSendDataInfo();
    				ProducerRecord<String, String> record = new ProducerRecord<>(topic,sendData.getSourceRowkey(),json);
    				producer.send(record, new Callback() {
    					@Override
    	                public void onCompletion(RecordMetadata recordMetadata, Exception e) {
    						if(e != null || recordMetadata == null || recordMetadata.topic() == null){
    	                        /**
    	                         * 存储异常表
    	                         */
    							sendData.setSendResult(false);
    							sendDataExceptionService.saveSendFailInfo(sendData);
    	                    }
    	                    else{
    	                        /**
    	                         * 删除BAK表
    	                         */
    	                    	sendData.setSendResult(true);
    	                    	sendDataExceptionService.deleteSendFailInfo(sendData);
    	                    	sendDataExceptionService.deleteSendException(sendData);
    	                    }
    					}
    				});
    			}
    		}
    	}
    	catch(Exception ex){
    		throw ex;
    	}
    	finally{
    		/**
    		 * 删除不用的数据
    		 */
    		SendDataUtil.removeThreadName(threadName);
    		KafkaDriver.closeKafkaProducer(producer);
    	}
    }
    /**
     * 将本系统的数据变化下发给下游系统
     * 这里通过投递KAFKA实现数据下发
     * @param threadName
     */
	protected Map<String,List<SendDataVO>> createDataToDownstreamSystem(String threadName){
		Map<String,List<SendDataVO>> sendMap=new HashMap<String,List<SendDataVO>>();
		/**
		 * 提取对应的线程那些数据发生了变化
		 */
		HashSet<String> dataSet=SendDataUtil.getSendDataInfos(threadName);
		if(dataSet==null||dataSet.isEmpty()){
            return sendMap;
        }
		/**
		 * 查询数据生成JSON
		 */
		
		for(String dataInfo:dataSet){
			SendDataVO sendData=null;
			try
			{
				sendData=SendDataVO.getSendDataVO(dataInfo);
				sendData.setThreadname(threadName);
				/**
				 * 从数据库中提取在库的信息
				 */
				Map<String,String> indbMap=getColMapFromDB(sendData.getSourceTableName(),sendData.getSourceRowkey());
				if(indbMap==null){
					continue;
				}
				/**
				 * 提取数据需要下发那些TOPIC
				 */
				String[] topicInfo=TopicConfig.getInstance().getTopicReturnArr(sendData.getSourceTableName());
				if(topicInfo==null){
					continue;
				}
				for(String topic:topicInfo){
					if(topic.startsWith("ZHLP_T001")){
						/**
						 * 给地图平台的数据
						 */
						Map<String,String> newIndbMap=sendData.transforDataMap("ZHLP_T001", indbMap);
						SendDataVO newSendData=new SendDataVO();
						newSendData.setIndbMap(newIndbMap);
						newSendData.setOriInfo(sendData.getOriInfo());
						newSendData.setRowkey(sendData.getRowkey());
						newSendData.setSourceRowkey(sendData.getSourceRowkey());
						newSendData.setSourceTableName(sendData.getSourceTableName());
						newSendData.setTargetInfo(topic);
						newSendData.setThreadname(sendData.getThreadname());
						List<SendDataVO> sendList=sendMap.get(topic);
						if(sendList==null){
							sendList=new ArrayList<SendDataVO>();
							sendMap.put(topic, sendList);
						}
						sendList.add(newSendData);

					}
					else{
						sendData.setIndbMap(indbMap);
						sendData.setTargetInfo(topic);
						List<SendDataVO> sendList=sendMap.get(topic);
						if(sendList==null){
							sendList=new ArrayList<SendDataVO>();
							sendMap.put(topic, sendList);
						}
						sendList.add(sendData);
					}
				}
				
			}
			catch(Exception ex){
				/**
				 * 记录异常数据
				 */
				if(sendData==null){
					sendData=new SendDataVO(dataInfo);
				}
				sendDataExceptionService.saveExceptionInfo(sendData, "", ex);
			}
		}
		return sendMap;
	}
	
	
    /**
     * 从数据库中查询数据
     * 如果没有查询到生成D消息
     * 如果查询到使用upd_tm字段的时间搓作为rowlock
     * 消息投递时注意 相同的rowkey投递到同一个partition
     * @param tableName
     * @param rowkey
     * @return
     */
    protected Map<String,String> getColMapFromDB(String tableName,String rowkey){
    	Result indbResult=baseHBaseDao.getRow(tableName, rowkey);
    	Map<String,String> resultMap=new HashMap<String,String>();
    	String operationType="U";
    	long rowlock=0l;
    	if(indbResult==null||indbResult.isEmpty()){
    		/**
    		 * 删除场景
    		 * 查询墓碑版本，提取最后修改字段的时间戳作为rowlock
    		 * 如果发现状态为未删除，表示数据已经被修改，返回null不同步
    		 */
    		Result deleteResult = baseHBaseDao.scanDataWithSetRawIsTrue(tableName, rowkey);
    		if(deleteResult==null||deleteResult.isEmpty()){
    			/**
    			 * 数据已经被HBASE清理
    			 * 使用当前时间作为时间搓
    			 */
    			rowlock=DateUtil.getTimeStamp().getTime();
    			operationType="D";
    		}
    		else{
    			Cell maxTimeCell = null;
    			for (Cell cell : deleteResult.rawCells()){
    				if (rowlock < cell.getTimestamp()) {
    					rowlock=cell.getTimestamp();
    					maxTimeCell=cell;
    				}
    			}
    			if(maxTimeCell!=null){
    				boolean isDelete = CellUtil.isDelete(maxTimeCell);
    				if(isDelete==false){
    					/**
    					 * 被其他线程修改，故返回null,不同步
    					 */
    					return null;
    				}
    				rowlock=maxTimeCell.getTimestamp();
    				operationType="D";
    			}
    			else{
    				rowlock=DateUtil.getTimeStamp().getTime();
        			operationType="D";
    			}
    		}
    		resultMap.put("operationType", operationType);
    		resultMap.put("rowlock", Long.toString(rowlock));
    	}
    	else{
    		/**
    		 * U或者I的数据
    		 * 提取最后修改的字段的时间搓作为rowlock
    		 */
    		Cell maxTimeCell = null;
			for (Cell cell : indbResult.rawCells()){
				if (rowlock < cell.getTimestamp()) {
					rowlock=cell.getTimestamp();
					maxTimeCell=cell;
				}
			}
			resultMap=baseHBaseDao.transResult2Map(tableName, indbResult);
			resultMap.put("operationType", operationType);
    		resultMap.put("rowlock", Long.toString(rowlock));
    	}
    	return resultMap;
    }
}
