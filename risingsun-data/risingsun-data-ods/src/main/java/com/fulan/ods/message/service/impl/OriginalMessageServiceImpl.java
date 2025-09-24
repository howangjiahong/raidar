package com.fulan.ods.message.service.impl;


import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.ods.dao.IOriginalMessageDao;
import com.fulan.ods.dao.MessageErrMessagesDao;
import com.fulan.ods.exception.service.IExceptionService;
import com.fulan.ods.exception.service.impl.MessageExceptionServiceImpl;
import com.fulan.ods.message.dao.impl.MessageErrMessagesHBaseDaoImpl;
import com.fulan.ods.message.dao.impl.OriginalMessageHbaseDaoImpl;
import com.fulan.ods.message.service.IOriginalMessageService;
import com.fulan.ods.model.OriginalMessage;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/18 14:11
 * @Description: 处理OriMessage对象
 * @Version: 1.0
 * TO-DO 小江
 * 1、OffsetUtil要重构一下
 * 2、
 */
public class OriginalMessageServiceImpl implements IOriginalMessageService {
	private static Logger logger = LoggerFactory.getLogger(OriginalMessageServiceImpl.class);
	private IOffsetService offsetService = new OffsetServiceHBaseImpl();
	private IOriginalMessageDao iOriginalMessageDao = new OriginalMessageHbaseDaoImpl();
	private MessageErrMessagesDao messageErrMessagesDao = new MessageErrMessagesHBaseDaoImpl();
	private IExceptionService messageExceptionService=new MessageExceptionServiceImpl();
	
	public void saveMessageProcess(String systemCode,ConsumerRecord<String, String> consumerRecord,Map<String,String> effectiveOFFset){
		
	}
	/**
	 * 本方法实现如下功能
	 * 1、将从KAFKA中提取的JSON 转换为OriginalMessage
	 * 2、将转换失败的OriginalMessage 保存到异常表，并且修改offset_detail_info
	 * 3、将转换成功的保存到IDNEX_M
	 * 4、将保存INDEX_M失败的数据，保存到异常表（这里不修改offset_detail_info的数据，后续再补偿一次）
	 * 5、将保存INDEX_M失败的数据，投递到异常补数的TOPIC中
	 * 6、提取保存INDEX_M成功的数据返回，用于后续source层的输入
	 * @param effectiveOFFset KAFKA的信息
	 * @return
	 */
	@Override
	public List<OriginalMessage> batchMessageProcess(String systemCode, List<ConsumerRecord<String, String>> ConsumerRecordList, Map<String,String> effectiveOFFset){
		List<OriginalMessage> resultList=new ArrayList<OriginalMessage>();
		/**
		 * 存放不需要的json
		 */
		List<OriginalMessage> noNeedList=new ArrayList<OriginalMessage>();
		if(ConsumerRecordList == null){
			return resultList;
		}
		ConsumerRecordList.stream().forEach(consumerRecord->{
			OriginalMessage message = new OriginalMessage(systemCode, consumerRecord, effectiveOFFset);
			/**
			 * 数据分为：不需要的，和需要的
			 * 不需要的数据 不向下流转，直接终止
			 */
			if(message.isNeed()==false){
				noNeedList.add(message);
			}
			else{
				resultList.add(message);
				if(message.isValid() == true&&message.isStop()==false&&message.isExpire()==false){
					/**
					 * 将有效的，非过期的数据进行保存
					 */
					boolean isSuccess = iOriginalMessageDao.saveMessage(message);
					PrintLogUtil_V2.println_monitor("ODS","Save Message",message.getTableInfo()+"--result="+isSuccess);
					message.setSuccessSaveIndexM(isSuccess);
				}
			}
		});
		/**
		 * 将不需要的JSON删除offsetdetail
		 */
		for(OriginalMessage message:noNeedList){
			offsetService.deleteOffsetDetailInfo(message.getTopic(), message.getPartitionId(), message.getOffset());
		}
		return  resultList;
	}

	public void bakjsonMessageProcess(String systemCode,ConsumerRecord<String, String> consumerRecord, Map<String,String> effectiveOFFset){
		if(consumerRecord == null){
			return;
		}
		OriginalMessage message = new OriginalMessage(systemCode, consumerRecord, effectiveOFFset);
		/**
		 * 数据分为:不需要的和需要的,不需要的数据不执行备份
		 */
		if(message.isNeed()==false){
			return;
		}
		/**
		 * 将有效的,非过期的数据进行保存,保存在备份表
		 */
		if(message.isValid() == true&&message.isStop()==false&&message.isExpire()==false){
			try{
				iOriginalMessageDao.bakjson(message);
			}catch (Exception e){
				iOriginalMessageDao.bakExceptionJson(message);
			}
		}else {
			iOriginalMessageDao.bakExceptionJson(message);
		}
	}

	
	

}
