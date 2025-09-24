package com.fulan.ods.exception.service.impl;

import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.kafka.constants.TopicConfig;
import com.fulan.kafka.producer.SendKafkaSubInfo;
import com.fulan.kafka.service.ISendKafkaService;
import com.fulan.kafka.service.impl.SendKafkaServiceImpl;
import com.fulan.ods.dao.IOdsDao;
import com.fulan.ods.exception.ErrorMessageUtil;
import com.fulan.ods.exception.service.IExceptionService;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.dao.impl.SourceHBaseDaoImpl;

public abstract class AbstractExceptionService implements IExceptionService{

	private static final long serialVersionUID = 7656314178890501348L;
	protected IOdsDao iOdsDao = new SourceHBaseDaoImpl();
	protected ISendKafkaService iSendKafkaService=new SendKafkaServiceImpl();
	/**
	 * 创建Put对象
	 * @param oriMessage
	 * @param errorCode
	 * @param errorInfo
	 * @param errorTable
	 * @param allErrorCode
	 * @param allErrorMessage
	 * @return
	 */
	protected Put createExceptionPut(OriginalMessage oriMessage,
			String errorCode,String errorInfo,String errorTable,
			String allErrorCode,String allErrorMessage){
		PrintLogUtil.println("--->Exception:"+":"+allErrorMessage+":tableInfo"+oriMessage.getTableInfo());
		String errKey = oriMessage.getExceptionRowkey();
		Put put = new Put(Bytes.toBytes(errKey));
		//系统来源
        iOdsDao.addColumn(put, Constants.SYSCODE, oriMessage.getSourceSystem());
        //表名
        iOdsDao.addColumn(put, Constants.TABLENAME, oriMessage.getTableName());
        //错误编码
        iOdsDao.addColumn(put, "err_code", errorCode);
        //错误信息
        iOdsDao.addColumn(put, "err_msg", errorInfo);
        iOdsDao.addColumn(put, "err_tableInfo", errorTable);
        iOdsDao.addColumn(put, "all_err_code", allErrorCode);
        iOdsDao.addColumn(put, "all_tableInfo", errorTable);
        iOdsDao.addColumn(put, "all_errMsg", allErrorMessage);
        //增加字段rowid,messageun,parition,offset字段
        iOdsDao.addColumn(put, KafkaEnvConstant.OFFSET, oriMessage.getOffset());
        iOdsDao.addColumn(put, KafkaEnvConstant.GROUPID, oriMessage.getGroupId());
        //"k_partitionId"
        iOdsDao.addColumn(put, KafkaEnvConstant.PARTITION, oriMessage.getPartitionId());
        iOdsDao.addColumn(put, KafkaEnvConstant.TOPIC, oriMessage.getTopic());
        iOdsDao.addColumn(put, "opTs", oriMessage.getOpTs());
        iOdsDao.addColumn(put, "json", oriMessage.getOriMessageJson());
        return put;
	}
	/**
	 * 设置ct_num
	 * @param errorRecords
	 * @param tableName
	 */
	protected void setCtNum(List<OriginalMessage> errorRecords, String tableName) {
		errorRecords.stream()
				//超500类型的异常不累计重投次数
				.filter(originalMessage -> {
					if (ErrorMessageUtil.getAllErrorMessage(originalMessage).contains("scan-data-by-filter-More-than")){
						return false;
					}
					return true;
				})
				.forEach(oriMessage -> {
					String errKey = oriMessage.getExceptionRowkey();
					long ct_num = iOdsDao.singleIncreament(tableName, errKey, Constants.HBASE_TABLES_FAMILY, Constants.EXCEPTION_CT_NUM, 1l, 3);
					oriMessage.setCt_num(ct_num);
				});
	}
	/**
	 * 投递JSON到异常补数TOPIC
	 * @param errorRecord
	 */
	protected void sendExceptionJson(List<OriginalMessage> errorRecord){
    	int batchSize = 100;
    	if(errorRecord==null||errorRecord.isEmpty()){
    		return;
    	}
    	List<SendKafkaSubInfo> sendKafkaSubInfoList = new ArrayList<SendKafkaSubInfo>();
    	for(OriginalMessage oriMessage:errorRecord){

			//超500类型的异常数据不进行重投
			if (ErrorMessageUtil.getAllErrorMessage(oriMessage).contains("scan-data-by-filter-More-than")){
				continue;
			}

    		if(oriMessage.getCt_num()>Constants.EXCEPTION_CT_NUM_VALUE){
    			continue;
    		}
    		SendKafkaSubInfo sendKafkaSubInfo = new SendKafkaSubInfo();
    		String errKey = oriMessage.getRowkey();
    		sendKafkaSubInfo.setRowkey(errKey);
    		sendKafkaSubInfo.setJson(oriMessage.getOriMessageJson());
            sendKafkaSubInfo.setSysCode(oriMessage.getSourceSystem());
            sendKafkaSubInfo.setTableName(oriMessage.getTableName());
            sendKafkaSubInfo.setType(oriMessage.getOperationType().getValue());
            String exbsTopic = TopicConfig.getInstance().getTopic(Constants.EXCEPTION_TOPIC_NAME);
            sendKafkaSubInfo.setTarTopic(exbsTopic);
            sendKafkaSubInfoList.add(sendKafkaSubInfo);
            if(sendKafkaSubInfoList.size() % batchSize == 0){
            	iSendKafkaService.batchSendKafka(sendKafkaSubInfoList);
                sendKafkaSubInfoList.clear();
            }
    	}
    	if(sendKafkaSubInfoList.isEmpty() == false){
            iSendKafkaService.batchSendKafka(sendKafkaSubInfoList);
            sendKafkaSubInfoList.clear();
        }
    }
	
	
}
