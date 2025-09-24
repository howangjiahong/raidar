package com.fulan.ods.exception.service.impl;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.ods.exception.service.IGrimReaperExceptionService;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.dao.impl.SourceHBaseDaoImpl;
/**
 * 死神异常处理
 * @author Administrator
 *
 */
public class GrimReaperExceptionServiceImpl implements IGrimReaperExceptionService{
	
	private static final long serialVersionUID = 3837684282581417968L;
	private IBaseDao iBaseDao;
	public String GRIM_REAPER_DETAIL_NAME=Constants.GRIM_REAPER_DETAIL_NAME;
	public GrimReaperExceptionServiceImpl(){
		this.iBaseDao = new SourceHBaseDaoImpl();
	}
	/**
	 * 保存死神异常表
	 * @param sysCode
	 * @param consumerRecordList
	 * @param batchInfo
	 * @param ex
	 * @param errorCode
	 */
	public  void saveGrimReaperException(String sysCode,List<ConsumerRecord<String,String>> consumerRecordList,Map<String,String>batchInfo,Exception ex,String errorCode){
		try{
			if(consumerRecordList == null){
				return;
			}
			List<Put> putList = new ArrayList<Put>();
			int batchSize = 100;
			consumerRecordList.forEach(consumerRecord ->{
				String json = consumerRecord.value();
		        String offset = Long.toString(consumerRecord.offset());
		        String partition = Long.toString(consumerRecord.partition());
		        String topic =consumerRecord.topic();
		        String rowKey =Md5Utils.md5(json).substring(0, 6)+Constants.ROWKEY_DEMILITER+Md5Utils.md5(json);
		        Put put = new Put(Bytes.toBytes(rowKey));
		        String familyName = Constants.HBASE_TABLES_FAMILY;
		        HbaseOperation.addColumn(put, familyName,Constants.SYSCODE,sysCode);
		        HbaseOperation.addColumn(put, familyName,Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(""));
		        HbaseOperation.addColumn(put, familyName,KafkaEnvConstant.OFFSET, offset);
		        HbaseOperation.addColumn(put, familyName,KafkaEnvConstant.PARTITION,partition);
		        HbaseOperation.addColumn(put, familyName,KafkaEnvConstant.GROUPID,batchInfo.get(KafkaEnvConstant.GROUPID));
		        HbaseOperation.addColumn(put, familyName,KafkaEnvConstant.TOPIC, topic);
		        HbaseOperation.addColumn(put, familyName,KafkaEnvConstant.START_OFFSET, batchInfo.get(KafkaEnvConstant.START_OFFSET));
		        HbaseOperation.addColumn(put, familyName,KafkaEnvConstant.END_OFFSET, batchInfo.get(KafkaEnvConstant.END_OFFSET));
		        HbaseOperation.addColumn(put, familyName,Constants.ORI_MESSAGE_JSON,json);
		        HbaseOperation.addColumn(put, familyName,"error_code",errorCode); 
		        if(ex!=null){
		            HbaseOperation.addColumn(put, familyName,"error_info",BusinessException.getErrorMessage(ex));
		        }
		        else{
		        	HbaseOperation.addColumn(put, familyName,"error_info","");
		        }
		        PrintLogUtil.println("saveGrimReaperException--json--"+json);
		        putList.add(put);
		        if(putList.size() %batchSize == 0){
		        	iBaseDao.batchPut(putList,GRIM_REAPER_DETAIL_NAME);
		        	putList.clear();
		        }
			});
			if(putList.isEmpty() == false){
				iBaseDao.batchPut(putList,GRIM_REAPER_DETAIL_NAME);
				putList.clear();
			}
		}
		catch(Exception e){
			PrintLogUtil.println(BusinessException.getErrorMessage(e));
		}
	}
	/**
	 * 删除死神异常
	 * @param sourceRecordList
	 */
	public void deleteException(List<OriginalMessage> recordList){
		List<Delete> deleteList = new ArrayList<Delete>();
		recordList.stream().forEach(originalMessage -> {
			String rowKey=originalMessage.getGrimExceptionRowkey();
			Delete delete = new Delete(Bytes.toBytes(rowKey));
			deleteList.add(delete);
			PrintLogUtil.println("delete "+GRIM_REAPER_DETAIL_NAME+" :tableName:"+originalMessage.getTableName()+":rowkey:"+originalMessage.getGrimExceptionRowkey());
		});
		iBaseDao.batchDelete(deleteList,GRIM_REAPER_DETAIL_NAME);
	}
}
