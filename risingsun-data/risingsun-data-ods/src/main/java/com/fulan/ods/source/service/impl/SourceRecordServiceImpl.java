package com.fulan.ods.source.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.JudmentPiLiangScnUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.impl.DaoCompareOp;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.ods.addition.chain.InitSourceRecordSaveAfterChainHandler;
import com.fulan.ods.addition.chain.InitSourceRecordSaveBeforeChainHandler;
import com.fulan.ods.dao.IOdsDao;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.exception.service.IExceptionService;
import com.fulan.ods.exception.service.ISourceExceptionService;
import com.fulan.ods.exception.service.impl.SourceExceptionServiceImpl;
import com.fulan.ods.message.service.IOriginalMessageService;
import com.fulan.ods.message.service.impl.OriginalMessageServiceImpl;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.impl.OdsFallbackServiceImpl;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl_old;
import com.fulan.ods.source.dao.impl.SourceHBaseDaoImpl;
import com.fulan.ods.source.dao.impl.SourceHBaseDaoImpl;
import com.fulan.ods.source.service.ISourceRecordProcessService;
import com.fulan.ods.source.service.ISourceRecordStepService;

import org.apache.hadoop.hbase.filter.CompareFilter.CompareOp;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.protocol.types.Field;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * @Author  Administrator
 * @Description //实现ODS层的相关Service方法
 * @Date 13:00 2020/8/27
 * @Param
 * @return
 **/
public class SourceRecordServiceImpl implements ISourceRecordStepService{

	private IOdsDao sourceDao = new SourceHBaseDaoImpl();
	private OdsFallbackServiceImpl odsFallbackService = new OdsFallbackServiceImpl();
    private SourceFallbackServiceImpl_old odsGenerateFallbackObjectService = new SourceFallbackServiceImpl_old();
	private InitSourceRecordSaveAfterChainHandler sourceRecordSaveAfterChainHandler;
	//private InitSourceRecordSaveBeforeChainHandler sourceRecordSaveBeforeChainHandler;
	private IOffsetService offsetService = new OffsetServiceHBaseImpl();
	private IExceptionService sourceExceptionService;
	public SourceRecordServiceImpl(){
		sourceRecordSaveAfterChainHandler=new InitSourceRecordSaveAfterChainHandler();
		//sourceRecordSaveBeforeChainHandler=new InitSourceRecordSaveBeforeChainHandler();
		sourceExceptionService = new SourceExceptionServiceImpl();
	}

	
	
	@Override
	public List<SourceRecord> createSourceRecord(List<OriginalMessage> originalMessageList) {
		/**
		 * 创建OriMessage对象，并且保持index_m,处理创建OriMessage发生的异常
		 */
		List<SourceRecord> sourceRecordList = new ArrayList<>();
		
		/**
		 * 创建SourceRecord,并且处理创建SourceRecord发生的异常
		 */
		for(OriginalMessage originalMessage:originalMessageList){
			if(originalMessage.isExpire()){
				continue;
			}
			if(originalMessage.isStop()){
				continue;
			}
			if(originalMessage.isValid()==false){
				continue;
			}
			SourceRecord sourceRecord=new SourceRecord(originalMessage);
			sourceRecordList.add(sourceRecord);
			PrintLogUtil_V2.println_monitor("ODS","Create Source",sourceRecord.getTableInfo());
		}

		/**
		 * 执行SOURCE创建后的特殊处理
		 */
        //dataStepEnum = (initDataStepType() != null ? initDataStepType() : dataStepEnum);
		//this.executeSourceRecordSaveBeforeHandler(sourceRecordList);
		return sourceRecordList;

	}

//	@Override
//	public void executeSourceRecordSaveBeforeHandler(List<SourceRecord> sourceRecordList) {
//		Map<String, Object> context = new HashMap<String, Object>();
//		Map<String, Object> result = new HashMap<String, Object>();
//		context.put("sourceRecordList",sourceRecordList);
//		sourceRecordSaveBeforeChainHandler.execute(context,result);
//	}
	@Override
	public void exceuteSourceRecordSaveAfterHandler(List<SourceRecord> sourceRecordList) {
		Map<String, Object> context = new HashMap<String, Object>();
		Map<String, Object> result = new HashMap<String, Object>();
		context.put("sourceRecordList",sourceRecordList);
		sourceRecordSaveAfterChainHandler.execute(context, result);
	}

	public void saveSourceRecode(SourceRecord sourceRecord){
		if(sourceRecord==null){
			return;
		}
		if(sourceRecord.isContinueError()||sourceRecord.isStop()){
			return;
		}
	}
	@Override
	public void saveSourceRecodeList(List<SourceRecord> sourceRecordList){
		
		sourceRecordList.forEach(sourceRecord -> {
			if(sourceRecord.isExpire()||sourceRecord.isStop()){
				return;
			}
			OriginalMessage oriMessage=sourceRecord.getOriMessage();
			if(oriMessage.getSourceErrNum()>0||oriMessage.getPhysicalErrNum()>0||oriMessage.getSummaryErrNum()>0){
				return;
			}
			boolean saveSourceResult = this.saveSourceRecord(sourceRecord);
			boolean saveIndexResult = this.saveSourceIndex(sourceRecord);
			PrintLogUtil_V2.println_monitor("ODS","Save Source",sourceRecord.getTableInfo()+"--sourceResult="+saveSourceResult+"--indexResult="+saveIndexResult);
			if (saveSourceResult&&saveIndexResult&&sourceRecord.getTableName().startsWith("MAX")) {
				saveMaxJson(sourceRecord);
			}
			sourceRecord.setDataStep(4);
		});
		this.exceuteSourceRecordSaveAfterHandler(sourceRecordList);
	}


	@Override
	public List<SourceRecord> generateFallbackObject(List<SourceRecord> requestSourceRecord) {
		List<SourceRecord> fallBackSourceRecodesList = new ArrayList<>();
		requestSourceRecord.forEach(sourceRecord -> {
			List<SourceRecord> rollBackSourceRecodes = odsGenerateFallbackObjectService.generateFallbackObject(sourceRecord);
			fallBackSourceRecodesList.addAll(rollBackSourceRecodes);
			sourceRecord.setDataStep(1);
		});
		return fallBackSourceRecodesList;
	}

	public List<SourceRecord> generateFallbackObject(SourceRecord sourceRecord){
     	return odsGenerateFallbackObjectService.generateFallbackObject(sourceRecord);
     }

	@Override
	public boolean odsDataFallBackProcess(List<SourceRecord> fallbackRecordList) {
		 List<SourceRecord> failRollBackList = fallbackRecordList.stream().filter(sourceRecord ->{
			boolean isSuccess = odsFallbackService.fallbackProccess(sourceRecord);
			sourceRecord.setDataStep(3);
			if(isSuccess == false){
			    return true;
            }
			return false;
        }).collect(Collectors.toList());
		if(failRollBackList.isEmpty() == false){
		    return false;
        }
		 return true;
	}

	/**
	 * 保存sourceRecord对象
	 * @param sourceRecord
	 * @return
	 */
	public boolean saveSourceRecord(SourceRecord sourceRecord){
		try
		{
			/*
			 * 判断是否有终止性异常
			 */
			if(sourceRecord.isExpire()){
				return true;
			}
			if (sourceRecord.isStop()) {
				return false;
			}
			/**
			 * 保存source
			 */
			boolean flag=sourceDao.saveSourceRecord(sourceRecord,sourceRecord.getPersistSourceRecord());
			if(flag==false){
				PersistSourceRecord persistSourceRecordInDB = sourceRecord.getPersistSourceRecordInDb();
				if(persistSourceRecordInDB==null){
					String[] arr={
						sourceRecord.getTableName(),
						sourceRecord.getRowkey(),
						sourceRecord.getScn()
					};
					SourceErrorUtil.setSourceErrorCode_Stop(sourceRecord, "saveSourceRecord", "SOURCE-ERROR-1037", null, null, "");
					return false;
				}
				String indbScn = persistSourceRecordInDB.getScn();
				String reqScn = sourceRecord.getPersistSourceRecord().getScn();
				if(indbScn.compareTo(reqScn)<=0){
					String additionInfo="indbScn="+indbScn+"---reqScn="+reqScn;
					String[] arr={
						sourceRecord.getTableName(),
						sourceRecord.getRowkey(),
						sourceRecord.getScn(),
						persistSourceRecordInDB.getTableName(),
						persistSourceRecordInDB.getRowkey(),
						indbScn
					};
					SourceErrorUtil.setSourceErrorCode_Stop(sourceRecord, "saveSourceRecord", "SOURCE-ERROR-1038", arr, null, additionInfo);
					return false;
				}
				if(indbScn.compareTo(reqScn)>0){
					sourceRecord.setExpire(true);
					return true;
				}
			}
			return true;
		}
		catch(Exception ex){
			String[] arr={
				sourceRecord.getTableName(),
				sourceRecord.getRowkey(),
				sourceRecord.getScn()
			};
			SourceErrorUtil.setSourceErrorCode_Stop(sourceRecord, "saveSourceRecord", "SOURCE-ERROR-1039", arr, ex, "");
			return false;
		}
	}
	/**
	 * 保存source的index数据
	 * @param sourceRecord
	 * @return
	 */
	public boolean saveSourceIndex(SourceRecord sourceRecord){
		/*
		 * 判断是否有终止性异常
		 */
		if (sourceRecord.isExpire()){
			return true;
		}
		if (sourceRecord.isStop()) {
			return false;
		}
		Map<String, PersistSourceRecord> indexMap = sourceRecord.getIndexMap();
		boolean isFallback=sourceRecord.isFallback();
		String operType=sourceRecord.getOperationTypeValue();
		for(PersistSourceRecord requestIndex:indexMap.values()){
			try
			{
				/**
				 * 如果是回退流程如何处理
				 * 删除索引，请求的scn=在库的scn
				 */
				if(isFallback){
					/**
					 * 删除索引数据
					 */
					boolean flag=sourceDao.checkAndDelete(requestIndex.getIndexHBaseTableName(), requestIndex.getRowkey(), Constants.SCN, sourceRecord.getScn(), DaoCompareOp.EQUAL.getValue());
					if(flag==false){
						String[] arr={
								sourceRecord.getSourceSystem(),sourceRecord.getTableName(),sourceRecord.getRowkey(),
								requestIndex.getTableName(),requestIndex.getRowkey()
						};
						SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,"deleteIndex", "SOURCE-ERROR-1012",arr,null,"");
						
					}
					continue;
				}
				/**
				 * 如果是正常流程如何处理
				 */
				if(isFallback==false){
					DaoCompareOp daoCompareOp=DaoCompareOp.GREATER_OR_EQUAL;
					long ttl=Constants.TTL_PERMANENT;
					boolean flag=sourceDao.updateSourceIndex(requestIndex, daoCompareOp,ttl);
					if(flag==false){
						String[] arr={
								sourceRecord.getSourceSystem(),sourceRecord.getTableName(),sourceRecord.getRowkey(),
								requestIndex.getTableName(),requestIndex.getRowkey()
						};
						SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,"saveSourceAndIndex", "SOURCE-ERROR-1011",arr,null,"-FK1-");
					}
				}
			}
			catch(Exception ex){
				String[] arr={
						sourceRecord.getSourceSystem(),sourceRecord.getTableName(),sourceRecord.getRowkey(),
						requestIndex.getTableName(),requestIndex.getRowkey()
				};
				SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,"saveSourceAndIndex", "SOURCE-ERROR-1010",arr,null,"");
			}
		}
		return true;
	}
	/**
	 * 保存索引
	 * @param sourceRecord
	 * @return
	 * yhp作废
	 */
	@Deprecated
	public boolean saveSourceIndex_OLD(SourceRecord sourceRecord){
		/*
		 * 判断是否有终止性异常
		 */
		if (sourceRecord.isExpire()){
			return true;
		}
		if (sourceRecord.isStop()) {
			return false;
		}
		Map<String, PersistSourceRecord> indexMap = sourceRecord.getIndexMap();
		for(PersistSourceRecord requestIndex:indexMap.values()){
			try
			{
				PersistSourceRecord indexIndb=requestIndex.getIndexIndb();
				String requestEffective=requestIndex.getColVal("effective");
				/**
				 * 当数据在库的情况
				 */
				if(indexIndb!=null){
					String indbEffective = indexIndb.getColVal("effective");
					DaoCompareOp daoCompareOp=DaoCompareOp.GREATER_OR_EQUAL;
					long ttl=Constants.TTL_PERMANENT;
					if(indbEffective.equals("0")&&requestEffective.equals("0")){
						/**
						 * 如果都是删除 requestScn>=indbSCN 
						 * TTL=3个月
						 */
						daoCompareOp=DaoCompareOp.GREATER_OR_EQUAL;
						ttl=Constants.TTL;
					}
					else if(indbEffective.equals("0")&&requestEffective.equals("1")){
						/**
						 * 如果请求是修改在库删除requestScn>indbSCN 
						 * TTL=永久
						 */
						daoCompareOp=DaoCompareOp.GREATER;
						ttl=Constants.TTL_PERMANENT;
					}
					else if(indbEffective.equals("1")&&requestEffective.equals("0")){
						/**
						 * 如果请求删除，在库修改 requestScn>=indbSCN 
						 * TTL=3个月
						 */
						daoCompareOp=DaoCompareOp.GREATER_OR_EQUAL;
						ttl=Constants.TTL;
					}
					else if(indbEffective.equals("1")&&requestEffective.equals("1")){
						/**
						 * 如果请求修改，在库修改 requestScn>=indbSCN 
						 * TTL=永久
						 */
						daoCompareOp=DaoCompareOp.GREATER_OR_EQUAL;
						ttl=Constants.TTL_PERMANENT;
					}
					boolean flag=sourceDao.updateSourceIndex(requestIndex, daoCompareOp,ttl);
					if(flag==false){
						String[] arr={
								sourceRecord.getSourceSystem(),sourceRecord.getTableName(),sourceRecord.getRowkey(),
								requestIndex.getTableName(),requestIndex.getRowkey()
						};
						SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,"saveSourceAndIndex", "SOURCE-ERROR-1009",arr,null,"");
					}
					continue;
				}
				/**
				 * 在库的数据不存在
				 */
				long ttl=Constants.TTL_PERMANENT;
//				if(requestEffective.equals("0")){
//					ttl=Constants.TTL;
//				}
				boolean flag=sourceDao.insertSourceIndex(requestIndex, ttl);
				if(flag==false){
					String[] arr={
							sourceRecord.getSourceSystem(),sourceRecord.getTableName(),sourceRecord.getRowkey(),
							requestIndex.getTableName(),requestIndex.getRowkey()
					};
					SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,"saveSourceAndIndex", "SOURCE-ERROR-1011",arr,null,"");
				}
				
			}
			catch(Exception ex){
				String[] arr={
						sourceRecord.getSourceSystem(),sourceRecord.getTableName(),sourceRecord.getRowkey(),
						requestIndex.getTableName(),requestIndex.getRowkey()
				};
				SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,"saveSourceAndIndex", "SOURCE-ERROR-1010",arr,null,"-FK2-");
			}
		}
		return true;
	}

	/**
	 * 保存max对应的json到habse
	 * @param sourceRecord
	 * @return
	 */
	public void saveMaxJson(SourceRecord sourceRecord){
		String maxSourceSystem = sourceRecord.getSourceSystem();
		String maxTableName = sourceRecord.getTableName();
		String maxRowkey = sourceRecord.getRowkey();
		String maxScn = sourceRecord.getScn();
		OriginalMessage oriMessage = sourceRecord.getOriMessage();
		String messageTableName = oriMessage.getTableName();
		String messasgeSourceSystem = oriMessage.getSourceSystem();
		String messageRowkey = oriMessage.getRowkey();
		String oriMessageJson = sourceRecord.getOriMessage().getOriMessageJson();
		HashMap<String, String> prepareSaveMap = new HashMap<>();
		prepareSaveMap.put("maxSourceSystem",maxSourceSystem);
		prepareSaveMap.put("maxTableName",maxTableName);
		prepareSaveMap.put("maxRowkey",maxRowkey);
		prepareSaveMap.put("maxScn",maxScn);

		prepareSaveMap.put("messageTableName",messageTableName);
		prepareSaveMap.put("messasgeSourceSystem",messasgeSourceSystem);
		prepareSaveMap.put("messageRowkey",messageRowkey);
		prepareSaveMap.put("oriMessageJson",oriMessageJson);
		String prepareSaveTableName = "IDX_" + maxSourceSystem.toUpperCase() + Constants.SPLIC_TOPIC + maxTableName.toUpperCase() + "_INDEX_M";
		String prepareSaveRowkey = maxRowkey;
		HbaseOperation.putOne(Constants.INDEX_PARTION+prepareSaveTableName,Constants.HBASE_TABLES_FAMILY,prepareSaveRowkey,prepareSaveMap,1);
	}
	
}
