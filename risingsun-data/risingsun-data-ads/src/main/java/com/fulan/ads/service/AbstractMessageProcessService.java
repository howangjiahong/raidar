package com.fulan.ads.service;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.dws.service.ISummaryAccumulationService;
import com.fulan.dws.service.impl.SummaryAccumulationServiceImpl_V3;
import com.fulan.dws.service.impl.SummaryAccumulationServiceImpl_V4;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.exception.ErrorMessageUtil;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;

public abstract class AbstractMessageProcessService implements Serializable{

	private static final long serialVersionUID = -8088529747692662128L;
	protected PhysicalProcessService physicalProcessService;
	protected IPhysicalService physicalService;
	protected ISummaryAccumulationService summaryAccumulationService;
	protected ISourceFallbackService sourceFallbackService;
	protected IPhysicalFallbackService physicalFallbackService;
	public AbstractMessageProcessService(){
		physicalProcessService= new PhysicalProcessServiceImpl();
		physicalService= new PhysicalServiceImpl();
		summaryAccumulationService=new SummaryAccumulationServiceImpl_V4();
		sourceFallbackService=new SourceFallbackServiceImpl();
		physicalFallbackService=new PhysicalFallbackServiceImpl();
	}
	
	public void fallbackProcess(List<SourceRecord> sourceRecordList){
		if(sourceRecordList==null||sourceRecordList.isEmpty()){
			return;
		}
		for(SourceRecord sourceRecord:sourceRecordList){
			this.fallbackProcess(sourceRecord);
		}
	}
	/**
     * 回退
     * @param
     */
    protected void fallbackProcess(SourceRecord requestSourceRecord){
		if(requestSourceRecord==null){
			return;
		}
		if(requestSourceRecord.isExpire()||requestSourceRecord.isStop()){
			return;
		}
		/**
		 * 创建回退对象
		 */
		List<SourceRecord> fallbacks=this.createFallbackObject(requestSourceRecord);
		if(fallbacks==null||fallbacks.isEmpty()){
			//PrintLogUtil_V2.println_monitor("ODS","create fallback","fallback is null"+"--source:"+requestSourceRecord.getTableInfo_brief());
			return;
		}
//		else{
//			for(SourceRecord fallback:fallbacks){
//				PrintLogUtil_V2.println_monitor("ODS","create fallback",fallback.getTableInfo()+"--source:"+requestSourceRecord.getTableInfo_brief());
//			}
//		}
		/**
    	 * 创建物理对象
    	 */
    	List<PhysicalRecord> fallBackPhysicalList=physicalProcessService.createPhysicalRecord(fallbacks);
    	
//    	if(requestSourceRecord.isStop()){
//			/**
//			 * 设置source的stop为true
//			 */
//			String[] arr={requestSourceRecord.getTableName(),
//					requestSourceRecord.getRowkey(),
//					requestSourceRecord.getScn(),
//					"",
//					""};
//			SourceErrorUtil.setSourceErrorCode_Stop(requestSourceRecord, "savePhysicalRecord_fallback", "SOURCE-ERROR-1030", arr, null, "");
//			return;
//		}
    	/**
    	 * 回退物理数据和汇总数据
    	 */
    	for(PhysicalRecord physicalRecord:fallBackPhysicalList){
    		try{
    			if(physicalRecord==null){
    				continue;
    			}
    			
    			/**
    			 * 保存物理表
    			 */
    			SavePhysicalRecordVO record=physicalService.savePhysical(physicalRecord);
    			PrintLogUtil_V2.println_monitor("ODS","fallback Physical",physicalRecord.getTableInfo()+"--source="+requestSourceRecord.getTableInfo_brief()+"--operType="+record.getOperationType()+"--result="+record.isSaveResult());
    			/**
    			 * 汇总计算--不管保存是否成功都会触发汇总计算
    			 */
    			summaryAccumulationService.summaryProcess(record);
				/**
                 * 回退物理表失败,需要标记sourceRecord为stop
				 * 在physicalService.savePhysical()内部对于异常直接标记在orimessage对象上,
				 * 显式的针对物理表处理结果相应的标记 sourceRecord对应状态
				 * 1.physicalService.savePhysical = false,sourceRecord = stop
				 */
				if(physicalRecord.isStop()){
					String[] arr=new String[]{
							physicalRecord.getSystemCode(),
							physicalRecord.getTableName(),
							physicalRecord.getRowkey(),
							requestSourceRecord.getSourceSystem(),
							requestSourceRecord.getTableName(),
							requestSourceRecord.getRowkey()
					};
					OriginalMessage originalMessage = physicalRecord.getRequestSourceRecord().getOriMessage();
					String allErrorMessage = ErrorMessageUtil.getPhysicalAllErrMessage(originalMessage);
					SourceErrorUtil.setSourceErrorCode_Stop(requestSourceRecord,
							"savePhysicalRecord_fallback-1",
							"SOURCE-ERROR-1013",
							arr,
							null,
							allErrorMessage);
				}
    		}
    		catch(Exception ex){
    			String[] arr=new String[]{
        				physicalRecord.getSystemCode(),
        				physicalRecord.getTableName(),
                        physicalRecord.getRowkey(),
                        requestSourceRecord.getSourceSystem(),
                        requestSourceRecord.getTableName(),
                        requestSourceRecord.getRowkey()
        			};
    			SourceErrorUtil.setSourceErrorCode_continue(requestSourceRecord, "savePhysicalRecord_fallback-2", "SOURCE-ERROR-1013", arr, ex, "");
    		}
    	}
    	/**
    	 * 回退SOURCE层的数据
    	 */
//    	if(sourceRecord.isContinueError()||sourceRecord.isStop()||sourceRecord.isExpire()){
//    		return;
//    	}
    	for(SourceRecord fallback:fallbacks){
    		if(fallback.isContinueError()||fallback.isStop()){
    			continue;
    		}
    		boolean flag=sourceFallbackService.saveFallbackObject(fallback);
    		if(flag==false){
    			continue;
    			//break;
    		}
    	}
	}
    
    /**
   	 * 创建回退对象
   	 * @param sourceRecord
   	 * @return
   	 */
   	private List<SourceRecord> createFallbackObject(SourceRecord sourceRecord){
   		List<SourceRecord> fallbacks=new ArrayList<SourceRecord>();
   		if(sourceRecord==null){
   			return fallbacks;
   		}
   		if(sourceRecord.isExpire()||sourceRecord.isStop()){
   			return fallbacks;
   		}
   		Set<String> sourceKeys=sourceFallbackService.getKeyFields(sourceRecord.getSourceSystem(), sourceRecord.getTableName());
   		Set<String> physicalKeys=physicalFallbackService.getKeyFields(sourceRecord.getSourceSystem(), sourceRecord.getTableName());
   		Set<String> keyfileds=new HashSet<String>();
   		keyfileds.addAll(sourceKeys);
   		keyfileds.addAll(physicalKeys);
   		if(keyfileds.isEmpty()){
   			return fallbacks;
   		}
   		fallbacks=sourceFallbackService.createFallbackObject(sourceRecord, keyfileds);
   		if(fallbacks==null){
   			return new ArrayList<SourceRecord>();
   		}
   		return fallbacks;
   	}
   	
}
