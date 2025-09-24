package com.fulan.dwd.service.impl;

import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.observer.chain.InitPreparepersistAfterChainHandler;
import com.fulan.dwd.relation.FindRelationship;
import com.fulan.dwd.rollBackService.Impl.DwdGenerateFallbackObjectServiceImpl;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.PreparePersistPhysicalRecordService;
import com.fulan.dwd.where.Where;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;





import org.apache.kafka.clients.consumer.ConsumerRecord;





import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class PhysicalProcessServiceImpl implements PhysicalProcessService {

    FindRelationship findRelationship;
    Where where;
    IPhysicalService physicalService;
    ISourceRecordStepService iSourceRecordService;
    DwdGenerateFallbackObjectServiceImpl dwdGenerateFallbackObjectService;
    InitPreparepersistAfterChainHandler initPreparepersistAfterChainHandler;
    protected PreparePersistPhysicalRecordService preparePersistPhysicalRecordService;
    public PhysicalProcessServiceImpl(){
        findRelationship = new FindRelationship();
        where = new Where();
        physicalService= new PhysicalServiceImpl();
        iSourceRecordService = new SourceRecordServiceImpl();
        dwdGenerateFallbackObjectService= new DwdGenerateFallbackObjectServiceImpl();
        preparePersistPhysicalRecordService=new PreparePersistPhysicalRecordServiceImpl();
        initPreparepersistAfterChainHandler = new InitPreparepersistAfterChainHandler();
    }
    /**
     * 对physical对象进行初始化操作，生成待保存的对象
     * 后续如果存在优先级覆盖代码，在这里做进一步扩展
     * @param physicalList
     * @return
     */
    public List<PhysicalRecord> preparePhysicalWaitingToSaved(List<PhysicalRecord> physicalList){
    	List<PhysicalRecord> resultList = new ArrayList<PhysicalRecord>();
    	if(physicalList==null||physicalList.isEmpty()){
    		return resultList;
    	}
    	for(PhysicalRecord physicalRecord:physicalList){
    		try
    		{
    			if(physicalRecord.isExpire()||physicalRecord.isStop()){
            		continue;
            	}
    		}
    		catch(Exception ex){
    			
    		}
    	}
    	return resultList;
    }
    
    /**
     * 基于source对象创建物理对象
     * 1、找关系
     * 特殊处理
     * 2、基于找关系的结果创建物理对象
     * 特殊处理
     * @param sourceRecordList
     * @return 
     * YHP 2020-11-27 09:47作废
     * 此方法将被弃用，由于不能获取不满足where条件过滤失败的数据，
     * 将使用 getFindRelationsAllResult getPhysicalRecord_WhereIsTrue两个方法替代
     */
    @Deprecated
    public List<PhysicalRecord> createPhysicalRecord(List<SourceRecord> sourceRecordList){
    	List<PhysicalRecord> physicalRecordResultList = new ArrayList<PhysicalRecord>();
    	/**
    	 * 找关系 初始化物理数据 执行where过滤
    	 */
    	sourceRecordList.stream().forEach(sourceRecord -> {
    		//PrintLogUtil.println("*-DWD-*"+sourceRecord.getTableInfo()+"-ODS-create physical-");
    		if(sourceRecord.isExpire()||sourceRecord.isStop()){
    			return;
    		}
            List<PhysicalRecord> physicalRecordList = findRelationship.findRelations(sourceRecord);
            for(PhysicalRecord physical:physicalRecordList){
            	PrintLogUtil.println_monitor("DWD", "findRelation Result", physical.getTableInfo_brief());
            }
            physicalRecordResultList.addAll(physicalRecordList);
    	});
    	/**
    	 * 执行找关系后的特殊处理
    	 * 预留未实现
    	 */
    	this.executeFindRelationAfter(null, null);
    	/**
    	 * 执行物理对象赋值的操作
    	 */
    	physicalRecordResultList.stream().forEach(physicalRecord->{
    		preparePersistPhysicalRecordService.preparePersistPhysicalRecord(physicalRecord);
    	});
    	/**
    	 * 执行物理对象赋值后的特殊处理
    	 * 预留未实现
    	 */
        Map<String,Object> context = new HashMap<>();
        context.put("physicalRecordResultList",physicalRecordResultList);
    	this.executePreparePersistAfter(context, null);
    	return physicalRecordResultList;
    }
    
    /**
     * 保存物理数据
     * @param physicalRecord
     * @return
     */
    @Override
    public SavePhysicalRecordVO savePhysicalRecord(PhysicalRecord physicalRecord){
    	SavePhysicalRecordVO record=null;
    	try
		{
			record=physicalService.savePhysical(physicalRecord);
			PrintLogUtil.println(physicalRecord.getTableInfo()+"-DWD-save physical result is:"+record.isSaveResult());
			if(record.isSaveResult()==false){
				PrintLogUtil.println("*DWD*-2-record isSaveResult is false "+record.getTableInfo_SCN());
				String[] arr={
						physicalRecord.getSystemCode(),
						physicalRecord.getTableName(),
						physicalRecord.getRowkey(),
						physicalRecord.getRequestSourceRecord().getTableName(),
						physicalRecord.getRequestSourceRecord().getRowkey(),
						physicalRecord.getRequestSourceRecord().getScn()
				};
				PhysicalErrorUtil.setPhysicalErrorCode_continue(physicalRecord, "savePhysicalRecord", "PHYSICAL-ERROR-1014", arr, null, "");
			}
		}
		catch(Exception ex){
			String[] arr={
					physicalRecord.getSystemCode(),
					physicalRecord.getTableName(),
					physicalRecord.getRowkey(),
					physicalRecord.getRequestSourceRecord().getTableName(),
					physicalRecord.getRequestSourceRecord().getRowkey(),
					physicalRecord.getRequestSourceRecord().getScn()
			};
			PhysicalErrorUtil.setPhysicalErrorCode_continue(physicalRecord, "savePhysicalRecord", "PHYSICAL-ERROR-1013", arr, ex, "");
		}
    	//this.executeSavePhysicalRecordAfter(null, null);
    	return record;
    }
    /**
     * 保存物理对象
     * @param
     * @return
     */
    @Override
    public List<SavePhysicalRecordVO> savePhysicalRecord(List<PhysicalRecord> physicalList){
    	/**
    	 * 保存物理数据
    	 */
    	List<SavePhysicalRecordVO> recordList=new ArrayList<SavePhysicalRecordVO>();
    	physicalList.forEach(physicalRecord ->{
    		SavePhysicalRecordVO record=savePhysicalRecord(physicalRecord);
    		recordList.add(record);
    	});
    	return recordList;
    }
    /**
     * 此方法用于执行回退操作时调用
     * @param physicalList
     * @return
     */
    @Override
    public List<SavePhysicalRecordVO> savePhysicalRecord_fallback(List<PhysicalRecord> physicalList){
    	/**
    	 * 保存物理数据
    	 */
    	List<SavePhysicalRecordVO> recordList=new ArrayList<SavePhysicalRecordVO>();
    	//-----------------------------------
    	if(physicalList==null||physicalList.isEmpty()){
    		return recordList;
    	}
    	for(PhysicalRecord physicalRecord:physicalList){
    		PrintLogUtil.println("*-ODS-*-physical fallback-"+physicalRecord.getTableInfo());
    		SourceRecord requestSourceRecord=physicalRecord.getRequestSourceRecord();
    		if(physicalRecord.isStop()){
    			/**
    			 * 设置source的stop为true
    			 */
    			//requestSourceRecord.setStop(true);
    			//SOURCE-ERROR-1029 = source fallback error:sourceTableName is {0},sourceRowkey is {1},sourceScn is {2},physcialTableName is {3},physicalRowkey is {4}
    			String[] arr={requestSourceRecord.getTableName(),
    					requestSourceRecord.getRowkey(),
    					requestSourceRecord.getScn(),
    					physicalRecord.getTableName(),
    					physicalRecord.getRowkey()};
    			SourceErrorUtil.setSourceErrorCode_continue(requestSourceRecord, "savePhysicalRecord_fallback", "SOURCE-ERROR-1029", arr, null, "");
    			continue;
    		}
    		if(requestSourceRecord.isStop()){
    			/**
    			 * 设置source的stop为true
    			 */
    			String[] arr={requestSourceRecord.getTableName(),
    					requestSourceRecord.getRowkey(),
    					requestSourceRecord.getScn(),
    					physicalRecord.getTableName(),
    					physicalRecord.getRowkey()};
    			SourceErrorUtil.setSourceErrorCode_Stop(requestSourceRecord, "savePhysicalRecord_fallback", "SOURCE-ERROR-1030", arr, null, "");
    			continue;
    		}
    		SavePhysicalRecordVO record=null;
    		try{
    			record=physicalService.savePhysical(physicalRecord);
    			recordList.add(record);
    			if(record==null){
    				PrintLogUtil.println("*DWD*-fallback-record is null--"+physicalRecord.getTableInfo());
    				SourceRecord sourceRecord=physicalRecord.getRequestSourceRecord();
        			String[] arr=new String[]{
            				physicalRecord.getSystemCode(),
            				physicalRecord.getTableName(),
                            physicalRecord.getRowkey(),
                            sourceRecord.getSourceSystem(),
                            sourceRecord.getTableName(),
                            sourceRecord.getRowkey()
            			};
    				SourceErrorUtil.setSourceErrorCode_continue(physicalRecord.getRequestSourceRecord(), "savePhysicalRecord_fallback", "SOURCE-ERROR-1014", arr, null, "");
    			}
    			else if(record.isSaveResult()==false){
    				PrintLogUtil.println("*DWD*-fallback-record.isSaveResult-false--"+physicalRecord.getTableInfo());
    				SourceRecord sourceRecord=physicalRecord.getRequestSourceRecord();
        			String[] arr=new String[]{
            				physicalRecord.getSystemCode(),
            				physicalRecord.getTableName(),
                            physicalRecord.getRowkey(),
                            sourceRecord.getSourceSystem(),
                            sourceRecord.getTableName(),
                            sourceRecord.getRowkey()
            			};
    				SourceErrorUtil.setSourceErrorCode_continue(physicalRecord.getRequestSourceRecord(), "savePhysicalRecord_fallback", "SOURCE-ERROR-1014", arr, null, "");
    			}
    			else{
    				PrintLogUtil.println("*DWD*-fallback-record.isSaveResult-true--"+physicalRecord.getTableInfo());
    			}
    		}
    		catch(Exception ex){
    			ex.printStackTrace();
    			SourceRecord sourceRecord=physicalRecord.getRequestSourceRecord();
    			String[] arr=new String[]{
        				physicalRecord.getSystemCode(),
        				physicalRecord.getTableName(),
                        physicalRecord.getRowkey(),
                        sourceRecord.getSourceSystem(),
                        sourceRecord.getTableName(),
                        sourceRecord.getRowkey()
        			};
    			SourceErrorUtil.setSourceErrorCode_continue(physicalRecord.getRequestSourceRecord(), "savePhysicalRecord_fallback-3", "SOURCE-ERROR-1013", arr, ex, "");
    		}
    	}
    	
    	/**
    	 * 执行保存后的特殊处理
    	 * 预留未实现
    	 */
    	this.executeSavePhysicalRecordAfter(null, null);
    	return recordList;
    }

    
    /**
     * 找关系后的特殊处理
     * @param context
     * @param result
     */
    protected void executeFindRelationAfter(Map<String,Object> context,Map<String,Object> result){
    	return;
    }
    /**
     * 准备待保存物理对象后特殊处理
     * @param context
     * @param result
     */
    protected void executePreparePersistAfter(Map<String,Object> context,Map<String,Object> result){
        initPreparepersistAfterChainHandler.execute(context,result);
    }
    /**
     * 保存物理表后的特殊处理
     */
    protected void executeSavePhysicalRecordAfter(Map<String,Object> context,Map<String,Object> result){
    	return;
    }
	@Override
	public Map<String, List<PhysicalRecord>> getFindRelationsAllResult(
			List<SourceRecord> sourceRecordList) {
		return null;
	}
	@Override
	public List<PhysicalRecord> getPhysicalRecord_WhereIsTrue(
			Map<String, List<PhysicalRecord>> allPhysicalMap) {
		return null;
	}
}
