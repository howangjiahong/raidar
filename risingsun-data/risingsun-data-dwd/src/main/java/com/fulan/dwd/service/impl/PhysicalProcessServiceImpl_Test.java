package com.fulan.dwd.service.impl;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.observer.chain.InitPreparepersistAfterChainHandler;
import com.fulan.dwd.relation.FindRelationship;
import com.fulan.dwd.service.PreparePersistPhysicalRecordService;
import com.fulan.ods.model.SourceRecord;

public class PhysicalProcessServiceImpl_Test {
	protected FindRelationship findRelationship;
	protected PreparePersistPhysicalRecordService preparePersistPhysicalRecordService;
	protected InitPreparepersistAfterChainHandler initPreparepersistAfterChainHandler;
	public PhysicalProcessServiceImpl_Test(){
		findRelationship = new FindRelationship();
		preparePersistPhysicalRecordService=new PreparePersistPhysicalRecordServiceImpl();
		initPreparepersistAfterChainHandler = new InitPreparepersistAfterChainHandler();
	}
	/**
	 * 根据source对象创建物理对象
	 * @param sourceRecordList
	 * @return
	 */
	public List<PhysicalRecord> createPhysicalRecord(List<SourceRecord> sourceRecordList){
		List<PhysicalRecord> resultList = new ArrayList<PhysicalRecord>();
		if(sourceRecordList==null||sourceRecordList.isEmpty()){
			return resultList;
		}
		for(SourceRecord sourceRecord:sourceRecordList){
			resultList.addAll(this.createPhysicalRecord(sourceRecord));
		}
		return resultList;
	}
	/**
	 * 根据source对象创建物理对象
	 * @param sourceRecord
	 */
	public List<PhysicalRecord> createPhysicalRecord(SourceRecord sourceRecord){
		List<PhysicalRecord> resultList = new ArrayList<PhysicalRecord>();
		if(sourceRecord==null){
			return resultList;
		}
		if(sourceRecord.isExpire()||sourceRecord.isStop()){
			return resultList;
		}
		/**
		 * 找关系生成物理对象
		 */
		List<PhysicalRecord> physicalRecordList = findRelationship.findRelations(sourceRecord);
		if(physicalRecordList==null||physicalRecordList.isEmpty()){
			return resultList;
		}
		/**
    	 * 执行找关系后的特殊处理
    	 * 预留未实现
    	 */
    	this.executeFindRelationAfter(null, null);
    	/**
    	 * 物理数据赋值
    	 * 操作类型赋值
    	 */
    	for(PhysicalRecord physicalRecord:physicalRecordList){
    		preparePersistPhysicalRecordService.preparePersistPhysicalRecord(physicalRecord);
    	}
    	/**
    	 * 数据赋值后特殊处理
    	 */
    	this.executePreparePersistAfter(physicalRecordList);
    	resultList.addAll(physicalRecordList);
    	return resultList;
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
     * 物理对象创建后执行相关操作
     * @param physicalRecordList
     */
    protected void executePreparePersistAfter(List<PhysicalRecord> physicalRecordList){
    	Map<String,Object> context = new HashMap<>();
    	Map<String,Object> result = new HashMap<>();
        context.put("physicalRecordResultList",physicalRecordList);
    	initPreparepersistAfterChainHandler.execute(context,result);
    }
}
