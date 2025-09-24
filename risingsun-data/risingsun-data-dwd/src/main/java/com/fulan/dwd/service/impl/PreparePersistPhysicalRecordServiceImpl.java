package com.fulan.dwd.service.impl;

import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.service.PreparePersistPhysicalRecordService;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;

import java.util.HashMap;
/**
 * 正常的进行物理表赋值操作，不涉及优先级覆盖
 * @author Administrator
 *
 */
public class PreparePersistPhysicalRecordServiceImpl extends AbstractPreparePersistPhysicalRecordService implements PreparePersistPhysicalRecordService{
	/**
	 * 准备待保存的物理对象
	 * 1、设置每个物理对象的待保存的值，设置SCN号
	 * 2、生成整行数据，根据关联数据生成分行数据
	 * 3、设定对象的操作类型
	 * @param physicalRecordList
	 */
	@Override
	public void preparePersistPhysicalRecord(List<PhysicalRecord> physicalRecordList){
		if(physicalRecordList==null||physicalRecordList.isEmpty()){
			return;
		}
		physicalRecordList.forEach(physicalRecord->{
			preparePersistPhysicalRecord(physicalRecord);
		});
	}
	@Override
	public void preparePersistPhysicalRecord(PhysicalRecord physicalRecord) {
		if(physicalRecord.isExpire()||physicalRecord.isStop()){
    		return;
    	}
		try
		{
			/**
			 * 根据每个管理对象创建一个待保存的物理对象
			 */
			this.separatelyPreparePhysicalRecord(physicalRecord);
			/**
			 * 创建一个全字段的保存的对象
			 */
			this.prepareFullFieldPersistPhysicalRecord(physicalRecord);
			/**
			 * 设置物理对象的操作类型
			 */
			this.setPhysicalOperType(physicalRecord);
		}
		catch(Exception ex){
			SourceRecord sourceRecord = physicalRecord.getRequestSourceRecord();
    		OriginalMessage oriMessage = sourceRecord.getOriMessage();

    		String[] arr=new String[] {
    				physicalRecord.getTableName(),
    				physicalRecord.getRowkey(),
    				sourceRecord.getTableName(),
    				sourceRecord.getRowkey(),
    				sourceRecord.getScn()
    		};
    		PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "preparePersistPhysicalRecord", "PHYSICAL-ERROR-1027", arr, ex, "");
		}
		
	}
	/**
	 * 根据关联出的sourceRecord分别构建待保存的物理对象
	 * @param physicalRecord
	 */
	protected void separatelyPreparePhysicalRecord(PhysicalRecord physicalRecord){
		if (physicalRecord.isExpire()) {
            return;
        }
		if (physicalRecord.isStop()) {
            return;
        }
		Map<String, PersistSourceRecord> sourceMap = physicalRecord.getDatas();
		if (sourceMap == null || sourceMap.isEmpty()) {
            return;
        }
		/**
		 * 计算组合字段的值
		 */
		this.setCombinColumns(physicalRecord);
		/**
		 * 设置targetScn
		 */
		this.setTargetScn(physicalRecord);
		//PrintLogUtil_V2.println_monitor("DWD", "setTargetScn", physicalRecord.getTableName()+":"+physicalRecord.getRowkey()+" :targetScn="+physicalRecord.getTargetScnName()+" :targetScnValue="+physicalRecord.getTargetScnValue());
		/**
		 * 创建每个字段的值
		 */
		Set<String> sourceAliasSet = sourceMap.keySet();
		Map<String, PersistPhysicalRecord> persistPhysicalMap = physicalRecord.getPersistPhysicalRecordMap();
		for (String sourceAlias : sourceAliasSet) {
			/***
             * 获取源表需要向那些物理表写入数据
             * 对应的组合字段怎么处理e
             */
            PersistSourceRecord sourceRecord = physicalRecord.getPersistSourceRecord(sourceAlias);
            if (sourceRecord == null) {
                continue;
            }
            PersistPhysicalRecord persistPhysicalRecord = new PersistPhysicalRecord();
            persistPhysicalRecord.setSourceRecord(sourceRecord);
            persistPhysicalRecord.setRequestSourceRecord(physicalRecord.getRequestSourceRecord());
            /**
             * 字段赋值
             * 每个对象都包含常量和组合字段
             */
            this.setMainColumns(persistPhysicalRecord, sourceRecord, physicalRecord, sourceAlias);
            /**
             * scn字段赋值
             */
            this.setScnSkColumns(persistPhysicalRecord, sourceRecord, sourceAlias,physicalRecord);
            /**
             * 技术字段赋值
             */
            this.setTechColumns(persistPhysicalRecord, sourceRecord, physicalRecord);
           
            if(sourceAlias.equals(physicalRecord.getRequestSourceAlias())){
            	/**
                 * 设置请求数据的技术字段
                 */
                this.setRequestTechColumns(persistPhysicalRecord, sourceRecord, physicalRecord, sourceAlias);
            }
            persistPhysicalMap.put(sourceAlias, persistPhysicalRecord);
		}
	}
	/**
	 * 创建全字段的对象
	 * @param physicalRecord
	 */
	protected void prepareFullFieldPersistPhysicalRecord(PhysicalRecord physicalRecord){
		if (physicalRecord.isExpire()) {
			return;
	    }
	    Map<String, PersistSourceRecord> sourceMap = physicalRecord.getDatas();
	    if (sourceMap == null || sourceMap.isEmpty()) {
	        return;
	    }
	    Map<String, PersistPhysicalRecord> persistPhysicalMap = physicalRecord.getPersistPhysicalRecordMap();
	    if(persistPhysicalMap==null||persistPhysicalMap.isEmpty()){
	    	return;
	    }
	    /**
         * 创建全字段的persistPhysicalRecord 并且给属性赋值
         */
        PersistPhysicalRecord persistPhysicalRecord = new PersistPhysicalRecord();
        persistPhysicalRecord.setTableName(physicalRecord.getTableName());
    	persistPhysicalRecord.setRowkey(physicalRecord.getRowkey());
    	persistPhysicalRecord.setCheckScnName(physicalRecord.getTargetScnName());
    	persistPhysicalRecord.setCheckScnVlaue(physicalRecord.getTargetScnValue());
    	/**
    	 * 创建全字段的对象
    	 */
    	for(String key:persistPhysicalMap.keySet()){
    		PersistPhysicalRecord everyPhysical=persistPhysicalMap.get(key);
    		Map<String,String> columnMap=everyPhysical.getColumnMap();
    		Map<String,String> scnLockMap=everyPhysical.getScnLockMap();
    		Map<String, String> skColValsMap=everyPhysical.getSkColValsMap();
    		Map<String, String> techColValsMap=everyPhysical.getTechColValsMap();
    		persistPhysicalRecord.getColumnMap().putAll(columnMap);
    		persistPhysicalRecord.getScnLockMap().putAll(scnLockMap);
    		persistPhysicalRecord.getSkColValsMap().putAll(skColValsMap);
    		persistPhysicalRecord.getTechColValsMap().putAll(techColValsMap);
    	}
    	persistPhysicalRecord.getColumnMap().putAll(physicalRecord.getCombinValueMap());
    	physicalRecord.setPersistPhysicalRecord(persistPhysicalRecord);
	}
}
