package com.fulan.dwd.service.impl;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.constants.DwdConstants;
import com.fulan.dwd.handler.service.SpecialHandler;
import com.fulan.dwd.handler.service.SpecialHandlerFactory;
import com.fulan.dwd.json.model.Column;
import com.fulan.dwd.json.model.CombinationMap;
import com.fulan.dwd.json.model.Parameter;
import com.fulan.dwd.json.model.SourcePrimaryTable;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.parameter.service.impl.ParameterBaseOperTypeServiceImpl;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.enumeration.MessageOperType;
import com.fulan.ods.model.PersistSourceRecord;

/**
 * 构造待保存的物理对象的抽象类
 * @author Administrator
 *
 */
public abstract class AbstractPreparePersistPhysicalRecordService {
	/**
     * 设置主要字段属性
     *
     * @param persistPhysicalRecord
     * @param sourceRecord
     * @param physicalRecord
     * @param sourceAlias
     */
    protected void setMainColumns(PersistPhysicalRecord persistPhysicalRecord, PersistSourceRecord sourceRecord, PhysicalRecord physicalRecord, String sourceAlias) {
    	TargetTableInfo targetTableInfo = physicalRecord.getPhysicTableConfig();
    	persistPhysicalRecord.setTableName(physicalRecord.getTableName());
    	persistPhysicalRecord.setRowkey(physicalRecord.getRowkey());
//        persistPhysicalRecord.setSourceTableName(sourceRecord.getTableName());
//        persistPhysicalRecord.setSourceAlia(sourceAlias);
//        persistPhysicalRecord.setPhysicalRecord(physicalRecord);
//        persistPhysicalRecord.setSourceSystemCode(sourceRecord.getSourceSystem());
    	
    	/**
         * 判断当前表是否为主表
         */
        Map<String, SourcePrimaryTable> innerSourcePrimaryTable = targetTableInfo.getInnerSourcePrimaryTableMap();
        boolean isInner = isInner(physicalRecord,sourceAlias);
        
//        if (innerSourcePrimaryTable.containsKey(sourceAlias)) {
//            isInner = true;
//        }
        /**
         * 常量字段赋值 
         * 获取常量字段, 并为所有从表赋值
         * 1."$${xxx}"
         * 2."xxx" 非 ${ 开头的源数据
         */
		Map<String, String> dstColValues = physicalRecord.getBusinessColumnMap();
        Map<String, String> colValsMap = persistPhysicalRecord.getColumnMap();
        List<Column> allColumn = targetTableInfo.getColumnList();
        for (Column column:allColumn) {
        	String srcCol = column.getSrcColumnName();
        	String dstCol = column.getDstColumnName();
        	/**
        	 * 提取常量
        	 */
        	if (!srcCol.startsWith("${")) {
        		
        		if (!colValsMap.keySet().contains(dstCol)) {
        			colValsMap.put(dstCol,dstColValues.get(dstCol));
        		}
        		continue;
        	}
        	/**
        	 * 提取组合字段的值
        	 */
        	if(srcCol.startsWith("${")&&!srcCol.contains(".")){
        		Map<String, String> combinMap=physicalRecord.getCombinValueMap();
        		colValsMap.put(dstCol,combinMap.get(srcCol.substring(2,srcCol.length()-1)));
        	}
        }
        /**
         * 提取当前表对应的物理字段
         */
        Set<String> targetCloumns = targetTableInfo.getSourceAliasRelyTargetColumns(sourceAlias);
        if (targetCloumns == null || targetCloumns.isEmpty()) {
        	return;
        }
        for (String colName : targetCloumns) {
        	if (isInner) {
        		persistPhysicalRecord.addCol(colName, physicalRecord.getColumnValue(colName));
        	}
        	else{
        		String oper_type = sourceRecord.getColVal(JsonParsingConstants.OPERATION_TYPE);
        		if(oper_type.equals("D")){
        			persistPhysicalRecord.addCol(colName, "");
        		}
        		else{
        			persistPhysicalRecord.addCol(colName, physicalRecord.getColumnValue(colName));
        		}
        	}
        }
    }
    /**
     * 组合字段的再计算
     * 如果是d操作重新计算组合字段
     * @param physicalRecord
     */
    protected void setCombinColumns(PhysicalRecord physicalRecord){
    	TargetTableInfo physicTableConfig = physicalRecord.getPhysicTableConfig();
    	Map<String, String> combinValueMap = physicalRecord.getCombinValueMap();
    	//获取所有的待计算列
        List<CombinationMap> combinationMapList = physicTableConfig.getCombinationMap();
        for (CombinationMap combin : combinationMapList) {
        	//执行计算
        	String combinValue="";
        	SpecialHandler handler = SpecialHandlerFactory.getSpecialHandler(combin.getSpecialHandle().getHandleName());
        	if (handler != null) {
        		/**
        		 * 这里使用不一样的 ParameterService
        		 */
        		handler.setParameterService(new ParameterBaseOperTypeServiceImpl());
        		combinValue=handler.execute(physicalRecord, combin.getSpecialHandle().getParameters());
            }
            combinValueMap.put(combin.getAlias(), combinValue);
        }
    }
    /**
     * 设置SCN对应的值
     * @param persistPhysicalRecord 物理表待保存的数据
     * @param sourceRecord 对应的source数据
     * @param sourceAlias source的别名
     */
    protected void setScnSkColumns(PersistPhysicalRecord persistPhysicalRecord, PersistSourceRecord sourceRecord, String sourceAlias,PhysicalRecord physicalRecord) {
    	/**
    	 * scn_
    	 */
    	String scnName = persistPhysicalRecord.getScnNameByTableName(sourceRecord.getSourceSystem(), sourceRecord.getTableName(), sourceAlias);
    	String scnValue = sourceRecord.getScn();
    	persistPhysicalRecord.getScnLockMap().put(scnName,scnValue);
    	persistPhysicalRecord.getScnLockMap().put(physicalRecord.getTargetScnName(),physicalRecord.getTargetScnValue());
    	
    	/**
    	 * 设置SOURCE数据的操作类型原值，与SOURCE操作类型保持一致
    	 * ori_opertype_tab_
    	 */
    	String oriOperTypeName=persistPhysicalRecord.getOriOperTypeNameByTableName(sourceRecord.getSourceSystem(), sourceRecord.getTableName(), sourceAlias);
    	String sourceOperType=sourceRecord.getColVal(Constants.OP_TYPE_DSG);
    	persistPhysicalRecord.getScnLockMap().put(oriOperTypeName,sourceOperType);
    	/**
    	 * 设置保存在物理对象中存储的操作类型值 opertype_tab_
    	 * 1、如果SOURCE为D 但是SOURC为whereIsLeft 设置操作类型为0,(如果source属于whereIsLeft，并且为D，当作没有关联上处理，所以设置为U)
    	 * 2、如果SOURCE为U 但是SOURCE为whereIsLeft 并且没有满足where条件，设置操作类型为1(如果source属于whereIsLeft，并且为U，并且不满足WHERE条件，那么当作主表处理，认为为D操作)
    	 */
    	String operTypeName = persistPhysicalRecord.getOperTypeNameByTableName(sourceRecord.getSourceSystem(), sourceRecord.getTableName(), sourceAlias);
    	String operType="0";
    	if(sourceOperType!=null&&sourceOperType.equals("D")){
    		boolean aliasWhereResult=physicalRecord.getPhysicTableConfig().whereAndLeft(sourceAlias);
    		if(aliasWhereResult==true){
    			/**
    			 * 属于whereIsLeft，并且为D，当作没有关联上处理，所以设置为U
    			 */
    			operType="0";
    		}
    		else{
    			operType="1";
    		}
    		
    	}
    	if(sourceOperType!=null&&(sourceOperType.equals("U") || sourceOperType.equals("I"))){
    		/**
    		 * 如果源数据是U 再判断是否满足物理数据的WHERE条件，如果不满足这里设置为D
    		 * 关键备注 参考physicalRecord.addSourceAliasWhereResult注释
    		 * 1、如果是whereIsTrue,并且不满足where条件，执行D操作
    		 */
    		boolean isWhereAndLeft=physicalRecord.getPhysicTableConfig().whereAndLeft(sourceAlias);
    		if(isWhereAndLeft==true){
    			/**
    			 * 判断是否为whereIsLeft的表
    			 */
    			boolean aliasWhereResult=physicalRecord.getSourceAliasWhereResult(sourceAlias);
    			if(aliasWhereResult==false){
    				operType="1";
    			}
    			else{
    				operType="0";
    			}
    		}
    		else{
    			boolean isInner = isInner(physicalRecord, sourceAlias);
    			if(isInner){
    				/**
    				 * 判断是否主表
    				 */
    				boolean aliasWhereResult=physicalRecord.getSourceAliasWhereResult(sourceAlias);
    				if(aliasWhereResult==false){
    					/**
    					 * 主表并且where没有满足条件
    					 */
    					operType="1";
    				}
    				else{
    					operType="0";
    				}
    			}
    			else{
    				operType="0";
    			}
    		}
    	}
    	
    	persistPhysicalRecord.getScnLockMap().put(operTypeName,operType);
    	
    	String scnAndOperationTypeName=persistPhysicalRecord.getScnAndOperTypeNameByTableName(sourceRecord.getSourceSystem(), sourceRecord.getTableName(), sourceAlias);
    	String scnAndOperationTypeValue=scnValue+"_"+operType;
    	
    	persistPhysicalRecord.getScnLockMap().put(scnAndOperationTypeName,scnAndOperationTypeValue);
    	/**
    	 * 保存入库需要的检查的scn
    	 */
    	persistPhysicalRecord.setCheckScnName(scnName);
        persistPhysicalRecord.setCheckScnVlaue(scnValue);
        persistPhysicalRecord.setCheckSourceRecord(sourceRecord);
        persistPhysicalRecord.setCheckOperationTypeName(operTypeName);
        persistPhysicalRecord.setCheckOperationTypeValue(operType);
        persistPhysicalRecord.setCheckScn_OperationTypeName(scnAndOperationTypeName);
        persistPhysicalRecord.setCheckScn_OperationTypeValue(scnAndOperationTypeValue);
        
        
    	/**
    	 * sk_
    	 */
    	String keyName = persistPhysicalRecord.getSourceRowkeyNameByTableName(sourceRecord.getSourceSystem(), sourceRecord.getTableName(), sourceAlias);
    	persistPhysicalRecord.getSkColValsMap().put(keyName,sourceRecord.getRowkey());
    }
    /**
     * 给技术字段赋值
     * @param persistPhysicalRecord
     * @param sourceRecord
     * @param physicalRecord
     */
    protected void setTechColumns(PersistPhysicalRecord persistPhysicalRecord, PersistSourceRecord sourceRecord, PhysicalRecord physicalRecord) {
    	PersistPhysicalRecord indbPhysicalRecord=physicalRecord.getPersistPhyRecordInHbase();
    	Map<String, String> techColValsMap = persistPhysicalRecord.getTechColValsMap();
    	
    	/**
    	 * 创建时间和修改时间设置默认值
    	 */
    	techColValsMap.put(Constants.SRC_SYS, sourceRecord.getSourceSystem());
    	techColValsMap.put(Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
    	
    	techColValsMap.put(Constants.UPD_SYS, sourceRecord.getSourceSystem());
        techColValsMap.put(Constants.ETL_UPD_TM, DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
        
        /**
         * 如果在库数据存在
         * 使用在库数据赋值创建时间和创建系统
         */
        if(indbPhysicalRecord!=null){
        	if(!StringUtil.isEmpty(indbPhysicalRecord.getColumnValue(Constants.SRC_SYS))){
        		techColValsMap.put(Constants.SRC_SYS, indbPhysicalRecord.getColumnValue(Constants.SRC_SYS));
        	}
        	if(!StringUtil.isEmpty(indbPhysicalRecord.getColumnValue(Constants.ETL_CRT_TM))){
            	techColValsMap.put(Constants.ETL_CRT_TM, indbPhysicalRecord.getColumnValue(Constants.ETL_CRT_TM));
        	}
        }
        /**
         * 大地要求的技术字段
         */
        techColValsMap.put(Constants.ETL_STAT_CD, "");
        techColValsMap.put(Constants.ETL_JOB, "");
        techColValsMap.put(Constants.ETL_SRC, "");
    }
    
    /**
     * 由于当前分来源表进行保存，本方法主要用来标记触发此次更新的数据是从什么表，什么系统的数据触发的，对应的数据是opts是什么时间
     * @param persistPhysicalRecord 待保存的物理对象
     * @param sourceRecord          请求的sourceRecord
     * @param physicalRecord        原始的内存的物理对象
     * @param sourceAlias           表示请求数据在JSON中的别名
     */
    protected void setRequestTechColumns(PersistPhysicalRecord persistPhysicalRecord, PersistSourceRecord sourceRecord, PhysicalRecord physicalRecord, String sourceAlias) {
        //persistPhysicalRecord.getColValsMap().put(PersistPhysicalRecord.TECH_COL_REQUEST_SYS,physicalRecord.getSourceSystem()); 节省空间不存储
        persistPhysicalRecord.getTechColValsMap().put(DwdConstants.TECH_COL_REQUEST_TB, sourceAlias);
        persistPhysicalRecord.getTechColValsMap().put(DwdConstants.TECH_COL_REQUEST_TM, sourceRecord.getColVal(Constants.OP_TS_DSG));
        persistPhysicalRecord.getTechColValsMap().put(DwdConstants.TECH_COL_REQUEST_OPTS, sourceRecord.getColVal(Constants.OP_TS_DSG));
        persistPhysicalRecord.getTechColValsMap().put(DwdConstants.TECH_COL_REQUEST_LOADERTIME, sourceRecord.getColVal(Constants.LOADERTIME));
    }
    /**
     * 设置数据的targetScn，用于行级锁
     * @param physicalRecord
     */
    protected void setTargetScn(PhysicalRecord physicalRecord){
    	String[] targetScn_json = physicalRecord.getPhysicTableConfig().getTargetScn();
    	if(targetScn_json==null||targetScn_json.length<=0){
    		physicalRecord.setTargetScnName("");
        	physicalRecord.setTargetScnValue("");
        	//PrintLogUtil_V2.println_monitor("DWD", "setTargetScn-1", physicalRecord.getTableName()+":"+physicalRecord.getRowkey()+" :targetScn="+physicalRecord.getTargetScnName()+" :targetScnValue="+physicalRecord.getTargetScnValue());
    		return;
    	}
    	StringBuffer targetScn =  new StringBuffer("");
    	for (String scnTableName : targetScn_json) {
    		PersistSourceRecord sourceRecord = physicalRecord.getPersistSourceRecord(scnTableName);
    		String scn="!!!!!!!!!!!!!!!!!!!!!!!!!!!!";
    		if(sourceRecord!=null&&!StringUtil.isEmpty(sourceRecord.getScn())){
    			scn=sourceRecord.getScn();
    		}
    		targetScn.append(scn);
    		targetScn.append("|");
    	}
    	String targetScnName=Constants.TARGET_SCN+"_"+physicalRecord.getPhysicTableConfig().getTargetTableName().toLowerCase()+"_"+physicalRecord.getPhysicTableConfig().getOrder().toString();
    	physicalRecord.setTargetScnName(targetScnName);
    	physicalRecord.setTargetScnValue(targetScn.toString());
    	//PrintLogUtil_V2.println_monitor("DWD", "setTargetScn-2", physicalRecord.getTableName()+":"+physicalRecord.getRowkey()+" :targetScn="+physicalRecord.getTargetScnName()+" :targetScnValue="+physicalRecord.getTargetScnValue());

    }
    
    /**
     * 设置操作类型
     * 1.描述：为不包含优先级的physicalRecord操作类型赋值
     * 2.规则： 主表+失效=D 主表+非失效= U  非主表+失效=U  非主表+非失效=U
     * @param physicalRecord   服务当前处理的physicalRecord
     * @return void
     */
    protected void setPhysicalOperType(PhysicalRecord physicalRecord) {
    	
        Map<String, PersistSourceRecord> persistSourceRecordMap = physicalRecord.getDatas();
        Map<String, PersistPhysicalRecord> persistPhysicalRecordMap = physicalRecord.getPersistPhysicalRecordMap();
        for (String sourceAlia : persistPhysicalRecordMap.keySet()) {
            PersistPhysicalRecord persistPhysicalRecord = persistPhysicalRecordMap.get(sourceAlia);
            PersistSourceRecord persistSourceRecord = persistSourceRecordMap.get(sourceAlia);
            String isPersistSourDeleted=persistSourceRecord.getColVal(JsonParsingConstants.OPERATION_TYPE);
            boolean isInner = isInner(physicalRecord, sourceAlia);
            if(isInner){
            	if(!StringUtil.isEmpty(isPersistSourDeleted)&&isPersistSourDeleted.equals("D")){
            		 physicalRecord.getExpStatusPersistPhysicalRecords().add(persistPhysicalRecord);
            	}
            	else{
            		physicalRecord.getEffStatusPersistPhysicalRecords().add(persistPhysicalRecord);
            	}
            }
            else{
            	/**
            	 * yhp 2020-10-26
            	 * 如果是left表，但是作为where条件，等同于主表处理
            	 */
            	boolean isWhere=this.isWhere(physicalRecord, sourceAlia);
            	if(!StringUtil.isEmpty(isPersistSourDeleted)&&isPersistSourDeleted.equals("D")&&isWhere==true){
           		 	physicalRecord.getExpStatusPersistPhysicalRecords().add(persistPhysicalRecord);
            	}
            	else{
            		boolean whereIsFail=physicalRecord.whereIsFail(sourceAlia);
            		if(whereIsFail==true){
            			physicalRecord.getExpStatusPersistPhysicalRecords().add(persistPhysicalRecord);
            		}
            		else{
            			physicalRecord.getEffStatusPersistPhysicalRecords().add(persistPhysicalRecord);
            		}
            	
            	}
            }
        }
        if (physicalRecord.getExpStatusPersistPhysicalRecords().size()==0) {
            physicalRecord.setOperateType(MessageOperType.UPDATE);
        }
        if (physicalRecord.getExpStatusPersistPhysicalRecords().size()>0) {
            physicalRecord.setOperateType(MessageOperType.DELETE);
        }
    }
    
    /**
     * 判断persistSourceRecord是否为主表
     * @param physicalRecord  服务当前处理的physicalRecord
     * @param sourceAlia  source表别名 = 物理表配置中source表名对应的表名
     * @return true-->该sourceAlia对应的表为主表
     *  false-->该sourceAlia对应的表不是主表
     */
    private boolean isInner(PhysicalRecord physicalRecord,String sourceAlia){
        boolean isInner=false;
        Map<String, SourcePrimaryTable> innerSourcePrimaryTable=physicalRecord.getPhysicTableConfig().getInnerSourcePrimaryTableMap();
        if(innerSourcePrimaryTable.containsKey(sourceAlia)){
        	SourcePrimaryTable sourceTableInfo=innerSourcePrimaryTable.get(sourceAlia);
        	if(sourceTableInfo.getJoinType().toString().toUpperCase().equals("INNER")){
        		isInner=true;
        	}
            
        }
        return isInner;
    }
    
    private boolean isWhere(PhysicalRecord physicalRecord,String sourceAlia){
    	boolean isWhere=false;
    	isWhere=physicalRecord.getPhysicTableConfig().isWhere(sourceAlia);
    	return isWhere;
    }
}
