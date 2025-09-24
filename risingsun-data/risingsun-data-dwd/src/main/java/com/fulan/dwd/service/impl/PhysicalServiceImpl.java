package com.fulan.dwd.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.JudmentPiLiangScnUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.dao.IPhysicalDao;
import com.fulan.dwd.dao.impl.PhysicalHBaseDaoImpl_V2;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.json.model.SourcePrimaryTable;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.AbstractPhysicalService;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.enumeration.MessageOperType;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import org.apache.commons.lang.StringUtils;
import org.apache.hadoop.hbase.CompareOperator;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;


/**
 * wz
 */
public class PhysicalServiceImpl extends AbstractPhysicalService implements IPhysicalService {

	IPhysicalDao physicalDao;
	ISourceFallbackService sourceFallbackService;
    public PhysicalServiceImpl() {
    	//physicalDao = new PhysicalHbaseDaoImpl();
    	physicalDao = new PhysicalHBaseDaoImpl_V2();
    	sourceFallbackService=new SourceFallbackServiceImpl();
    }
    /**
     * 查询在库的数据
     * @param tableName 表名
     * @param rowkey 主键
     * @return
     */
    @Override
    public PersistPhysicalRecord queryPhysical(String tableName,String rowkey){
    	String hbaseTableName=PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName);
    	Map<String,String> map=physicalDao.getRowMap(hbaseTableName, rowkey);
    	if(map==null||map.isEmpty()){
    		return null;
    	}
    	PersistPhysicalRecord result=new PersistPhysicalRecord(rowkey,tableName,map);
    	return result;
    }
    /**
     * 物理数据保存，分成如下步骤保存
     * 1、单个保存每个来源表的数据，在保存前判断对应源数据的SCN是否变化，数据状态是否发生变化，如果没有百脑汇根据SCN进行物理数据的保存
     * 2、保存整个物理数据的操作类型，根据每个主表的操作类型来设定数据的操作类型， 有一个主表的操作类型为D 那么整条数据未D
     * @param physicalRecord
     * @return
     */
	@Override
    public SavePhysicalRecordVO savePhysical(PhysicalRecord physicalRecord){
    	SavePhysicalRecordVO recordVo=new SavePhysicalRecordVO();
    	recordVo.setReqeustRecord(physicalRecord);
    	PersistPhysicalRecord indbPhsical=queryPhysical(physicalRecord.getTableName(), physicalRecord.getRowkey());
    	recordVo.setSaveBeforeIndbRecord(indbPhsical);
    	recordVo.setSaveResult(true);
    	/**
    	 * 本方法采用逐个关联对象进行分别保存的方式
    	 * 在保存前再次判断SOURCE数据的数据状态是否已经发生变化，如果发生变化执行异常重投,物理对象设置为stop不执行汇总操作
    	 * 汇总操作都是在物理对象保存成功的场景下触发
    	 */
    	Map<String, PersistPhysicalRecord> persistPhysicalMap = physicalRecord.getPersistPhysicalRecordMap();
    	if(persistPhysicalMap==null||persistPhysicalMap.isEmpty()){
    		PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "savePhysical", "PHYSICAL-ERROR-1032", null,null, "");
    		recordVo.setSaveResult(false);
    		return recordVo;
    	}
    	/**
    	 * 循环保存每个来源表对应的物理数据
    	 */
    	Set<String> keys=persistPhysicalMap.keySet();
    	for(String key:keys){
//    		if(physicalRecord.isStop()){
//    			break;
//    		}
    		PersistPhysicalRecord saveRecord=persistPhysicalMap.get(key);
    		/**
    		 * 保存物理数据
    		 */
    		savePhysical_singleAssociated(physicalRecord,saveRecord);
    	}
		/**
		 * 所有字段保存成功后校验组合字段相关源表数据的版本有无发生变化,若发生变化进行
		 */

		/**
         * 修改数据状态
         * 提取主表的信息
         */
    	this.updatePhysicalOperationType(physicalRecord);
    	if(physicalRecord.isStop()||physicalRecord.isContinueError()){
    		recordVo.setSaveResult(false);
    		return recordVo;
    	}
		/**
		 * 比较数据的在分别保存过程结束后,对应的数据版本是否被另外的线程修改
		 */
		checkWholeDataEdition(recordVo);
    	return recordVo;
    }
    
    /**
     * 修改物理表数据的状态
     * 状态的修改 先读取在库物理数据对应主表的状态，有一个为1（表示D），那么物理数据状态为D
     * 根据ETL_UPD_TM来执行数据状态的修改，如果修改失败 设置continue 表示运行物理数据继续向下流转,如继续执行汇总操作
     * 物理表的状态设置 当前流程弱化此字段的重要性
     * @param physicalRecord
     * @return
     */
    public boolean updatePhysicalOperationType(PhysicalRecord physicalRecord){
    	try
    	{
    		String operType=this.getPhysicalOperationType(physicalRecord);
    		if(physicalRecord.isStop()||StringUtil.isEmpty(operType)){
    			return false;
    		}
    		Map<String,String> map=new HashMap<String,String>();
    		map.put(Constants.OP_TYPE_DSG, operType);
    		String etlUpdTime=physicalRecord.getColumnValue(Constants.ETL_UPD_TM);
    		boolean flag=physicalDao.checkAndUpdate(physicalRecord.getHBaseTableName(), physicalRecord.getRowkey(), map, Constants.ETL_UPD_TM, etlUpdTime, CompareOperator.GREATER_OR_EQUAL);
    		if(flag==false){
    			PhysicalErrorUtil.setPhysicalErrorCode_continue(physicalRecord, "updatePhysicalOperationType-1", "PHYSICAL-ERROR-1039", null, null, "");
    		}
    		return flag;
    	}
    	catch(Exception ex){
    		PhysicalErrorUtil.setPhysicalErrorCode_continue(physicalRecord, "updatePhysicalOperationType-2", "PHYSICAL-ERROR-1039", null, ex, "");
    		return false;
    	}
    }
    /**
     * 获取数据的操作类型
     * 本方法根据所有的主表的操作类型来判断物理数据的操作类型，有一个主表的操作类型为1 即表示删除
     * 同时 提取数据的最新的Constants.ETL_UPD_TM 值 赋值给 physicalRecord 用于后续的数据修改
     * @param physicalRecord
     * @return
     */
    @Override
    public String getPhysicalOperationType(PhysicalRecord physicalRecord){
    	try
    	{
    		Map<String,Map<String,String>> innerMap=this.getInnerOperTypeColName(physicalRecord);
    		if(innerMap==null||innerMap.isEmpty()){
    			PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "getPhysicalOperationType-1", "PHYSICAL-ERROR-1038", null, null, "innerOperTypeColNames is null");
    			PrintLogUtil_V2.println_monitor("DWD", "getPhysicalOperationType_1", physicalRecord.getTableInfo_brief()+" :innerMap is Null");
        		return null;
    		}
    		/**
    		 * 查询在库的数据状态
    		 */
    		Map<String,String> inner=innerMap.get("inner");
    		Map<String,String> whereIsLeft=innerMap.get("whereIsLeft");
    		Set<String> innerOperTypeColNames=new HashSet<String>();
    		innerOperTypeColNames.addAll(inner.keySet());
    		innerOperTypeColNames.addAll(whereIsLeft.keySet());
    		innerOperTypeColNames.add(Constants.ETL_UPD_TM);
    		
    		String[] colNames = new String[innerOperTypeColNames.size()];
        	innerOperTypeColNames.toArray(colNames);
        	
        	Map<String,String> map=physicalDao.getColumnValue(physicalRecord.getHBaseTableName(), physicalRecord.getRowkey(), colNames);
        	if(map==null||map.isEmpty()){
        		PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "getPhysicalOperationType", "PHYSICAL-ERROR-1038", null, null, "indbMap is null");
        		PrintLogUtil_V2.println_monitor("DWD", "getPhysicalOperationType_3", physicalRecord.getTableInfo_brief()+" :indbMap is Null");
        		return null;
        	}
        	
        	long sign=0;
        	
        	for(String colName:map.keySet()){
        		if(colName.startsWith(Constants.OPERTYPE_LOCK_PRI)){
        			PrintLogUtil_V2.println_monitor("DWD", "getPhysicalOperationType_4", physicalRecord.getTableInfo_brief()+" :colName="+colName+" :colValue="+map.get(colName));
        			long value=Long.valueOf(map.get(colName));
        			String oriOperType=map.get("ori_"+colName);
        			boolean whereIsLeftSign=whereIsLeft.containsKey(colName);
        			if(whereIsLeftSign&&!StringUtil.isEmpty(oriOperType)&&oriOperType.equals("D")){
        				value=0;
        			}
        			sign=sign+value;
        			/**
        			 * 如果 操作类型为1 并且是原始类型为D 并且是whereIsLeft的数据，那么作为0进行累加
        			 */
        		}
        		if(colName.equals(Constants.ETL_UPD_TM)){
        			physicalRecord.getTechnicalColumnMap().put(Constants.ETL_UPD_TM, map.get(colName));
        			PrintLogUtil_V2.println_monitor("DWD", "getPhysicalOperationType_5", physicalRecord.getTableInfo_brief()+" :ETL_UPD_TM="+map.get(colName));
        		}
        	}
        	
        	
    		//-------------------------
        	PrintLogUtil_V2.println_monitor("DWD", "getPhysicalOperationType_6", physicalRecord.getTableInfo_brief()+" :sign="+sign);
        	if(sign>0){
        		physicalRecord.setOperateType(MessageOperType.DELETE);
        		return "D";
        	}
        	else{
        		physicalRecord.setOperateType(MessageOperType.UPDATE);
        		return "U";
        	}
    	}
    	catch(Exception ex){
    		PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "getPhysicalOperationType", "PHYSICAL-ERROR-1038", null, ex, "throw exception");
    		return null;
    	}
    }
   
    /**
     * 查询物理表中 主表的ori_opertype_tab_clmbusi_prpduser_prpduser字段名
     * @param physicalRecord
     * @return
     */
    private Map<String,List<String>> getInnerOriOperTypeColName(PhysicalRecord physicalRecord){
    	Map<String,List<String>> innerMap=new HashMap<String,List<String>>();
    	List<String> resultList=new ArrayList<String>();
        Map<String, SourcePrimaryTable> innerSourcePrimaryTable=physicalRecord.getPhysicTableConfig().getInnerSourcePrimaryTableMap();
        Set<String> keys=innerSourcePrimaryTable.keySet();
        StringBuffer innerSB=new StringBuffer("");
        for(String key:keys){
        	SourcePrimaryTable sourceTableInfo=innerSourcePrimaryTable.get(key);
        	if(sourceTableInfo.getJoinType().toString().toUpperCase().equals("INNER")){
        		String sourceSystem=sourceTableInfo.getPrimaryTableSystem();
        		String srcTableName=sourceTableInfo.getSimplePrimaryTableName();
        		String alias=sourceTableInfo.getAlias();
        		String operTypeColName=physicalRecord.getOriOperTypeNameByTableName(sourceSystem, srcTableName, alias);
        		resultList.add(operTypeColName);
        		innerSB.append(operTypeColName);
        		innerSB.append(",");
        	}
        }
        innerMap.put("inner", resultList);
        /**
         * 提取where中包含left的
         * 如果对应的left数据被关联上等同于inner来处理，如果没有关联上不处理
         */
        List<String> whereIsLefts=new ArrayList<String>();
        Map<String, SourcePrimaryTable> leftSourcePrimaryTable=physicalRecord.getPhysicTableConfig().getLeftSourcePrimaryTableMap();
        StringBuffer whereIsLeftSB=new StringBuffer("");
        if(leftSourcePrimaryTable!=null){
        	Set<String> leftAliasSet=leftSourcePrimaryTable.keySet();
        	for(String sourceAlia:leftAliasSet){
        		SourcePrimaryTable sourceTableInfo=leftSourcePrimaryTable.get(sourceAlia);
        		String sourceSystem=sourceTableInfo.getPrimaryTableSystem();
        		String srcTableName=sourceTableInfo.getSimplePrimaryTableName();
        		String operTypeColName=physicalRecord.getOriOperTypeNameByTableName(sourceSystem, srcTableName, sourceAlia);
				boolean isWhereIsLeft = physicalRecord.getPhysicTableConfig().whereAndLeft(sourceAlia);
				if(isWhereIsLeft == false){
					continue;
				}
        		whereIsLefts.add(operTypeColName);
        		whereIsLeftSB.append(operTypeColName);
        		whereIsLeftSB.append(",");
        	}
        }
        innerMap.put("whereIsLeft", whereIsLefts);
        /**
         * 找到那些被关联
         */
        PrintLogUtil_V2.println_monitor("DWD", "getInnerOriOperTypeColName", physicalRecord.getTableInfo_brief()+" inner:"+innerSB.toString());
        PrintLogUtil_V2.println_monitor("DWD", "getInnerOriOperTypeColName", physicalRecord.getTableInfo_brief()+" whereIsLeft:"+whereIsLeftSB.toString());
    	return innerMap;
    	
    }
    //-----------------------------
    /**
     * 查询物理表中 主表的opertype_tab_clmbusi_prpduser_prpduser字段名
     * @param physicalRecord
     * @return
     */
    private Map<String,Map<String,String>> getInnerOperTypeColName(PhysicalRecord physicalRecord){
    	Map<String,Map<String,String>> innerMap=new HashMap<String,Map<String,String>>();
    	Map<String,String> resultList=new HashMap<String,String>();
        Map<String, SourcePrimaryTable> innerSourcePrimaryTable=physicalRecord.getPhysicTableConfig().getInnerSourcePrimaryTableMap();
        Set<String> keys=innerSourcePrimaryTable.keySet();
        StringBuffer innerSB=new StringBuffer("");
        for(String key:keys){
        	SourcePrimaryTable sourceTableInfo=innerSourcePrimaryTable.get(key);
        	if(sourceTableInfo.getJoinType().toString().toUpperCase().equals("INNER")){
        		String sourceSystem=sourceTableInfo.getPrimaryTableSystem();
        		String srcTableName=sourceTableInfo.getSimplePrimaryTableName();
        		String alias=sourceTableInfo.getAlias();
        		String operTypeColName=physicalRecord.getOperTypeNameByTableName(sourceSystem, srcTableName, alias);
        		String oriOperTypeColName=physicalRecord.getOriOperTypeNameByTableName(sourceSystem, srcTableName, alias);
        		
        		resultList.put(operTypeColName, alias);
        		resultList.put(oriOperTypeColName, alias);
        		innerSB.append(operTypeColName);
        		innerSB.append(",");
        	}
        }
        innerMap.put("inner", resultList);
        /**
         * 提取where中包含left的
         * 如果对应的left数据被关联上等同于inner来处理，如果没有关联上不处理
         */
        Map<String,String> whereIsLefts=new HashMap<String,String>();
        Map<String, SourcePrimaryTable> leftSourcePrimaryTable=physicalRecord.getPhysicTableConfig().getLeftSourcePrimaryTableMap();
        StringBuffer whereIsLeftSB=new StringBuffer("");
        if(leftSourcePrimaryTable!=null){
        	Set<String> leftAliasSet=leftSourcePrimaryTable.keySet();
        	for(String sourceAlia:leftAliasSet){
        		SourcePrimaryTable sourceTableInfo=leftSourcePrimaryTable.get(sourceAlia);
        		String sourceSystem=sourceTableInfo.getPrimaryTableSystem();
        		String srcTableName=sourceTableInfo.getSimplePrimaryTableName();
        		String operTypeColName=physicalRecord.getOperTypeNameByTableName(sourceSystem, srcTableName, sourceAlia);
        		String oriOperTypeColName=physicalRecord.getOriOperTypeNameByTableName(sourceSystem, srcTableName, sourceAlia);
        		
				boolean isWhereIsLeft = physicalRecord.getPhysicTableConfig().whereAndLeft(sourceAlia);
				if(isWhereIsLeft == false){
					continue;
				}
        		whereIsLefts.put(operTypeColName,sourceAlia);
        		whereIsLefts.put(oriOperTypeColName,sourceAlia);
        		
        		whereIsLeftSB.append(operTypeColName);
        		whereIsLeftSB.append(",");
        	}
        }
        innerMap.put("whereIsLeft", whereIsLefts);
        /**
         * 找到那些被关联
         */
        PrintLogUtil_V2.println_monitor("DWD", "getInnerOperTypeColName", physicalRecord.getTableInfo_brief()+" inner:"+innerSB.toString());
        PrintLogUtil_V2.println_monitor("DWD", "getInnerOperTypeColName", physicalRecord.getTableInfo_brief()+" whereIsLeft:"+whereIsLeftSB.toString());
    	return innerMap;
    	
    }
    /**
     * 单个关联保存
     * 查询在库的数据状态:如果在库SCN比当前SCN大表示数据已经修改不执行保存操作，如果SCN相同但是操作类型发生变化也不执行保存操作
     * 执行保存时只保存自己对应的那部分字段，对SCN进行比较
     * @param rootPhysical:根物理对象  savePhysical:部分物理对象
     */
    private void savePhysical_singleAssociated(PhysicalRecord rootPhysical, PersistPhysicalRecord savePhysical){
    	Map<String, String> dataMap = new HashMap<String, String>();
    	dataMap.putAll(savePhysical.getColumnMap());
    	dataMap.putAll(savePhysical.getTechColValsMap());
    	dataMap.putAll(savePhysical.getScnLockMap());
    	dataMap.putAll(savePhysical.getSkColValsMap());
    	/**
    	 * 先执行requestScn>indbScn
    	 */
    	PersistSourceRecord sourceRecord=savePhysical.getSourceRecord();
    	
    	boolean flag=physicalDao.checkAndUpdate(rootPhysical.getHBaseTableName(), rootPhysical.getRowkey(), dataMap, savePhysical.getCheckScnName(), savePhysical.getCheckScnVlaue(), CompareOperator.GREATER);
    	PrintLogUtil_V2.println_monitor("DWD", "savePhysical-1", " :result="+flag+" :rootPhysical="+rootPhysical.getTableInfo_brief()+" :savePhysical="+savePhysical.getSourceRecord().getTableInfo_brief()
				+" :CheckScnName="+savePhysical.getCheckScnName()+" :CheckScnVlaue="+savePhysical.getCheckScnVlaue()
				+" :CheckOperTypeName="+savePhysical.getCheckOperationTypeName()+" :CheckOperTypeValue="+savePhysical.getCheckOperationTypeValue());
    	if(flag==true){
    		/**
    		 * 如果保存成功返回
    		 */
    		return;
    	}
    	/**
    	 * 查询在库的数据状态
    	 */
    	String checkScnName=savePhysical.getCheckScnName();
    	String checkOperTypeName=savePhysical.getCheckOperationTypeName();
    	String checkScn_OperationTypeName=savePhysical.getCheckScn_OperationTypeName();
    	
    	String requestScn=savePhysical.getCheckScnVlaue();
    	String requestOperType=savePhysical.getCheckOperationTypeValue();
    	String requestScn_OperType=savePhysical.getCheckScn_OperationTypeValue();
    	
    	Map<String,String> indbMap=physicalDao.getColumnValue(rootPhysical.getHBaseTableName(), rootPhysical.getRowkey(),
    			new String[]{checkScnName,checkOperTypeName,checkScn_OperationTypeName});
    	String indbScn=indbMap.get(checkScnName);
    	String indbOperType=indbMap.get(checkOperTypeName);
    	String indbScn_OperType=indbMap.get(checkScn_OperationTypeName);
    			
    	if(indbScn.compareTo(requestScn)>0){
    		/**
    		 * 在库的数据比请求的数据新
    		 */
    		String addition="errorSourceInfo:"+sourceRecord.getHBaseTableName()+":"+sourceRecord.getRowkey()+" :oldScn="+requestScn+" :indbScn="+indbScn;
			rootPhysical.getLargerScnNameInDBSet().add(checkScnName);
    		//PhysicalErrorUtil.setPhysicalErrorCode_continue(rootPhysical, "savePhysical_singleAssociated-2", "PHYSICAL-ERROR-1035", null,null, addition);
    		PrintLogUtil_V2.println_monitor("DWD", "savePhysical-2", " :rootPhysical="+rootPhysical.getTableInfo_brief()+" :savePhysical="+savePhysical.getSourceRecord().getTableInfo_brief()+" :indbScn="+indbScn+" :requestScn="+requestScn);
    		return;
    	}
    	if(indbScn.compareTo(requestScn)<0){
    		/**
    		 * 在库的数据比请求的数据旧
    		 */
    		String addition="errorSourceInfo:"+sourceRecord.getHBaseTableName()+":"+sourceRecord.getRowkey()+" :oldScn="+requestScn+" :indbScn="+indbScn;
    		PhysicalErrorUtil.setPhysicalErrorCode_continue(rootPhysical, "savePhysical_singleAssociated-3", "PHYSICAL-ERROR-1035", null,null, addition);
    		PrintLogUtil_V2.println_monitor("DWD", "savePhysical-3", " :rootPhysical="+rootPhysical.getTableInfo_brief()+" :savePhysical="+savePhysical.getSourceRecord().getTableInfo_brief()+" :indbScn="+indbScn+" :requestScn="+requestScn);
    		return;
    	}
    	if(indbScn.compareTo(requestScn)==0){
    		/**
    		 * 否则根据 checkScn_OperationTypeName 进行checkAndUpdate 执行Equals操作
    		 */
    		flag=physicalDao.checkAndUpdate(rootPhysical.getHBaseTableName(), rootPhysical.getRowkey(), dataMap, checkScn_OperationTypeName, requestScn_OperType, CompareOperator.GREATER_OR_EQUAL);
    		PrintLogUtil_V2.println_monitor("DWD", "savePhysical-2", " :rootPhysical="+rootPhysical.getTableInfo_brief()+" :savePhysical="+savePhysical.getSourceRecord().getTableInfo_brief()
    				+" :checkScn_OperationTypeName="+checkScn_OperationTypeName+" :requestScn_OperType="+requestScn_OperType
    				+" :indbScn_OperType="+indbScn_OperType+" :flag="+flag);
    		if(flag==false){
    			Map<String,String> nowIndbMap=physicalDao.getColumnValue(rootPhysical.getHBaseTableName(), rootPhysical.getRowkey(), new String[]{checkScn_OperationTypeName});
    			String now_checkScn_OperationTypeValue=nowIndbMap.get(checkScn_OperationTypeName);
    			if(!StringUtil.isEmpty(now_checkScn_OperationTypeValue)&&now_checkScn_OperationTypeValue.compareTo(requestScn_OperType)>0){
    				return;
    			}
    			String info=" :checkScn_OperationTypeName="+checkScn_OperationTypeName+" :requestScn_OperType="+requestScn_OperType+" :indbScn_OperType="+indbScn_OperType;
    			String addition="errorSourceInfo:"+sourceRecord.getHBaseTableName()+":"+sourceRecord.getRowkey()+info;
        		PhysicalErrorUtil.setPhysicalErrorCode_continue(rootPhysical, "savePhysical_singleAssociated-5", "PHYSICAL-ERROR-1035", null,null, addition);
        		PrintLogUtil_V2.println_monitor("DWD", "savePhysical-5", " :rootPhysical="+rootPhysical.getTableInfo_brief()
        				+" :savePhysical="+savePhysical.getSourceRecord().getTableInfo_brief()
        				+info);
        		return;
    		}
    	}
    }
 
    /**
	 * 保存物理对象--采用整行保存的方式进行保存
	 * 此保存方式无法避免并发导致的数据不一致问题，请谨慎调用 
	 *  yhp 2020-12-02 17:38标记为作废
	 * @param physicalRecord
	 * @return
	 */
    @Deprecated
	public SavePhysicalRecordVO savePhysical_whole(PhysicalRecord physicalRecord){
		SavePhysicalRecordVO recordVo=new SavePhysicalRecordVO();
		recordVo.setReqeustRecord(physicalRecord);
		PersistPhysicalRecord indbPhsical=queryPhysical(physicalRecord.getTableName(), physicalRecord.getRowkey());
    	recordVo.setSaveBeforeIndbRecord(indbPhsical);
    	
        if (physicalRecord.isStop() || physicalRecord.isExpire()) {
            return recordVo;
        }
        MessageOperType operateType = physicalRecord.getOperateType();
        boolean result = false;
        PersistPhysicalRecord saveAfterIndbPhsical=null;        
    	/**
    	 * 保存数据
    	 */
        switch (operateType) {
            case CREATE:
                //创建操作
                result = physicalDao.insertPhysical_whole(physicalRecord);
                recordVo.setSaveResult(result);
                recordVo.setOperationType(operateType.getValue());
                PrintLogUtil.println("*DWD*-CREATE-"+recordVo.getTableInfo_SCN());
                break;
            case UPDATE:
                //修改操作
                result = physicalDao.updatePhysical_whole(physicalRecord);
                recordVo.setSaveResult(result);
                recordVo.setOperationType(operateType.getValue());
                PrintLogUtil.println("*DWD*-UPDATE-"+recordVo.getTableInfo_SCN());
                break;
            case DELETE:
                //删除操作
                result = physicalDao.deletePhysical_whole(physicalRecord);
                recordVo.setSaveResult(result);
                recordVo.setOperationType(operateType.getValue());
                PrintLogUtil.println("*DWD*-DELETE-"+recordVo.getTableInfo_SCN());
                break;
            default:
                break;
        }
        /**
         * 测试用 
         * 再查询一次数据库
         */
        Map<String,String> indbMap=physicalDao.getRowMapByRowkey(physicalRecord.getHBaseTableName(), physicalRecord.getRowkey());
        if(indbMap==null){
        	PrintLogUtil_V2.println_monitor("DWD","savePhysical result", physicalRecord.getTableInfo_brief()+" :result is null");
        }
        else{
        	PrintLogUtil_V2.println_monitor("DWD","savePhysical result", physicalRecord.getTableInfo_brief()+" :indbScn="+indbMap.get(physicalRecord.getTargetScnName())+" :operType="+indbMap.get("operationType"));
        }
        return recordVo;
    }
   
    /**
     * 插入操作
     * @param physicalRecord 物理表数据
     * @return true-->插入成功
     * wz
     */
    private boolean insert(PhysicalRecord physicalRecord) {
        try{
            boolean checkAndInsertResult = false;
            if (super.judgementIsExitsAndSavePhyical(physicalRecord)) {
                checkAndInsertResult = physicalDao.checkAndInsert(Constants.DEST_PARTION + physicalRecord.getTableName(),
                        Constants.HBASE_TABLES_FAMILY,
                        physicalRecord.getRowkey(),
                        physicalRecord.getPersistPhysicalRecord().getColumnMap(),
                        Constants.ROW_LOCK,
                        null);
            }
            return checkAndInsertResult;
        }catch (Exception e){
            SourceRecord requestSourceRecord = physicalRecord.getRequestSourceRecord();
            String[] errorInformationArray = new String[]{
                    physicalRecord.getSystemCode(),
                    physicalRecord.getTableName(),
                    physicalRecord.getRowkey(),
                    requestSourceRecord.getSourceSystem(),
                    requestSourceRecord.getTableName(),
                    requestSourceRecord.getRowkey(),
                    BusinessException.getErrorMessage(e)
            };
			PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-1001",errorInformationArray,e,"");
			return false;
        }

    }

    /**
     * 修改操作
     * @param physicalRecord 物理表数据
     * @return true --> 修改成功
     * wz
     */
    private boolean update(PhysicalRecord physicalRecord) {
        try{
            Boolean checkAndUpdateResult = false;
            try {
                checkAndUpdateResult = this.updatePhyBusinessColsThatExist(physicalRecord);
            } catch (Exception e) {

            }
            return checkAndUpdateResult;
        }catch (Exception e){
            SourceRecord requestSourceRecord = physicalRecord.getRequestSourceRecord();
            String[] errorInformationArray = new String[]{
                    physicalRecord.getSystemCode(),
                    physicalRecord.getTableName(),
                    physicalRecord.getRowkey(),
                    requestSourceRecord.getSourceSystem(),
                    requestSourceRecord.getTableName(),
                    requestSourceRecord.getRowkey(),
                    BusinessException.getErrorMessage(e)
            };
            PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-1002",errorInformationArray,e,"");
            return false;
        }


    }

    private boolean delete(PhysicalRecord physicalRecord) {
        try {
            Map<String, PersistPhysicalRecord> persistPhysicalRecordMap = physicalRecord.getPersistPhysicalRecordMap();
            Map<String, PersistSourceRecord> datas = physicalRecord.getDatas();
            /**
             * 判断待处理数据是否存在 ，不存在则直接退出
             */
            String fullTableName = Constants.DEST_PARTION + physicalRecord.getTableName();
            boolean isExits = physicalDao.isExists(fullTableName, physicalRecord.getRowkey());
            if (!isExits) {
                return true;
            }
            PersistPhysicalRecord persistPhyRecordInHbase = physicalRecord.getPersistPhyRecordInHbase();
            /*
             * 如果在库数据不存在认为删除成功
             */
            if (persistPhyRecordInHbase == null) {
                return true;
            }
            for (Map.Entry<String, PersistPhysicalRecord> entry : persistPhysicalRecordMap.entrySet()) {
                String sourceAlias = entry.getKey();
                PersistPhysicalRecord persistPhysicalRecord = entry.getValue();
                if (physicalRecord.isInner(physicalRecord, sourceAlias) && physicalRecord.isPersistSourDeleted(datas.get(sourceAlias))) {

                    String scnName = physicalRecord.getPhysicalRecordScnName(physicalRecord.getSystemCode(),datas.get(sourceAlias).getTableName() , sourceAlias);
                    String requestScnValue = persistPhysicalRecord.getColumnValue(scnName);
                    String oldScnValue = persistPhyRecordInHbase.getColumnValue(scnName);
                    if (JudmentPiLiangScnUtil.isPiLiangScn(oldScnValue)) {
                        boolean checkAndDeleteReult = physicalDao.checkAndDeleteOne(fullTableName,
                                Constants.HBASE_TABLES_FAMILY,
                                physicalRecord.getRowkey(),
                                scnName,
                                oldScnValue,
                                CompareOperator.EQUAL);
                        if (checkAndDeleteReult) {
                            return checkAndDeleteReult;
                        }
                    }
                    if (requestScnValue.compareTo(oldScnValue) < 0) {
                        continue;
                    }
                    /**
                     * 如果oldScn<=newScn执行删除操作
                     */
                    boolean checkAndDeleteReult = physicalDao.checkAndDeleteOne(fullTableName,
                            Constants.HBASE_TABLES_FAMILY,
                            physicalRecord.getRowkey(),
                            requestScnValue,
                            scnName,
                            CompareOperator.GREATER_OR_EQUAL);
                    if (checkAndDeleteReult) {
                        return checkAndDeleteReult;
                    }
                }
            }
            return false;
        } catch (Exception ex) {
            SourceRecord requestSourceRecord = physicalRecord.getRequestSourceRecord();
            String[] errorInformationArray = new String[]{
                    physicalRecord.getSystemCode(),
                    physicalRecord.getTableName(),
                    physicalRecord.getRowkey(),
                    requestSourceRecord.getSourceSystem(),
                    requestSourceRecord.getTableName(),
                    requestSourceRecord.getRowkey(),
                    BusinessException.getErrorMessage(ex)
            };
            PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-1003",errorInformationArray,ex,"");
            return false;
        }
    }


    private boolean updatePhyBusinessColsThatExist(PhysicalRecord physicalRecord) {
        /*
         * 是否全部保存成功
         */
        boolean result = true;
        /*
         * 是否有部分字段保存成功
         */
        boolean hasSaveSuccess = false;
        /*
         * 校验待保存的物理对象是否为空
         */
        Map<String, PersistPhysicalRecord> persistPhysicalRecordMap = physicalRecord.getPersistPhysicalRecordMap();
        if (persistPhysicalRecordMap == null || persistPhysicalRecordMap.size() == 0) {
            return false;
        }
        /*
         * 生产表名和rowkey
         */
        String phyTabName = Constants.DEST_PARTION + physicalRecord.getTableName().toUpperCase();
        String phyRowkey = physicalRecord.getRowkey();
        /**
         * 循环保存物理对象
         * 1、如果是PROPERTY_POLICY表直接执行put操作
         * 否则先执行update操作，如果失败执行insert操作，如果insert失败判断在库的scn是否比请求的大，如果大则返回true
         */
        for (Map.Entry<String, PersistPhysicalRecord> entry : persistPhysicalRecordMap.entrySet()) {
            String sourceAlias = entry.getKey();
            PersistPhysicalRecord persistPhysicalRecord = entry.getValue();
            Map<String, String> columnMap = persistPhysicalRecord.getColumnMap();
            String sourceSystem = physicalRecord.getDatas().get(sourceAlias).getSourceSystem();
            String sourceTableName = physicalRecord.getDatas().get(sourceAlias).getTableName();
            String scnName = physicalRecord.getPhysicalRecordScnName(sourceSystem, sourceTableName, sourceAlias);
            String scnValue = persistPhysicalRecord.getColumnValue(scnName);
            boolean isUpdateSuccess = true;
            /**
             * 先执行update操作
             */
            isUpdateSuccess = physicalDao.checkAndUpdate(phyTabName,
                    Constants.HBASE_TABLES_FAMILY,
                    phyRowkey,
                    persistPhysicalRecord.getColumnMap(),
                    scnName,
                    scnValue,
                    CompareOperator.GREATER_OR_EQUAL,
                    null);
            if (isUpdateSuccess == false) {
                /*
                 * update操作执行失败执行insert操作
                 */
                isUpdateSuccess = physicalDao.checkAndInsert(phyTabName,
                        Constants.HBASE_TABLES_FAMILY,
                        phyRowkey,
                        columnMap,
                        scnName,
                        null);
            }
            /**
             * 如果insert也失败提取在库的SCN，
             */
            if (isUpdateSuccess == false) {
                PersistPhysicalRecord nowDBInfo = physicalRecord.getPersistPhyRecordInHbase();
                if (nowDBInfo == null) {
                    continue;
                }
                /**
                 * 判断在库的SCN是否为存量的SCN
                 */
                String oldScn = nowDBInfo.getColumnValue(scnName);
                /*
                 * 在库没有对应的scn
                 */
                if (oldScn == null || oldScn.equals("")) {
                    PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "updatePhyBusinessColsThatExist", "PHYSICAL-UPDATE-0000-6", null, null, "在库的SCN为空");
                    isUpdateSuccess = false;
                    result = false;
                    //表示处理失败
                } else {
                    if (JudmentPiLiangScnUtil.isPiLiangScn(oldScn)) {
                    	physicalDao.putOne(phyTabName, Constants.HBASE_TABLES_FAMILY, phyRowkey, columnMap, 3);
                        isUpdateSuccess = true;
                    } else if (oldScn.compareTo(scnValue) > 0) {
                        isUpdateSuccess = true;
                    }
                }
                if (isUpdateSuccess == false) {
                    result = false;
                    PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "updatePhyBusinessColsThatExist", "PHYSICAL-UPDATE-0000-7", null, null, "PROPERTY_POLICY保存物理表失败:physicalRecord_tableName:" + phyTabName + ":physicalRecord_rowkey:" + phyRowkey
                            + ":oldScn:" + oldScn + ":reqScn:" + scnValue);
                }
            }
        }
        return result;
    }
    /**
     * 当物理对象的WHERE条件没有满足的时候  如果物理数据在库，则执行一个删除操作
     * 解决由于并发导致的回退数据没有正常删除的补偿
     * false:表示删除失败或者不满足删除条件  true表示删除成功
     * @param whereIsFalse
     * @param
     * @return false:表示删除失败或者不满足删除条件  true表示删除成功
     */
    @Override
    public boolean deletePhysical_whereIsFalse(PhysicalRecord whereIsFalse){
    	
    	/**
    	 * 查询在库的数据
    	 * 判断在库的数据是否存在，如果存在判断请求的SCN是否比在库的SCN大，如果大 使用在库的数据执行D操作，
    	 * 如果删除失败 记录异常代码
    	 */
    	if(whereIsFalse==null){
    		return false;
    	}
    	if(StringUtil.isEmpty(whereIsFalse.getRowkey())){
    		return false;
    	}
    	/**
    	 * 查询在库的数据
    	 */
    	PersistPhysicalRecord indbRecord=this.queryPhysical(whereIsFalse.getTableName(), whereIsFalse.getRowkey());
    	if(indbRecord==null){
    		return false;
    	}
    	/**
    	 * 比较SCN
    	 */
    	String requestScn=whereIsFalse.getTargetScnValue();
    	String requestScnName=whereIsFalse.getTargetScnName();
    	String indbScn=indbRecord.getColumnValue(requestScnName);
    	PrintLogUtil_V2.println_monitor("DWD", "deletePhysical_whereIsFalse", whereIsFalse.getTableInfo_brief()+" :scnName="+requestScnName+" :requestScn="+requestScn+" :indbScn="+indbScn);
    	if(indbScn.compareTo(requestScn)>=0){
    		return false;
    	}
    	/**
    	 * D操作不再重复删除
    	 */
    	String indbOperType=indbRecord.getColumnValue(Constants.OPERATION_TYPE_COLNAME);
    	PrintLogUtil_V2.println_monitor("DWD", "deletePhysical_whereIsFalse", whereIsFalse.getTableInfo_brief()+" :scnName="+requestScnName+" :requestScn="+requestScn+" :indbScn="+indbScn+" :indbOperType="+indbOperType);
    	if(!StringUtil.isEmpty(indbOperType)&&indbOperType.equals("D")){
    		return false;
    	}
    	//---------------------
		Map<String,String> map=indbRecord.getColumnMap();
		map.put(Constants.OPERATION_TYPE_COLNAME, "D");
		map.put(Constants.WIT_T_SCN_NAME, whereIsFalse.getTargetScnName());
		map.put(Constants.WIT_T_SCN_VALUE, whereIsFalse.getTargetScnValue());
		map.put(Constants.WIT_R_TABLENAME, whereIsFalse.getRequestSourceRecord().getTableName());
		map.put(Constants.WIT_R_SK, whereIsFalse.getRequestSourceRecord().getRowkey());
		map.put(Constants.WIT_R_SCN, whereIsFalse.getRequestSourceRecord().getScn());
		map.put(Constants.WIT_R_TM, DateUtil.getCurrentDateTime(""));
		
		boolean flag = physicalDao.checkAndUpdate(whereIsFalse.getHBaseTableName(),
				Constants.HBASE_TABLES_FAMILY,
				whereIsFalse.getRowkey(),
				map,
				whereIsFalse.getTargetScnName(),
				whereIsFalse.getTargetScnValue(),
				CompareOperator.GREATER_OR_EQUAL,
				null);
		PrintLogUtil_V2.println_monitor("DWD", "deletePhysical_whereIsFalse", whereIsFalse.getTableInfo_brief()+" :indbScn="+indbScn+" :result="+flag);
		if(flag==false){
			/**
			 * 查询在库的数据是否SCN号发生变化
			 */
			PersistPhysicalRecord nowIndb=whereIsFalse.getPersistPhyRecordInHbase();
			if(nowIndb==null){
				return false;
			}
			String nowIndbScn=nowIndb.getColumnValue(whereIsFalse.getTargetScnName());
			if(nowIndbScn.compareTo(whereIsFalse.getTargetScnValue())>0){
				return false;
			}
			/**
			 * 记录异常
			 */
			String[] arr={
					whereIsFalse.getTableName(),whereIsFalse.getRowkey(),whereIsFalse.getTargetScnValue(),
					nowIndbScn,
					whereIsFalse.getRequestSourceRecord().getTableName(),whereIsFalse.getRequestSourceRecord().getRowkey(),whereIsFalse.getRequestSourceRecord().getScn()
			};
			PhysicalErrorUtil.setPhysicalErrorCode_continue(whereIsFalse, "deletePhysical_whereIsFalse", "PHYSICAL-ERROR-1030", arr,null, "");
		}

		return flag;
	}
    /***
     * @Author Yunxuan.Fan
     * @Description //分别保存source数据结束后若没有数据的版本比较出现问题,
	 *                校验一下整体数据版本是否在保存中因为并发造成变更过
     * @Date 15:35 2021/2/18
     * @Param [savePhysicalRecordVO]
     * @return void
     **/
    public void checkWholeDataEdition(SavePhysicalRecordVO savePhysicalRecordVO){
		PhysicalRecord physicalRecord = savePhysicalRecordVO.getReqeustRecord();
    	if(physicalRecord.isStop() || physicalRecord.isContinueError()){
    		return;
		}
		PersistPhysicalRecord persistPhysicalRecordInDB = physicalRecord.getPersistPhyRecordInHbase();
		if(persistPhysicalRecordInDB == null){
			return;
		}
		Set largerScnNameInDBSet = physicalRecord.getLargerScnNameInDBSet();
		String[]  targetScnArry = physicalRecord.getPhysicTableConfig().getTargetScn();
		Map<String, PersistPhysicalRecord> persistPhysicalRecordMap = physicalRecord.getPersistPhysicalRecordMap();
		String info = "";
		boolean isChange = false;
		for (String sourceAlias : targetScnArry) {
			PersistPhysicalRecord persistPhysicalRecord = persistPhysicalRecordMap.get(sourceAlias);
			if(persistPhysicalRecord == null){
				continue;
			}
			String sourceSystem = persistPhysicalRecord.getSourceRecord().getSourceSystem();
			String sourceTableName = persistPhysicalRecord.getSourceRecord().getTableName();
			String scnName = persistPhysicalRecord.getScnNameByTableName(sourceSystem,sourceTableName, sourceAlias);
			String keyName = persistPhysicalRecord.getSourceRowkeyNameByTableName(sourceSystem,sourceTableName, sourceAlias);
			/**
			 * 在分别保存物理表数据时在库scn就比当前请求数据scn大的
			 */
			if(largerScnNameInDBSet.contains(scnName)){
				continue;
			}
			/**
			 * 比较一下当前数据的主键是否一致
			 */
			String sourceKeyInDB = persistPhysicalRecordInDB.getColumnMap().get(keyName);
			sourceKeyInDB = StringUtils.defaultIfEmpty(sourceKeyInDB,Constants.SPACE);
			String sourceKey = persistPhysicalRecord.getSkColValsMap().get(keyName);
			sourceKey = StringUtils.defaultIfEmpty(sourceKey,Constants.SPACE);
			boolean isSameSourceKey = StringUtils.equals(sourceKeyInDB,sourceKey);
			/**
			 * 比较一下scn
			 */
			String scnValueInDB = persistPhysicalRecordInDB.getColumnMap().get(scnName);
			scnValueInDB = StringUtils.defaultIfEmpty(scnValueInDB,Constants.SPACE);
			String scnValue = persistPhysicalRecord.getScnLockMap().get(scnName);
			scnValue = StringUtils.defaultIfEmpty(scnValue,Constants.SPACE);
			boolean isSameScn = StringUtils.equals(scnValueInDB,scnValue);
			if(isSameSourceKey == true && isSameScn == false){
				info +="==>sourceName:"+sourceAlias+";scnInDB="+scnValueInDB+";scn="+scnValue+"<==";
				isChange = true;
				break;
			}
		}
		if(isChange){
			PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-1040",null,null,info);
		}
	}
}
