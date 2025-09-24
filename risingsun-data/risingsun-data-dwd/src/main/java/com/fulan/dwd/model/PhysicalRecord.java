package com.fulan.dwd.model;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.json.model.JoinTypeEnum;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.constants.SourceContants;
import com.fulan.ods.enumeration.MessageOperType;
import com.fulan.ods.enumeration.TableTypeEnum;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.client.Result;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 物理表记录
 * wz
 */
public class PhysicalRecord extends AbstractPhysicalRecord{
	private static final long serialVersionUID = 5252783587189121404L;
	/*
	系统号
	 */
	private String systemCode;
	/*
	物理表表名
	 */
	private String tableName;
	/*
	物理表json配置对应的模型
	 */
	private TargetTableInfo physicTableConfig;
	/*
	物理表数据的主键
	 */
	private String rowkey;
	/*
	物理表数据操作类型 插入 删除 修改
	 */
	private MessageOperType operateType;
	/*
	物理表json配置组合字段集合  combinationMap对应的字段
	 */
	private Map<String, String> combinValueMap  = new HashMap<>();
	/*
	 物理表的组合字段计算函数,每个函数最终涉及的入参源表
	 */
	private Map<String,Set> combinParamMap  = new HashMap<>();
	/*
	 物理表的组合字段计算函数,每个函数的参数列表中存在的其他组合函数
	 */
	private Map<String,Set> relyOnCombinParamMap  = new HashMap<>();

    private Set<String> largerScnNameInDBSet = new HashSet<>();
	/*
	物理表json配置普通字段集合 columnList对应的字段
	 */
	private Map<String, String> businessColumnMap  = new HashMap<>();;
	private Map<String, String> PhysicalRecordScnMap  = new HashMap<>();;
	/*
	人为为该物理表数据添加的技术字段集合
 	*/
	private Map<String, String> technicalColumnMap = new HashMap<>();
	/*
	当前请求的source数据
 	*/
	private SourceRecord requestSourceRecord;
	/*
	当前请求的source数据在物理表配置中的别名
	 */
	private String requestSourceAlias;
	/*
	该物理表数据包含的所有source数据 key-->(物理表json配置中relation中的别名)和(物理表json配置中sourcePrimaryTable中的别名) value-->在库的已持久化source数据
	 */
	private Map<String, PersistSourceRecord> datas = new HashMap<>();
	/*
	待持久化的物理表数据 整行
	 */
	private PersistPhysicalRecord persistPhysicalRecord;
	/*
	找关系后的物理表数据包含多张source表数据,每张source表数据对应1个PersistPhysicalRecord;
	key-->source表的别名 value-->source表数据对应的persistPhysicalRecord
	 */
	private Map<String,PersistPhysicalRecord> persistPhysicalRecordMap = new HashMap<String,PersistPhysicalRecord>();
	/*
	标志该物理表数据是否过期  true-->过期
	 */
	private boolean isExpire = false;
	/*
	标志该物理表数据是否停止在内存中往后流转 true-->停止 
	 */
	private boolean isStop = false;
	/**
     * 存在可持续的异常
     */
    private boolean continueError=false;
	/*
	待回退的source数据
	 */
	private SourceRecord fallbackSourceRecord;
	/**
	 * 行级别SCN
	 */
	private String targetScnName;
	/**
	 * 行级别Scn
	 */
	private String targetScnValue;
	
	/**
	 * 1、这里存放D状态的主表的待保存的物理数据
	 *  更新状态位
	 *  更新技术字段（创建时间，修改时间，来源系统）
	 */
	protected List<PersistPhysicalRecord> expStatusPersistPhysicalRecords=new ArrayList<PersistPhysicalRecord>();
	/**
	 * 这里存放eff状态的主表数据
	 */
	protected List<PersistPhysicalRecord> effStatusPersistPhysicalRecords=new ArrayList<PersistPhysicalRecord>();
	/**
	 * 存放left关系但是在where条件中添加过滤的数据
	 */
	protected List<PersistPhysicalRecord> whereLeftPersistPhysicalRecords=new ArrayList<PersistPhysicalRecord>();
	
	protected boolean hasWhereFaseAndLeft=false;
	/**
	 * where失败的 别名集合
	 */
	protected Set<String> whereFailSourceAlias=new HashSet<String>();
	
	/**
	 * 记录每个别名在执行where条件的状态
	 */
	private Map<String,String> sourceAliasWhereResultMap=new HashMap<String,String>();
	
	/**
	 * 此方法过重，启用，进行相关拆分
	 * @param physicalRecord
	 */
	@Deprecated
	public void initPhysicalRecord(PhysicalRecord physicalRecord) {
        /*
        1.过滤不合法物理表数据
        */
		if (physicalRecord==null||physicalRecord.isExpire()||physicalRecord.isStop()) {
			return;
		}
		/*
		 *2.初始化物理表JSON配置中的字段,包括columnList和combinationMap的所有字段
		 */
		initColumns(physicalRecord);
		/*
		 3.初始化物理表数据的rowkey
		 */
		initRowkey(physicalRecord);
	 	/*
	 	 4.初始化物理表数据的scn集合
	 	 */
		initScnMap(physicalRecord);
		/*
		 5.初始化物理表数据的待持久化数据集合
		 */
		initPersistPhysicalRecordMap(physicalRecord);
		/*
		 6.initPersistPhysicalRecord
		 */
		initPersistPhysicalRecord(physicalRecord);
	 	/*
	 	 7.初始化物理表数据的操作类型
	 	 */
		initOperateType(physicalRecord);
	}
	public PhysicalRecord(){
		
	}
	/**
	 *根据当前请求的source数据构造物理表数据,用于找关系
	 * @param requestSourceAlias 当前请求数据的表别名
	 * @param requestSourceRecord 当前请求数据
	 * @param physicTableConfig 物理表配置
	 *wz
	 */
	public PhysicalRecord(String requestSourceAlias,SourceRecord requestSourceRecord, TargetTableInfo physicTableConfig) {
		this.systemCode=physicTableConfig.getSourceSystem();
		this.tableName=physicTableConfig.getTargetTableName();
		this.physicTableConfig = physicTableConfig;
		this.requestSourceAlias=requestSourceAlias;
		this.requestSourceRecord=requestSourceRecord;
		this.datas.put(requestSourceAlias, requestSourceRecord.getPersistSourceRecord());
		
	}

	/**
	 *根据 找关系前的物理表数据  和  找关系后的从表数据 重新生成物理表数据
	 * @param requestSourceAlias 当前请求数据的source别名
	 * @param requestSourceRecord 当前请求数据
	 * @param datas 找关系过程找到的所有source数据
	 * @param physicTableConfig 物理表配置
	 *wz
	 */
	public PhysicalRecord(String requestSourceAlias,SourceRecord requestSourceRecord,TargetTableInfo physicTableConfig,Map<String, PersistSourceRecord> datas) {
		this(requestSourceAlias,requestSourceRecord,physicTableConfig);
		this.datas.putAll(datas);
	}

	public String getTableName() {
		return tableName;
	}

	public void setTableName(String tableName) {
		this.tableName = tableName;
	}

	public TargetTableInfo getPhysicTableConfig() {
		return physicTableConfig;
	}

	public void setPhysicTableConfig(TargetTableInfo physicTableConfig) {
		this.physicTableConfig = physicTableConfig;
	}

	public String getRowkey() {
		return rowkey;
	}

	public void setRowkey(String rowkey) {
		this.rowkey = rowkey;
	}

	public MessageOperType getOperateType() {
		return operateType;
	}

	public void setOperateType(MessageOperType operateType) {
		this.operateType = operateType;
	}

	public Map<String, String> getCombinValueMap() {
		return combinValueMap;
	}

	public void setCombinValueMap(Map<String, String> combinValueMap) {
		this.combinValueMap = combinValueMap;
	}

	public Map<String, Set> getCombinParamMap() {
		return combinParamMap;
	}

	public void setCombinParamMap(Map<String, Set> combinParamMap) {
		this.combinParamMap = combinParamMap;
	}

	public Map<String, Set> getRelyOnCombinParamMap() {
		return relyOnCombinParamMap;
	}

	public void setRelyOnCombinParamMap(Map<String, Set> relyOnCombinParamMap) {
		this.relyOnCombinParamMap = relyOnCombinParamMap;
	}

	public Set<String> getLargerScnNameInDBSet() {
		return largerScnNameInDBSet;
	}

	public void setLargerScnNameInDBSet(Set<String> largerScnNameInDBSet) {
		this.largerScnNameInDBSet = largerScnNameInDBSet;
	}

	public Map<String, String> getBusinessColumnMap() {
		return businessColumnMap;
	}

	public void setBusinessColumnMap(Map<String, String> businessColumnMap) {
		this.businessColumnMap = businessColumnMap;
	}

	public Map<String, String> getTechnicalColumnMap() {
		return technicalColumnMap;
	}

	public void setTechnicalColumnMap(Map<String, String> technicalColumnMap) {
		this.technicalColumnMap = technicalColumnMap;
	}
	/**
	 * 查询在库的数据
	 * @return
	 */
	public PersistPhysicalRecord getPersistPhyRecordInHbase() {
		String physicTableName = this.getHBaseTableName();
		//PrintLogUtil.println("XXXXXXX==="+physicTableName+"====="+rowkey);
		if(StringUtil.isEmpty(rowkey)){
			//PrintLogUtil.println("XXXXXXX==="+physicTableName+"====="+rowkey+"  is null");
		}
		Map<String, String> resultMap = baseDao.getRowMapByRowkey(physicTableName, rowkey);
		if (resultMap != null && !resultMap.isEmpty()) {
			return new PersistPhysicalRecord(this.rowkey,this.tableName, resultMap);
		}else{
			return null;
		}
	}
	
	public static PhysicalRecord createPhysicalRecord(SourceRecord sourceRecord,PersistPhysicalRecord indbPhysicalRecord){
		PhysicalRecord record=new PhysicalRecord();
		record.setRequestSourceRecord(sourceRecord);
		record.setTableName(indbPhysicalRecord.getTableName());
		record.setBusinessColumnMap(indbPhysicalRecord.getColumnMap());
		record.setRowkey(indbPhysicalRecord.getRowkey());
		record.setTechnicalColumnMap(indbPhysicalRecord.getTechColValsMap());
		//TargetTableInfo getTargetTableInfo(String tableName)
		//获取目标表表名JSON配置 tableName格式为：SYS0022CON_L_POLICY1 系统名表名order
		String tempInfo=sourceRecord.getSourceSystem()+"."+indbPhysicalRecord.getTableName()+"."+"1";
		TargetTableInfo targetTableInfo=ConfigCache.getTargetTableInfo(tempInfo);
		record.setPhysicTableConfig(targetTableInfo);
		return record;
	}
	public SourceRecord getRequestSourceRecord() {
		return requestSourceRecord;
	}

	public void setRequestSourceRecord(SourceRecord requestSourceRecord) {
		this.requestSourceRecord = requestSourceRecord;
	}

	public Map<String, PersistSourceRecord> getDatas() {
		return datas;
	}
	/**
	 * 别名对应的数据是否被关联上
	 * @param tableAlias
	 * @return
	 */
	public boolean aliasIsHold(String tableAlias){
		return datas.containsKey(tableAlias);
	}
	public void setDatas(Map<String, PersistSourceRecord> datas) {
		this.datas = datas;
	}

	public boolean isExpire() {
		return isExpire;
	}

	public void setExpire(boolean expire) {
		isExpire = expire;
	}

	public boolean isStop() {
		return isStop;
	}

	public void setStop(boolean stop) {
		isStop = stop;
	}

	public String getRequestSourceAlias() {
		return requestSourceAlias;
	}

	public void setRequestSourceAlias(String requestSourceAlias) {
		this.requestSourceAlias = requestSourceAlias;
	}

	public Map<String, String> getPhysicalRecordScnMap() {
		return PhysicalRecordScnMap;
	}

	public void setPhysicalRecordScnMap(Map<String, String> physicalRecordScnMap) {
		PhysicalRecordScnMap = physicalRecordScnMap;
	}
	
	public Map<String, PersistPhysicalRecord> getPersistPhysicalRecordMap() {
		return persistPhysicalRecordMap;
	}

	public void setPersistPhysicalRecordMap(Map<String, PersistPhysicalRecord> persistPhysicalRecordMap) {
		this.persistPhysicalRecordMap = persistPhysicalRecordMap;
	}

	public String getSystemCode() {
		return systemCode;
	}

	public void setSystemCode(String systemCode) {
		this.systemCode = systemCode;
	}

	public PersistPhysicalRecord getPersistPhysicalRecord() {
		return persistPhysicalRecord;
	}

	public void setPersistPhysicalRecord(PersistPhysicalRecord persistPhysicalRecord) {
		this.persistPhysicalRecord = persistPhysicalRecord;
	}

	public SourceRecord getFallbackSourceRecord() {
		return fallbackSourceRecord;
	}

	public void setFallbackSourceRecord(SourceRecord fallbackSourceRecord) {
		this.fallbackSourceRecord = fallbackSourceRecord;
	}
	/**
	 * 该方法仅适用于构造物理表数据时使用
	 * @param tableAlias
	 * @param colName
	 * @return
	 */
	public String getColumnValue(String tableAlias, String colName) {
		String result = "";
		if (StringUtils.isBlank(tableAlias)) {
			return this.combinValueMap.get(colName);
		}
		PersistSourceRecord sourceRecord = this.datas.get(tableAlias);
		if (sourceRecord != null) {
			result = sourceRecord.getColVal(colName);
		}
		if (StringUtil.isEmpty(result)) {
			result = "";
		}
		return result;
		
//		PersistSourceRecord persistSourceRecord = this.datas.get(tableAlias);
//		if (persistSourceRecord==null) {
//			return  Constants.EMPTY_STR;
//		}
//		boolean inner = super.isInner(this, tableAlias);
//		MessageOperType operateType = MessageOperType.getOperTypeByValue(persistSourceRecord.getColVal(JsonParsingConstants.OPERATION_TYPE));
//
//		if (persistSourceRecord.getTableType()== TableTypeEnum.SOURCE
//				&&persistSourceRecord != null
//				&&operateType!=MessageOperType.DELETE) {
//			return persistSourceRecord.getColVal(colName);
//		}
//		if (persistSourceRecord.getTableType()== TableTypeEnum.SOURCE
//				&&persistSourceRecord != null
//				&&operateType==MessageOperType.DELETE
//				&&inner) {
//			return persistSourceRecord.getColVal(colName);
//		}
//		String effective = persistSourceRecord.getColVal(SourceContants.EFFECTIVE);
//		if (persistSourceRecord.getTableType()== TableTypeEnum.SOURCE_INDEX
//				&&persistSourceRecord != null
//				&&operateType!=MessageOperType.DELETE
//				&&effective.equals("0")) {
//			return persistSourceRecord.getColVal(colName);
//		}
//		if (persistSourceRecord.getTableType()== TableTypeEnum.SOURCE_INDEX
//				&&persistSourceRecord != null
//				&&operateType==MessageOperType.DELETE
//				&&effective.equals("0")
//				&&inner) {
//			return persistSourceRecord.getColVal(colName);
//		}
//		return Constants.EMPTY_STR;
	}
	/**
	 * 根据操作类型返回数据
	 * 如果是主表返回原值
	 * 如果是从表+D操作返回空，如果是从表+I|U操作返回原值
	 * @param tableAlias
	 * @param colName
	 * @return
	 */
	public String getColumnValueBaseOperType(String tableAlias, String colName){
		String result = "";
		if (StringUtils.isBlank(tableAlias)) {
			return this.combinValueMap.get(colName);
		}
		PersistSourceRecord sourceRecord = this.datas.get(tableAlias);
		if (sourceRecord==null) {
			return  Constants.EMPTY_STR;
		}
		boolean inner = super.isInner(this, tableAlias);
		MessageOperType operateType = MessageOperType.getOperTypeByValue(sourceRecord.getColVal(JsonParsingConstants.OPERATION_TYPE));
		if(inner){
			return sourceRecord.getColVal(colName);
		}
		if(operateType.getValue().equals("D")){
			return sourceRecord.getColVal("");
		}
		return sourceRecord.getColVal(colName);
	}
	/**
	 * 根据别名获取字段的值
	 * @param tableAlias
	 * @param columnNames
	 * @return
	 */
	public String[] getColumnValues(String tableAlias, String[] columnNames) {
		String[] result = new String[columnNames.length];
		int i = 0;
		for (; i < columnNames.length; i++)
			result[i] = this.getColumnValue(tableAlias, columnNames[i]);

		return result;
	}

	public String getColumnValue(String phyColumnName){
		String phyColumnValue = this.businessColumnMap.get(phyColumnName);
		if (StringUtils.isNotBlank(phyColumnValue)) {
			return phyColumnValue;
		}
		phyColumnValue = this.technicalColumnMap.get(phyColumnName);
		if (StringUtils.isNotBlank(phyColumnValue)) {
			return phyColumnValue;
		}
		return Constants.EMPTY_STR;
	}
	public String getHBaseTableName(){
		String hbaseTableName=Constants.DEST_PARTION + tableName;
		return hbaseTableName;
	}
	/**
	 * 根据别名提取sourceRecord
	 * @param alias
	 * @return
	 */
	public PersistSourceRecord getPersistSourceRecord(String alias) {
		return this.datas.get(alias);
	}

	public String getTargetScnName() {
		return targetScnName;
	}

	public void setTargetScnName(String targetScnName) {
		this.targetScnName = targetScnName;
	}

	public String getTargetScnValue() {
		return targetScnValue;
	}

	public void setTargetScnValue(String targetScnValue) {
		this.targetScnValue = targetScnValue;
	}
	
	public List<PersistPhysicalRecord> getExpStatusPersistPhysicalRecords() {
		return expStatusPersistPhysicalRecords;
	}

	public void setExpStatusPersistPhysicalRecords(List<PersistPhysicalRecord> expStatusPersistPhysicalRecords) {
		this.expStatusPersistPhysicalRecords = expStatusPersistPhysicalRecords;
	}

	public List<PersistPhysicalRecord> getEffStatusPersistPhysicalRecords() {
		return effStatusPersistPhysicalRecords;
	}

	public void setEffStatusPersistPhysicalRecords(List<PersistPhysicalRecord> effStatusPersistPhysicalRecords) {
		this.effStatusPersistPhysicalRecords = effStatusPersistPhysicalRecords;
	}

	public boolean isContinueError() {
		return continueError;
	}

	public void setContinueError(boolean continueError) {
		this.continueError = continueError;
	}
	public String getTableInfo(){
		StringBuffer sb=new StringBuffer("");
		sb.append(" :"+this.getTableName()+":"+this.getRowkey()+":"+this.getTargetScnName()+":"+this.getTargetScnValue()
				+":requestSourceInfo:"+this.getRequestSourceRecord().getTableInfo()
				+":isContinueError:"+this.isContinueError()+":isExpire:"+isExpire()+":isStop:"+isStop()
				+":messageErr:"+this.getRequestSourceRecord().getOriMessage().getMessageErrMap().size()
				+":sourceErr:"+this.getRequestSourceRecord().getOriMessage().getMessageErrMap().size()
				+":physicalErr:"+this.getRequestSourceRecord().getOriMessage().getMessageErrMap().size()
				+":summaryErr:"+this.getRequestSourceRecord().getOriMessage().getMessageErrMap().size());
		return sb.toString();
	}
	public String getTableInfo_brief(){
		StringBuffer sb=new StringBuffer("");
		sb.append(" :"+this.getTableName()+":"+this.getRowkey()
				+":requestSourceInfo:"+this.getRequestSourceRecord().getTableInfo_brief());
		//+":"+this.getTargetScnName()+":"+this.getTargetScnValue()
		return sb.toString();
	}
	public List<PersistPhysicalRecord> getWhereLeftPersistPhysicalRecords() {
		return whereLeftPersistPhysicalRecords;
	}

	public void setWhereLeftPersistPhysicalRecords(
			List<PersistPhysicalRecord> whereLeftPersistPhysicalRecords) {
		this.whereLeftPersistPhysicalRecords = whereLeftPersistPhysicalRecords;
	}

	public boolean isHasWhereFaseAndLeft() {
		return hasWhereFaseAndLeft;
	}

	public void setHasWhereFaseAndLeft(boolean hasWhereFaseAndLeft) {
		this.hasWhereFaseAndLeft = hasWhereFaseAndLeft;
	}

	public Set<String> getWhereFailSourceAlias() {
		return whereFailSourceAlias;
	}

	public void setWhereFailSourceAlias(Set<String> whereFailSourceAlias) {
		this.whereFailSourceAlias = whereFailSourceAlias;
	}
	
	public void addWhereFailSourceAlia(String sourceAlias){
		this.whereFailSourceAlias.add(sourceAlias);
	}
	
	public boolean whereIsFail(String sourceAlias){
		if(this.whereFailSourceAlias.contains(sourceAlias)){
			return true;
		}
		return false;
	}
	@Override
	public int hashCode() {
		final int prime = 31;
		int result = 1;
		result = prime * result + ((rowkey == null) ? 0 : rowkey.hashCode());
		return result;
	}
	 
	/**
	 * 添加每个别名在where条件的状态
	 * 本方法实现的过于简单没有考虑group场景，没有考虑组合字段过滤的场景 后续需要根据实际的需求进行迭代
	 * @param alias
	 * @param result
	 */
	public void addSourceAliasWhereResult(String alias,boolean result){
		String requestResult=result?"true":"false";
		String nowResult=this.sourceAliasWhereResultMap.get(alias);
		if(StringUtil.isEmpty(nowResult)){
			this.sourceAliasWhereResultMap.put(alias, requestResult);
		}
		else if(nowResult.equals("true")){
			this.sourceAliasWhereResultMap.put(alias, requestResult);
		}
	}
	/**
	 * 获取每个别名的where条件的状态
	 * @param alias
	 * @return
	 */
	public boolean getSourceAliasWhereResult(String alias){
		String nowResult=this.sourceAliasWhereResultMap.get(alias);
		if(StringUtil.isEmpty(nowResult)){
			return true;
		}
		boolean result=nowResult.equals("true")?true:false;
		return result;
	}

	public Map<String, String> getSourceAliasWhereResultMap() {
		return sourceAliasWhereResultMap;
	}
}
