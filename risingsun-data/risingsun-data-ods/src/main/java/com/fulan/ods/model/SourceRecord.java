package com.fulan.ods.model;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.constants.SourceContants;
import com.fulan.ods.enumeration.DataTypeEnum;
import com.fulan.ods.enumeration.MessageOperType;
import com.fulan.ods.enumeration.TableTypeEnum;
import com.fulan.ods.exception.SourceErrorUtil;

import org.apache.commons.lang3.StringUtils;

import scala.Tuple2;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 贴源层数据实体
 */
public class SourceRecord extends AbstractSourceRecord {
	private String tableName;
	/**
	 * 主键
	 */
	private String rowkey;
	/**
	 * source的SCN
	 * 1、原则上此SCN等于message的SCN
	 * 2、但是回退的时候会修改此SCN，因此对此SCN进行重新设定
	 * 不提供此SCN的get方法，相关get方法在getScn中屏蔽差异
	 */
	private String sourceScn;
	/**
	 * 原始的OriginalMessage
	 */
	private OriginalMessage oriMessage;
	/**
	 * 对应oriMessage columnValues
	 */
	private Map<String, String> transferColMap = new HashMap<>();
	/**
	 * 索引对象
	 * @param oriMessage
	 */
	private Map<String, PersistSourceRecord> indexMap = new HashMap<String, PersistSourceRecord>();
	/**
	 * 待持久化的贴源数据
	 */
	private PersistSourceRecord persistSourceRecord;	
	
	/**
	 * 是否过期 false未过期，true过期
	 */
	private boolean expire = false;
	/**
	 * 设置终止性异常 true表示终止后续的流程处理
	 */
	private boolean stop=false;
	/**
	 * 存在可持续性的异常
	 */
	private boolean continueError=false;
	/**
	 * 是否衍生对象 false表示非衍生对象，true表示衍生对象，MAX等都属于衍生对象
	 */
	private boolean isDerived=false;
	/**
	 * 是否回退操作
	 * false表示非回退操作
	 * true表示回退操作
	 */
	private boolean isFallback=false;
	/**
	 * 由message的before构造的SourceRecord对象
	 */
	private SourceRecord beforeSourceRecord;
	
	/**
	 * 从数据库中获取的在库的sourceRecord数据,即oldSourceRecord
	 */
	protected PersistSourceRecord oriPersistSourceRecord;
	/**
	 * 请求的sourceRecord,当执行回退流程时此属性用来存放回退的SourceRecord是源于什么请求的SourceRecord生产
	 */
	protected SourceRecord requestSourceRecord;
	/**
	 * 主要用于max的赋值
	 */
	protected String scn;
	/**
	 * 主要用于max的赋值
	 */
	protected String priority;

	//private String maxScn;

	private int  dataStep = 0;
	/**
	 * 重投次数
	 */
	private long ct_num=0;

	private Set<Integer> dataFlow = new HashSet<Integer>();
	/**
	 * 本字段用来存储 在保存sourceRecord对象时使用什么值去执行checkAndUpdate进行赋值
	 * 原则如下：
	 * 1、如果在库的数据为空 只执行checkAndInsert，如果执行失败，执行异常重投
	 * 2、如果在库数据不为空，无论是否需要触发回退都使用在库的scn给此字段赋值，只执行checkAndUpdate 并且scn=scn,如执行失败实行异常重投
	 * yhp 2020-10-24 
	 * 此字段主要用来解决在并发场景下导致的数据无法正常回退的处理，
	 * 对保存sourceRecord加强限制，保证在回退操作判断后，在库的数据如果发生变化执行异常处理
	 */
	protected String saveSourceRecordCompareScnValue;
	/**
	 * 是否存在关键字段 true表示存在，false表示不存在
	 */
	protected boolean existKeyfields=true;

	public SourceRecord(){

	}
	
	/**
	 * 基于请求的消息对象创建SOURCE对象
	 * @param oriMessage
	 */
	public SourceRecord(OriginalMessage oriMessage){
		try
		{
			this.tableName = oriMessage.getTableName();
			this.oriMessage = oriMessage;
			this.transferColMap.putAll(this.oriMessage.getColumnValues());
			this.transferColMap.put(JsonParsingConstants.EFFECTIVE,"1");
			/**
			 * 在特殊数据标准化前保留需要标准化的原值
			 */

			Map<String,String> oriValueMap=super.backupOrigianlValue(this.oriMessage.getSourceSystem(),
					this.oriMessage.getTableName(),this.oriMessage.getColumnValues());
			transferColMap.putAll(oriValueMap);
			transferColMap.put(Constants.FALLBACK_SIGN_COLNAME, Constants.FALLBACK_SIGN_0);
			/**
			 *
			 * 数据标准化处理
			 */
			this.standardizationValue(this.oriMessage.getSourceSystem(),this.oriMessage.getTableName(),this.transferColMap);
			/**
			 * 设置rowkey
			 */
			this.rowkey=this.createRowkey(this.oriMessage.getSourceSystem(),this.oriMessage.getTableName(), this.transferColMap);
			if(StringUtil.isEmpty(this.rowkey)){
				this.stop=true;
				String[] arr={
						oriMessage.getTableName(),
						oriMessage.getRowkey()
				};
				SourceErrorUtil.setSourceErrorCode_Stop(oriMessage, "createSourceRecord", "SOURCE-ERROR-1001", arr, null, "");
				return;
			}
			/**
			 * 创建索引数据
			 */
			indexMap=this.createIndex(this, this.transferColMap);
			/**
			 * 创建待持久化的对象
			 */
			generatorPersistSourceRecord();
			/**
			 * 创建before对应的Source数据
			 */
			beforeSourceRecord=new SourceRecord(this.oriMessage,SourceContants.CREATE_BEFORE_OBJECT);
		}
		catch(Exception ex){
			this.stop=true;
			String[] arr={
					oriMessage.getTableName(),
					oriMessage.getRowkey()
			};
			SourceErrorUtil.setSourceErrorCode_Stop(oriMessage, "createSourceRecord", "SOURCE-ERROR-1000", arr, ex, "");
		}
	}
	/**
	 * 基于OrigianlMessage的before创建soureRecord对象
	 */
	public SourceRecord(OriginalMessage oriMessage,String beforeSign){
		try
		{
			if(StringUtil.isEmpty(beforeSign)){
				return;
			}
			if(!beforeSign.equals(SourceContants.CREATE_BEFORE_OBJECT)){
				return;
			}
			if(!oriMessage.hasBefore()){
				return;
			}
			this.tableName = oriMessage.getTableName();
			this.oriMessage = oriMessage;
			this.transferColMap.putAll(this.oriMessage.getBeforeColumnValues());
			/**
			 * 在特殊数据标准化前保留需要标准化的原值
			 */
			this.backupOrigianlValue(this.oriMessage.getSourceSystem(),this.oriMessage.getTableName(),this.transferColMap);
			/**
			 * 数据标准化处理
			 */
			Map<String,String> afterStandardValueMap=this.standardizationValue(this.oriMessage.getSourceSystem(),
					this.oriMessage.getTableName(),this.oriMessage.getBeforeColumnValues());
			transferColMap.putAll(afterStandardValueMap);
			/**
			 * 设置rowkey
			 */
			this.rowkey=this.createRowkey(this.oriMessage.getSourceSystem(),this.oriMessage.getTableName(), this.transferColMap);
			this.transferColMap.put(JsonParsingConstants.SOURCE_KEY, this.rowkey);
			/**
			 * 创建索引数据
			 */
			indexMap=this.createIndex(this, this.transferColMap);
			/**
			 * 创建待持久化的对象
			 */
			generatorPersistSourceRecord();
		}
		catch(Exception ex){
			this.stop=true;
			String[] arr={
					oriMessage.getTableName(),
					oriMessage.getRowkey()
			};
			SourceErrorUtil.setSourceErrorCode_Stop(oriMessage, "createBeforeSourceRecord", "SOURCE-ERROR-1023-0", arr, ex, "");
		}
	}
	/**
	 * 生成回退的SourceRecord对象
	 * 1、采用在库的oriSourceRecord 生产一个回退的SourceRecord对象
	 * 2、采用当前请求的json作为OriginalMessage的JSON如果发生异常则投递当前请求的JSON
	 * @param indbRecord
	 * @param requestRecord 
	 * YHP 2020-11-02标记作废 请使用createFallbackSourceRecord方法
	 */
	@Deprecated
	public SourceRecord(PersistSourceRecord indbRecord,SourceRecord requestRecord){
		if(indbRecord==null){
			return;
		}
		Map<String,String> oldMap=indbRecord.getPrepareSaveColsMap();
		oldMap.put(JsonParsingConstants.OPERATION_TYPE, "D");
		OriginalMessage oriMessage=new OriginalMessage(indbRecord.getPrepareSaveColsMap(),requestRecord.getOriMessageJson());
		this.oriMessage=oriMessage;
		this.persistSourceRecord=indbRecord;
		this.transferColMap.putAll(oldMap);
		this.tableName=indbRecord.getTableName();
		if(StringUtil.isEmpty(this.tableName)){
			this.tableName=requestRecord.getTableName();
		}
		/**
		 * 设置rowkey
		 */
		this.rowkey=this.createRowkey(requestRecord.getSourceSystem(),requestRecord.getTableName(), this.transferColMap);
		this.transferColMap.put(JsonParsingConstants.SOURCE_KEY, this.rowkey);
		/**
		 * 创建索引数据
		 */
		indexMap=this.createIndex(requestRecord, this.transferColMap);
	}
	/**
	 * 创建回退对象
	 * 基于在库的数据和请求的source数据创建一个sourceRecord对象
	 * @param requestRecord 请求的数
	 * @param indbRecord 在库的数据
	 * @return
	 */
	public static SourceRecord createFallbackSourceRecord(SourceRecord requestRecord,PersistSourceRecord indbRecord){
		if(indbRecord==null){
			return null;
		}
		if(requestRecord==null){
			return null;
		}
		SourceRecord sourceRecord=new SourceRecord();
		
		OriginalMessage oriMessage=new OriginalMessage(indbRecord.getPrepareSaveColsMap(),requestRecord.getOriMessageJson());
		sourceRecord.setOriMessage(oriMessage);
		sourceRecord.setPersistSourceRecord(indbRecord);
		sourceRecord.setTransferColMap(indbRecord.getPrepareSaveColsMap());
		sourceRecord.setRowkey(sourceRecord.createRowkey(requestRecord.getSourceSystem(), requestRecord.getTableName(), indbRecord.getPrepareSaveColsMap()));
		sourceRecord.getTransferColMap().put(JsonParsingConstants.SOURCE_KEY, indbRecord.getRowkey());
		sourceRecord.setTableName(indbRecord.getTableName());
		sourceRecord.setPriority(indbRecord.getPriority());
		sourceRecord.setScn(indbRecord.getScn());
		sourceRecord.getTransferColMap().put(JsonParsingConstants.OPERATION_TYPE, "D");
		/**
		 * 创建索引数据
		 */
		sourceRecord.setIndexMap(sourceRecord.createIndex(indbRecord.getSourceSystem(), indbRecord.getTableName(),indbRecord.getRowkey(),indbRecord.getPrepareSaveColsMap()));
		return sourceRecord;
	}
	/**
	 * 根据原始的sourceRecord创建maxSourceRecord
	 * @param maxTableName  max的表名
	 * @param scnInfo
	 * @return
	 */
	public SourceRecord createMaxSource(String maxTableName, Tuple2<String, String> scnInfo){
		SourceRecord maxRecord=new SourceRecord();
		maxRecord.setOriMessage(this.getOriMessage());
		maxRecord.setTableName(maxTableName);
		maxRecord.setRequestSourceRecord(this);
		maxRecord.setTransferColMap(this.getTransferColMap());
		maxRecord.getTransferColMap().put(JsonParsingConstants.TABLE,maxTableName);
		maxRecord.setRowkey(createRowkey(maxRecord.getSourceSystem(), maxRecord.getTableName(), maxRecord.getTransferColMap()));
		if(StringUtil.isEmpty(maxRecord.getRowkey())){
			maxRecord.stop=true;
			return null;
		}
		String scn=scnInfo._2;
		String priority=scnInfo._1;
		/**
		 * 设置scn
		 */
		maxRecord.setScn(scn);
		maxRecord.setPriority(priority);
		maxRecord.setTransferColMap(Constants.SCN, scn);
		maxRecord.setTransferColMap(Constants.PRIORITY, priority);
		/**
		 * 设置source_key source_scn
		 */
		maxRecord.setTransferColMap(Constants.MAX_SOURCE_KEY, this.getRowkey());
		maxRecord.setTransferColMap(Constants.MAX_SOURCE_SCN, this.getScn());
		maxRecord.setTransferColMap(Constants.MAX_SOURCE_TABLE, this.getSourceSystem()+"_"+this.getTableName());
		/**
		 * 创建索引
		 */
		Map<String,PersistSourceRecord> indexMap=maxRecord.createIndex(maxRecord, maxRecord.getTransferColMap());
		maxRecord.setIndexMap(indexMap);
		
		/**
		 * 生成持久化数据
		 */
		maxRecord.generatorPersistSourceRecord();
		/**
		 * 给源数据设置max的主键和scn
		 */
		String s_max_key=maxTableName.toLowerCase()+"_key";
		String s_max_scn=maxTableName.toLowerCase()+"_scn";
		this.transferColMap.put(s_max_key, maxRecord.getRowkey());
		this.transferColMap.put(s_max_scn, maxRecord.getScn());
		this.persistSourceRecord.addColVal(s_max_key, maxRecord.getRowkey());
		this.persistSourceRecord.addColVal(s_max_scn, maxRecord.getScn());
		return maxRecord;
	}
    /***
     * @Author Yunxuan.Fan
     * @Description //手动初始化Index
     * @Date 13:56 2021/2/19
     * @Param []
     * @return void
     **/
	public void initIndex(){
		this.indexMap = this.createIndex(this, this.transferColMap);
	}
	/**
	 * 生成持久化数据
	 */
	public void generatorPersistSourceRecord() {
		this.persistSourceRecord = new PersistSourceRecord(this);
	}
	
	/**
	 * 提取此数据对应的在库的数据
	 * YHP 2020-10-22 00:41 修改
	 * 实时获取在库的数据
	 */
	public PersistSourceRecord getPersistSourceRecordInDb() {
		Map<String, String> transMap = this.queryInDBDataInfo(this.getSourceSystem(), this.getTableName(), this.getRowkey());
		if (transMap==null||transMap.isEmpty()) {
			return null;
		}
		this.oriPersistSourceRecord = new PersistSourceRecord(this.getSourceSystem(),this.getTableName(),this.rowkey,transMap, TableTypeEnum.SOURCE);
//		if(this.oriPersistSourceRecord==null) {
//			Map<String, String> transMap = this.queryInDBDataInfo(this.getSourceSystem(), this.getTableName(), this.getRowkey());
//			if (transMap==null||transMap.isEmpty()) {
//				return null;
//			}
//			this.oriPersistSourceRecord = new PersistSourceRecord(this.getSourceSystem(),this.getTableName(),this.rowkey,transMap, TableTypeEnum.SOURCE);
//		}
		return this.oriPersistSourceRecord;
	}
	public Map<String, String> getTransferColMap() {
		return transferColMap;
	}
	public void setTransferColMap(String key,String value){
		this.transferColMap.put(key, value);

	}
	public String getRowkey() {
		return rowkey;
	}
	public void setRowkey(String rowkey) {
		this.rowkey = rowkey;
	}
	public OriginalMessage getOriMessage() {
		return oriMessage;
	}
	public void setOriMessage(OriginalMessage oriMessage) {
		this.oriMessage = oriMessage;
	}
	public Map<String, PersistSourceRecord> getIndexMap() {
		return indexMap;
	}
	public void setIndexMap(Map<String, PersistSourceRecord> indexMap) {
		this.indexMap = indexMap;
	}
	public PersistSourceRecord getPersistSourceRecord() {
		return persistSourceRecord;
	}
	public void setPersistSourceRecord(PersistSourceRecord persistSourceRecord) {
		this.persistSourceRecord = persistSourceRecord;
	}
	public boolean isExpire() {
		return expire;
	}
	public void setExpire(boolean expire) {
		this.expire = expire;
	}
	public boolean isStop() {
		return stop;
	}
	public void setStop(boolean stop) {
		this.stop = stop;
	}
	public boolean isContinueError() {
		return continueError;
	}
	public void setContinueError(boolean continueError) {
		this.continueError = continueError;
	}
	public void setTransferColMap(Map<String, String> transferColMap) {
		this.transferColMap = transferColMap;
	}
	
	public String getSourceSystem(){
		return this.oriMessage.getSourceSystem();
	}
	
	public String getTableName(){
		return this.tableName;
	}
	 
	public String getOriMessageJson(){
		return this.oriMessage.getOriMessageJson();
	}
	public String getColumnValue(String colName) {
		String val = this.transferColMap.get(colName);
		if (val == null) {
			val = "";
		}
		return val;
	}
	
	public String[] getColumnValues(String[] cols) {
		String[] result = new String[cols.length];
		int i = 0;
		for (String col : cols) {
			result[i++] = this.getColumnValue(col);
		}
		return result;
	}
	/**
	 * 返回操作类型
	 * @return
	 */
	public MessageOperType getOperationType(){
		return oriMessage.getOperationType();
	}
	/**
	 * 返回操作类型的字符串
	 * @return
	 */
	public String getOperationTypeValue(){
		return oriMessage.getOperationType().getValue();
	}
	public boolean isDerived() {
		return isDerived;
	}
	public void setDerived(boolean isDerived) {
		this.isDerived = isDerived;
	}
	public SourceRecord getBeforeSourceRecord() {
		return beforeSourceRecord;
	}
	public void setSourceScn(String sourceScn) {
		this.sourceScn = sourceScn;
	}
	public String getScn() {
		if (StringUtils.isEmpty(this.scn)) {
			if (this.oriMessage.getScn() == null) {
				return "";
			}else{
				return this.oriMessage.getScn();
			}
		}else{
			return this.scn;
		}
	}
	public SourceRecord getRequestSourceRecord() {
		return requestSourceRecord;
	}
	public void setRequestSourceRecord(SourceRecord requestSourceRecord) {
		this.requestSourceRecord = requestSourceRecord;
	}

//	public String getMaxScn() {
//		return maxScn;
//	}
//
//	public void setMaxScn(String maxScn) {
//		this.maxScn = maxScn;
//	}

	public MessageOperType getOperType(String operType){
		return MessageOperType.getOperTypeByValue(operType);
	}

	public MessageOperType getOperType(){
		return this.getOriMessage().getOperationType();
	}

	public int getDataStep() {
		return dataStep;
	}

	public void setDataStep(int dataStep) {
		this.dataStep = dataStep;
		this.dataFlow.add(dataStep);
	}

	public Set<Integer> getDataFlow(){
        return this.dataFlow;
	}
	
	public String getHBaseTableName(){
		String tableName=Constants.SOURCE_PARTION + this.getSourceSystem().toUpperCase() +
				Constants.SPLIC_TOPIC +this.getTableName();
		return tableName;
	}
	public boolean isFallback() {
		return isFallback;
	}
	public void setFallback(boolean isFallback) {
		this.isFallback = isFallback;
	}
	public String getSourceScn() {
		return sourceScn;
	}
	public void setTableName(String tableName) {
		this.tableName = tableName;
	}
	public String getPriority() {
		if(StringUtil.isEmpty(this.priority)){
			return this.oriMessage.getPriority();
		}
		return this.priority;
	}
	public void setPriority(String priority) {
		this.priority = priority;
	}
	public void setScn(String scn) {
		this.scn = scn;
	}

	public long getCt_num() {
		return ct_num;
	}

	public void setCt_num(long ct_num) {
		this.ct_num = ct_num;
	}
	public String getTableInfo(){
		StringBuffer sb=new StringBuffer("");
		sb.append(" :"+this.getTableName()+":"+this.getRowkey()+":"+this.getScn()+":"+this.getOperationTypeValue()
				+":isExpire="+isExpire()+":isStop="+isStop()+":isContinue="+isContinueError()
				+":messageErr="+oriMessage.getMessageErrNum()
				+":sourceErr="+oriMessage.getSourceErrMap().size()
				+":physicalErr="+oriMessage.getPhysicalErrMap().size()
				+":summaryErr="+oriMessage.getSummaryErrMap().size());
		return sb.toString();
	}
	
	public String getTableInfo_brief(){
		StringBuffer sb=new StringBuffer("");
		sb.append(" :"+this.getTableName()+":"+this.getRowkey()+":"+this.getScn());
		return sb.toString();
	}

	public String getSaveSourceRecordCompareScnValue() {
		if(StringUtil.isEmpty(saveSourceRecordCompareScnValue)){
			return "";
		}
		return saveSourceRecordCompareScnValue;
	}

	public void setSaveSourceRecordCompareScnValue(
			String saveSourceRecordCompareScnValue) {
		this.saveSourceRecordCompareScnValue = saveSourceRecordCompareScnValue;
	}

	public boolean isExistKeyfields() {
		return existKeyfields;
	}

	public void setExistKeyfields(boolean existKeyfields) {
		this.existKeyfields = existKeyfields;
	}
}
