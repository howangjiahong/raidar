package com.fulan.dwd.model;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.constants.DwdConstants;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.ods.constants.SourceContants;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;

import org.apache.commons.lang3.StringUtils;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

public class PersistPhysicalRecord implements Serializable {
    private static final long serialVersionUID = 1L;
    private String rowkey;
    private String tableName;
    private Map<String,String> columnMap = new HashMap<String,String>();
    
    /**
     * 用来比较的SCN名称，不再数据库中实际存储
     */
    private String checkScnName;
    /**
     * 用来比较的SCN值，不再数据库中实际存储
     */
	private String checkScnVlaue;
	/**
	 * 用来进行 数据操作类型的比较，存储字段名
	 * opertype_tab_xxx
	 */
	private String checkOperationTypeName;
	/**
	 * 用来进行 数据操作类型的比较，存储字段值 0:U/I 1:D
	 */
	private String checkOperationTypeValue;
	/**
	 * 用来进行 数据版本的比较  SCN_OperationType 字段名
	 */
	private String checkScn_OperationTypeName;
	/**
	 * 用来进行 数据版本的比较  SCN_OperationType 字段值
	 */
	private String checkScn_OperationTypeValue;
	/**
	 * 用来数据比较 checkSourceRecord
	 */
	private PersistSourceRecord checkSourceRecord;
	/**
	 * 请求发起的source数据，即由那个消息触发的找关系
	 */
	private SourceRecord requestSourceRecord;
	/**
	 * 对应的SOURCE数据
	 */
	private PersistSourceRecord sourceRecord;
	
	
    /**
     * SCN号字段
     */
    protected Map<String, String> scnLockMap = new HashMap<>();
    /**
     * source_rowkey字段
     */
    protected Map<String, String> skColValsMap = new HashMap<String, String>();
    /**
     * 技术字段
     */
    protected Map<String, String> techColValsMap = new HashMap<String, String>();
    public PersistPhysicalRecord(){
    }

    /**
     *通过在库物理表数据构造持久化物理表数据
     * @param rowkey 在库物理表数据的主键
     * @param colValsMap 在库的字段集合
     *wz
     */
    public PersistPhysicalRecord(String rowkey, String tableName,Map<String, String> colValsMap) {
        this.columnMap.putAll(colValsMap);
        this.addCol(DwdConstants.ROW_KEY_NAME,rowkey);
        this.rowkey=rowkey;
    	this.tableName=tableName;
    }
    
    public Map<String, String> getColumnMap() {
        return columnMap;
    }

    public String getColumnValue(String phycialColumnName){
        String physicalColumnValue=this.columnMap.get(phycialColumnName);
        if (StringUtils.isNotBlank(physicalColumnValue)) {
            return physicalColumnValue;
        }
        return Constants.EMPTY_STR;
    }

    /**
	 * 根据系统号,源表名,别名 获取scn前缀
	 * 例子:
	 * param: SYS0003 MAX_POLICY POLICY
	 * return: scn_tab_sys0003_max_policy_policy
	 */
	public String getScnNameByTableName(String sourceSystem, String srcTableName, String alias) {
		String scnKey = Constants.SCN_LOCK_PRI + sourceSystem + SourceContants.UNDERLINE_JOIN + srcTableName
				+ SourceContants.UNDERLINE_JOIN + alias;
		return scnKey.toLowerCase();
	}
	/**
	 * 设置操作类型
	 * @param sourceSystem
	 * @param srcTableName
	 * @param alias
	 * @return
	 */
	public String getOperTypeNameByTableName(String sourceSystem, String srcTableName, String alias) {
		String scnKey = Constants.OPERTYPE_LOCK_PRI + sourceSystem + SourceContants.UNDERLINE_JOIN + srcTableName
				+ SourceContants.UNDERLINE_JOIN + alias;
		return scnKey.toLowerCase();
	}
	public String getScnAndOperTypeNameByTableName(String sourceSystem, String srcTableName, String alias) {
		String scnKey = Constants.SCN_OPERTYPE_LOCK_PRI + sourceSystem + SourceContants.UNDERLINE_JOIN + srcTableName
				+ SourceContants.UNDERLINE_JOIN + alias;
		return scnKey.toLowerCase();
	}
	/**
	 * 操作类型的原值
	 * @param sourceSystem
	 * @param srcTableName
	 * @param alias
	 * @return
	 */
	public String getOriOperTypeNameByTableName(String sourceSystem, String srcTableName, String alias) {
		String scnKey = Constants.OPERTYPE_LOCK_PRI_ORI + sourceSystem + SourceContants.UNDERLINE_JOIN + srcTableName
				+ SourceContants.UNDERLINE_JOIN + alias;
		return scnKey.toLowerCase();
	}
	/**
	 * 生成source的rowkey字段
	 * @param sourceSystem
	 * @param srcTableName
	 * @param alias
	 * @return
	 */
	public String getSourceRowkeyNameByTableName(String sourceSystem, String srcTableName, String alias) {
		String scnKey = Constants.SK_LOCK_PRI + sourceSystem + SourceContants.UNDERLINE_JOIN + srcTableName
				+ SourceContants.UNDERLINE_JOIN + alias;
		return scnKey.toLowerCase();
	}

	/**
	 * SCN好相关字段
	 * @return
	 */
	public Map<String, String> getScnLockMap() {
		return scnLockMap;
	}
	/**
	 * 添加字段到column对应的map中
	 * @param columnName
	 * @param columnValue
	 */
    public void addCol(String columnName,String columnValue){
        this.columnMap.put(columnName,columnValue);
    }
    /**
     * 提取SK对应的字段
     * @return
     */
    public Map<String, String> getSkColValsMap() {
		return skColValsMap;
	}
    /**
     * 其他待保存的技术字段
     * @return
     */
    public Map<String, String> getTechColValsMap() {
		return techColValsMap;
	}
    
	public String getRowkey() {
		return rowkey;
	}

	public void setRowkey(String rowkey) {
		this.rowkey = rowkey;
	}

	public String getTableName() {
		return tableName;
	}

	public void setTableName(String tableName) {
		this.tableName = tableName;
	}

	public String getCheckScnName() {
		return checkScnName;
	}

	public void setCheckScnName(String checkScnName) {
		this.checkScnName = checkScnName;
	}

	public String getCheckScnVlaue() {
		return checkScnVlaue;
	}

	public void setCheckScnVlaue(String checkScnVlaue) {
		this.checkScnVlaue = checkScnVlaue;
	}

	public PersistSourceRecord getCheckSourceRecord() {
		return checkSourceRecord;
	}

	public void setCheckSourceRecord(PersistSourceRecord checkSourceRecord) {
		this.checkSourceRecord = checkSourceRecord;
	}

	public void setColumnMap(Map<String, String> columnMap) {
		this.columnMap = columnMap;
	}

	public void setScnLockMap(Map<String, String> scnLockMap) {
		this.scnLockMap = scnLockMap;
	}

	public void setSkColValsMap(Map<String, String> skColValsMap) {
		this.skColValsMap = skColValsMap;
	}

	public void setTechColValsMap(Map<String, String> techColValsMap) {
		this.techColValsMap = techColValsMap;
	}
	/**
	 * 提取hbase表面
	 * @return
	 */
	public String getHBaseTableName(){
		return PhysicalTableNameUtil.getPhysicalHBaseTableName(this.tableName);
	}
	/**
	 * 从数据中提取targetScn
	 * @return
	 */
	public Map<String,String> getTargetScnMap(){
		Map<String,String> resultMap=new HashMap<String,String>();
		Map<String,String> colMaps=this.getColumnMap();
		for(String colName:colMaps.keySet()){
			if(colName.startsWith(Constants.TARGET_SCN+"_")){
				resultMap.put(colName, colMaps.get(colName));
			}
		}
		return resultMap;
	}
	/**
	 * 获取targetScn的拼接字符串
	 * @return
	 */
	public String getTargetScnString(){
		StringBuffer sb=new StringBuffer("");
		Map<String,String> targetScnMap=this.getTargetScnMap();
		if(targetScnMap==null||targetScnMap.isEmpty()){
			return sb.toString();
		}
		int i=0;
		for(String colName:targetScnMap.keySet()){
			if(i>0){
				sb.append("|");
			}
			sb.append(colName);
			sb.append(Constants.SUMMARY_DEMILITER);
			sb.append(targetScnMap.get(colName));
			i=i+1;
		}
		return sb.toString();
	}

	public SourceRecord getRequestSourceRecord() {
		return requestSourceRecord;
	}

	public void setRequestSourceRecord(SourceRecord requestSourceRecord) {
		this.requestSourceRecord = requestSourceRecord;
	}

	public PersistSourceRecord getSourceRecord() {
		return sourceRecord;
	}

	public void setSourceRecord(PersistSourceRecord sourceRecord) {
		this.sourceRecord = sourceRecord;
	}

	public String getCheckOperationTypeName() {
		return checkOperationTypeName;
	}

	public void setCheckOperationTypeName(String checkOperationTypeName) {
		this.checkOperationTypeName = checkOperationTypeName;
	}

	public String getCheckOperationTypeValue() {
		return checkOperationTypeValue;
	}

	public void setCheckOperationTypeValue(String checkOperationTypeValue) {
		this.checkOperationTypeValue = checkOperationTypeValue;
	}

	public String getCheckScn_OperationTypeName() {
		return checkScn_OperationTypeName;
	}

	public void setCheckScn_OperationTypeName(String checkScn_OperationTypeName) {
		this.checkScn_OperationTypeName = checkScn_OperationTypeName;
	}

	public String getCheckScn_OperationTypeValue() {
		return checkScn_OperationTypeValue;
	}

	public void setCheckScn_OperationTypeValue(String checkScn_OperationTypeValue) {
		this.checkScn_OperationTypeValue = checkScn_OperationTypeValue;
	}
	public String getTableInfo_brief(){
		StringBuffer sb=new StringBuffer("");
		sb.append(" :"+this.getTableName()+":"+this.getRowkey()+":"+this.getCheckScnName()+":"+this.getCheckScnVlaue());
		return sb.toString();
	}
}
