package com.fulan.ods.source.config.model;

import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringHelper;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;



import java.util.HashMap;
import java.util.Map;
import java.util.TreeSet;

/**
 * 贴源层配置对象
 * @author dave
 *
 */
public final class SourceTableConfig extends BaseModel {
	
	private static final long serialVersionUID = 3234331721078335766L;
	private String sourceSystem;
	private String tableName;
	private String [] rowkeyCols;
	private String [] md5Cols;
	private SourceTableIndexConfig [] indexTables = new SourceTableIndexConfig[0];
	private PersonConfig [] persons = new PersonConfig[0];
	private Map<String,SourceTableIndexConfig> indexKeyMap = new HashMap<String,SourceTableIndexConfig>();
	private Map<String,String> keyIndexMap = new HashMap<String,String>();
	private Map<String,SourceTableIndexConfig> indexMap = new HashMap<>();

	public String getTableName() {
		return tableName;
	}
	public void setTableName(String tableName) {
		this.tableName = tableName;
	}
	public String getSourceSystem() {
		return sourceSystem;
	}
	public void setSourceSystem(String sourceSystem) {
		this.sourceSystem = sourceSystem;
	}
	public String[] getRowkeyCols() {
		return rowkeyCols;
	}
	public void setRowkeyCols(String[] rowkeyCols) {
		this.rowkeyCols = rowkeyCols;
	}
	public String[] getMd5Cols() {
		return md5Cols;
	}
	public void setMd5Cols(String[] md5Cols) {
		this.md5Cols = md5Cols;
	}
	public SourceTableIndexConfig[] getIndexTables() {
		return indexTables;
	}
	public void setIndexTables(SourceTableIndexConfig[] indexTables) {
		this.indexTables = indexTables;
		for(SourceTableIndexConfig item:indexTables){
			indexKeyMap.put(item.getAlias(), item);
			keyIndexMap.put(item.getKeyStringOrderByAscii(), item.getAlias());
			
			indexMap.put(item.getAlias(), item);
		}
		
	}
	public PersonConfig[] getPersons() {
		return persons;
	}
	public void setPersons(PersonConfig[] persons) {
		this.persons = persons;
	}
	/**
	 * 使用列名获取别名
	 * @param keyCols
	 * @return
	 */
	public String getIndexAlias(String [] keyCols){
		if(keyCols == null || keyCols.length<1){
			return "";
		}
		TreeSet<String> set = new TreeSet<>();
		for(String col:keyCols){
			set.add(col);
		}
		
		String key= StringHelper.join(set.iterator(), "_");
		return this.keyIndexMap.get(key);
	}
	
	public SourceTableIndexConfig getIndexConfig(String indexAlias){
		if(StringHelper.isBlank(indexAlias)){
			return null;
		}
		return this.indexMap.get(indexAlias);
	}

	/**
	 * 判断形参是否为source配置的主键字段集合
	 * @param keys 字段名字集合
	 * @return true --> 形参是source的主键字段集合
	 * wz
	 */
	public boolean isRowkey(String [] keys){
		if (keys == null || keys.length < 1 || keys.length != this.getRowkeyCols().length) {
			return false;
		}
		boolean result = true;
		TreeSet<String> set = new TreeSet<String>();
		for(String col:this.rowkeyCols){
			set.add(col);
		}
		
		TreeSet<String> set1 = new TreeSet<String>();
		for(String col:keys){
			set1.add(col);
		}
		
		String [] compareArray = new String[keys.length];
		set1.toArray(compareArray);
		String [] rowkeyArray = new String[keys.length];
		set.toArray(rowkeyArray);
		
		for(int i=0;i<compareArray.length;i++){
			if(StringHelper.isBlank(compareArray[i])){
				return false;
			}
			result = result && rowkeyArray[i].equals(compareArray[i]);
		}
		return result;
	}
	
	
	public boolean isKey(String [] keyCols){
		if (keyCols == null || keyCols.length < 1){
			return false;
		}
		if(this.isRowkey(keyCols)){
			return true;
		}
		SourceTableIndexConfig index = this.getIndexConfig(this.getIndexAlias(keyCols));
		if(index != null){
			return index.isUnique();
		}else{
			logger.error("use columns ["+StringHelper.join(keyCols, ",")
			   +"] not find index by table "+ this.getSourceSystem()+"."+ this.getTableName() );
			return false;
		}
	}

	public static void main(String[] args) {
		SourceTableConfig config = SourceTableConfigCache.getSourceTableConfig("SYS0021", "RISKCON");
		PrintLogUtil.println(config.isKey(new String[]{"classcode","policyno"}));
	}
	
}
