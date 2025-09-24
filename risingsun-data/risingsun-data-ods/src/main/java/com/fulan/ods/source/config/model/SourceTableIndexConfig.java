package com.fulan.ods.source.config.model;



import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.StringHelper;

import java.util.TreeSet;

public final class SourceTableIndexConfig extends BaseModel {

	private static final long serialVersionUID = -4314132633486953116L;
	private String alias;
	private String tableName;
	private boolean isUnique;
	private String[] keyCols;
	private String[] md5Cols;
	private String[] cols;
	private String[] notnullCols = new String[0];
	
	public String[] getNotnullCols() {
		return notnullCols;
	}

	public void setNotnullCols(String[] notnullCols) {
		this.notnullCols = notnullCols;
	}

	public String getAlias() {
		return alias;
	}

	public void setAlias(String alias) {
		this.alias = alias;
	}

	public boolean isUnique() {
		return isUnique;
	}

	public void setUnique(boolean isUnique) {
		this.isUnique = isUnique;
	}

	public String[] getKeyCols() {
		return keyCols;
	}

	public void setKeyCols(String[] keyCols) {
		this.keyCols = keyCols;
	}

	public String[] getMd5Cols() {
		return md5Cols;
	}

	public void setMd5Cols(String[] md5Cols) {
		this.md5Cols = md5Cols;
	}

	public String getKeyStringOrderByAscii() {
		TreeSet<String> set = new TreeSet<String>();
		for (String col : keyCols) {
			set.add(col);
		}

		return StringHelper.join(set.iterator(), "_");
	}

	/**
	 * 取得 tableName
	 * 
	 * @return tableName
	 */
	public String getTableName() {
		return tableName;
	}

	/**
	 * 设定 tableName
	 * 
	 * @param tableName
	 * 
	 */
	public void setTableName(String tableName) {
		this.tableName = tableName;
	}

	/**
	 * 取得 cols
	 * 
	 * @return cols
	 */
	public String[] getCols() {
		return cols;
	}

	/**
	 * 设定 cols
	 * 
	 * @param cols
	 * 
	 */
	public void setCols(String[] cols) {
		this.cols = cols;
	}
}
