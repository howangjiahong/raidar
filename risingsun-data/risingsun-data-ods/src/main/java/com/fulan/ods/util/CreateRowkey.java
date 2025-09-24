package com.fulan.ods.util;

import java.util.HashMap;
import java.util.Map;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringHelper;

import org.apache.commons.lang3.StringUtils;

import com.fulan.ods.constants.SourceContants;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;

public class CreateRowkey {
//    public static String createRowkey(String[] md5ColumnValues,String[] columnValues){
//        String md5Pri = Md5Utils.md5(StringUtils.join(md5ColumnValues, Constants.EMPTY_STR)).substring(0, 6);
//        String rowkey = StringUtils.join(columnValues, Constants.ROWKEY_DEMILITER);
//        return md5Pri + Constants.ROWKEY_DEMILITER + rowkey;
//    }
    /**
     * 创建source表rowkey的原值 无MD5码
     * @param sourceSystem 系统号
     * @param tableName  表名
     * @param colVals 字段名
     * @return
     */
    public static String getOriRowkey(String sourceSystem,String tableName,Map<String,String> colVals){
		SourceTableConfig tableConfig = SourceTableConfigCache.getSourceTableConfig(sourceSystem, tableName);
		return StringHelper.join(getColumnValues(tableConfig.getRowkeyCols(),colVals), SourceContants.ROWKEY_SEP);
	}
    /**
     * 生产rowkey
     * @param sourceSystem
     * @param tableName
     * @param colNames
     * @param colVals
     * @return
     */
    public static String getRowkey(String sourceSystem,String tableName,String[] colNames,String [] colVals){
    	Map<String,String> rowkeyColVals = new HashMap<String,String>();
		for(int i=0;i<colNames.length;i++){
			rowkeyColVals.put(colNames[i], colVals[i]);
		}
		return getRowkey(sourceSystem,tableName,rowkeyColVals);
    }
	/**
	 * 创建source表的rowkey
	 * @param sourceSystem
	 * @param tableName
	 * @param colVals
	 * @return
	 */
	public static String getRowkey(String sourceSystem,String tableName,Map<String,String> colVals){
		SourceTableConfig tableConfig = SourceTableConfigCache.getSourceTableConfig(sourceSystem, tableName);
		String [] md5ColVals = getColumnValues(tableConfig.getMd5Cols(),colVals);
		String md5Pri = Md5Utils.md5(StringHelper.join(md5ColVals, "")).substring(0,6);
		return md5Pri+SourceContants.ROWKEY_SEP+getOriRowkey(sourceSystem,tableName,colVals);
	}
	
	public static String getIndexOriRowkey(String sourceSystem,String tableName,String indexAlias,String [] vals){
		return null;
	}
	/**
	 * 创建索引表的rowkey
	 * @param sourceSystem
	 * @param tableName
	 * @param indexAlias
	 * @param colNames
	 * @param colVals
	 * @return
	 */
	public static String getIndexRowkey(String sourceSystem,String tableName,String indexAlias,
			String [] colNames,String [] colVals){
		SourceTableConfig table = SourceTableConfigCache.getSourceTableConfig(sourceSystem, tableName);
		Map<String,String> hashMap = new HashMap<String,String>();
		
		for(int i=0;i<colNames.length;i++){
			hashMap.put(colNames[i], colVals[i]);
		}
		String [] md5Cols = table.getIndexConfig(indexAlias).getMd5Cols();
		String [] md5ColVals = getColumnValues(md5Cols,hashMap);
		String md5Pri = Md5Utils.md5(StringHelper.join(md5ColVals, "")).substring(0,6);
		String [] indexColVals = getColumnValues(table.getIndexConfig(indexAlias).getKeyCols(),hashMap);
		String oriRowkey = StringHelper.join(indexColVals, SourceContants.ROWKEY_SEP);
		return md5Pri+SourceContants.ROWKEY_SEP+oriRowkey;
	}
	
	public static String getOriRowkey(String sourceSystem,String tableName,String [] colVals){
		SourceTableConfig tableConfig = SourceTableConfigCache.getSourceTableConfig(sourceSystem, tableName);
		if(colVals == null || colVals.length == 0 || colVals.length != tableConfig.getRowkeyCols().length){
			PrintLogUtil.printErr("rowkey values length error");
			return "";
		}
		
		Map<String,String> colValsMap = new HashMap<>();
		for(int i=0;i<colVals.length;i++){
			colValsMap.put(tableConfig.getRowkeyCols()[i], colVals[i]);
		}
		return getOriRowkey(sourceSystem,tableName,colValsMap);
	}
	
	private static String [] getColumnValues(String [] keys,Map<String,String> colVals){
		String[] result = new String[keys.length];
		int i = 0;
		for (String col : keys) {
			result[i++] = colVals.get(col);
		}
		return result;
	}
}
