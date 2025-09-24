package com.fulan.ods.source.dao.impl;


import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.fulan.hbase.dao.HbaseOperation;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.filter.CompareFilter.CompareOp;
import org.apache.hadoop.hbase.filter.FilterList;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.hbase.dao.impl.DaoCompareOp;
import com.fulan.ods.dao.IOdsDao;
import com.fulan.ods.enumeration.TableTypeEnum;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.util.CreateRowkey;

public class SourceHBaseDaoImpl extends BaseHBaseDaoImpl implements IOdsDao{

	private static final long serialVersionUID = -1773327393310580032L;
	/**
	 * 回退在库index
	 * @param persistSourceRecord 在库数据对应的source
	 * @param ttl 数据的有效时间
	 * @return 回退结果标记 true-->回退成功 false-->回退失败
	 * wz
	 */
	@Deprecated
	@Override
	public  boolean saveFallbackIndex(PersistSourceRecord persistSourceRecord,Long ttl) {
		//当有回退对象生成且在库数据存在的情况下进行回退
		boolean result = false;
		if (persistSourceRecord == null){
			return result;
		}
		String putTableName =persistSourceRecord.getIndexHBaseTableName();
		boolean isExists = isExists(putTableName,persistSourceRecord.getRowkey());

		if(isExists!=false){
			result=this.checkAndDelete(putTableName, persistSourceRecord.getRowkey(), Constants.SCN, persistSourceRecord.getColVal(Constants.SCN), DaoCompareOp.GREATER_OR_EQUAL.getValue());
		}else {
			result = true;
		}
		return result;
	}

	//@Override
	public boolean saveSourceRecord(SourceRecord requestSourceRecord,PersistSourceRecord saveSourceRecord) {
		boolean flag=false;
		if(requestSourceRecord.isExistKeyfields()==false){
			/**
			 * 如果没有关键字段 执行checkAndUpate 请求scn>=在库scn
			 */
			flag=this.checkAndUpdate(saveSourceRecord.getHBaseTableName(), saveSourceRecord.getRowkey(), saveSourceRecord.getPrepareSaveColsMap(), Constants.SCN, requestSourceRecord.getScn(), DaoCompareOp.GREATER_OR_EQUAL.getValue());
			if(flag==false){
				flag=this.checkAndInsert(saveSourceRecord.getHBaseTableName(), saveSourceRecord.getRowkey(), saveSourceRecord.getPrepareSaveColsMap(), Constants.SCN);
			}
		}
		else if(requestSourceRecord.getSaveSourceRecordCompareScnValue().equals("")){
			/**
			 * 表示在回退操作时 在库的数据不存在
			 */
			flag=this.checkAndInsert(saveSourceRecord.getHBaseTableName(), saveSourceRecord.getRowkey(), saveSourceRecord.getPrepareSaveColsMap(), Constants.SCN);
		}
		else {
			/**
			 * 表示回退操作时 在库的数据存在，那么保存时严格校验数据是否发生变化
			 */
			flag=this.checkAndUpdate(saveSourceRecord.getHBaseTableName(), saveSourceRecord.getRowkey(), saveSourceRecord.getPrepareSaveColsMap(), Constants.SCN, requestSourceRecord.getSaveSourceRecordCompareScnValue(), DaoCompareOp.EQUAL.getValue());
		}
		
		return flag;
	}
	 
	/**
	 * 修改index的值
	 * @param sourceIndex 待保存的数据
	 * @param daoCompareOp SCN号比较的依据
	 * @param ttl 数据修改时间
	 * @return
	 */
	public boolean updateSourceIndex(PersistSourceRecord sourceIndex,DaoCompareOp daoCompareOp,Long ttl){

		//PrintLogUtil.printTrack();
		boolean flag=this.checkAndUpdate(sourceIndex.getIndexHBaseTableName(),
				Constants.HBASE_TABLES_FAMILY,sourceIndex.getRowkey(),
				sourceIndex.getIndexSaveColsMap(),
				Constants.SCN,
				sourceIndex.getScn(),
				daoCompareOp.getValue(),
				ttl);
		//PrintLogUtil.println("--XXXXXXXXXXXXX-FK1-"+flag);
		if(flag == false){
			flag= this.checkAndInsert(sourceIndex.getIndexHBaseTableName(),
					sourceIndex.getRowkey(),
					sourceIndex.getIndexSaveColsMap(),
					Constants.SCN);
			//PrintLogUtil.println("--XXXXXXXXXXXXX-FK2-"+flag);
		}
		if(flag==false){
			Map<String, String> indbMap=this.getRowMap(sourceIndex.getIndexHBaseTableName(), sourceIndex.getRowkey());
			if(indbMap!=null){
				String indbScn=indbMap.get(Constants.SCN);
				if(!StringUtil.isEmpty(indbScn)&&indbScn.compareTo(sourceIndex.getScn())>0){
					return true;
				}
			}
		}
		
//		boolean flag= this.checkAndInsert(sourceIndex.getIndexHBaseTableName(),
//				sourceIndex.getRowkey(),
//				sourceIndex.getIndexSaveColsMap(),
//				Constants.SCN);
//		if(flag == false){
//			flag= this.checkAndUpdate(sourceIndex.getIndexHBaseTableName(),
//					Constants.HBASE_TABLES_FAMILY,sourceIndex.getRowkey(),
//					sourceIndex.getIndexSaveColsMap(),
//					Constants.SCN,
//					sourceIndex.getScn(),
//					daoCompareOp.getValue(),
//					ttl);
//		}
		return flag;
	}
	/**
	 * 保存index的值
	 * @param sourceIndex
	 * @param ttl
	 * @return
	 */
	public boolean insertSourceIndex(PersistSourceRecord sourceIndex,Long ttl){
		boolean flag=this.checkAndInsert(sourceIndex.getIndexHBaseTableName(), Constants.HBASE_TABLES_FAMILY, sourceIndex.getRowkey(), sourceIndex.getPrepareSaveColsMap(), Constants.SCN, ttl);
		if(flag==false){
			String scn=sourceIndex.getPrepareSaveColsMap().get(Constants.SCN);
			flag=this.checkAndUpdate(sourceIndex.getIndexHBaseTableName(), sourceIndex.getRowkey(), sourceIndex.getPrepareSaveColsMap(), Constants.SCN, scn, CompareOperator.GREATER_OR_EQUAL);
		}
		return flag;
	}
	/**
	 * 根据关联关系查询SourceRecord的在库数据
	 * @param systemCode 系统号
	 * @param tableName  表名
	 * @param colNames   字段名
	 * @param colValues  字段值
	 * @return
	 */
	public PersistSourceRecord findSourceByRelationColInfo(String systemCode,String tableName,String[] colNames,String[] colValues){
		String rowkey = CreateRowkey.getRowkey(systemCode, tableName,colNames,colValues);//
		Map<String, String> rowMapByRowkey = getRowMapByRowkey(Constants.SOURCE_PARTION+systemCode +Constants.SPLIC_TOPIC + tableName, rowkey);
		PersistSourceRecord persistSourceRecord = new PersistSourceRecord(systemCode,tableName,rowkey,rowMapByRowkey, TableTypeEnum.SOURCE);
		return persistSourceRecord;
	}
	/**
	 * 查询索引表
	 * @param sourceSystem 系统号
	 * @param tableName 表名
	 * @param indexAlias 索引表别名
	 * @param rowkeyPri scan的rowkey前缀
	 * @param filterList 过滤条件 可以为空
	 * @return
	 */
	public List<PersistSourceRecord> findPersitSourceRecordByIndex(String sourceSystem, String tableName,
            String indexAlias, String rowkeyPri,FilterList filterList) {
		List<PersistSourceRecord> resultList = new ArrayList<>();
		String putTableName = Constants.INDEX_PARTION +Constants.INDEX_TABLENAME_PROFIX+sourceSystem.toUpperCase() + "_" + tableName.toUpperCase()+"_"+indexAlias;
		List<Map<String, String>> mapList = this.scanDataByFilter(putTableName, rowkeyPri, 3, filterList);
		if (mapList==null||mapList.isEmpty()) {
			return resultList;
		}
		mapList.forEach(map -> {
			if (map!=null&&!map.isEmpty()) {
					String rowkey = map.get(Constants.ROW_KEY_NAME);
					PersistSourceRecord persistSourceRecord = new PersistSourceRecord(sourceSystem,tableName,rowkey, map, TableTypeEnum.SOURCE_INDEX);
					resultList.add(persistSourceRecord);
			}
		});
		return resultList;
}
}
