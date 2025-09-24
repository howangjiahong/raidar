package com.fulan.ods.rollback.service.impl;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.SystemUtil;
import com.fulan.hbase.dao.impl.DaoCompareOp;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.dao.IOdsDao;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.source.config.model.SourceTableIndexConfig;
import com.fulan.ods.source.dao.impl.SourceHBaseDaoImpl;

public abstract class AbstractSourceFallbackService implements ISourceFallbackService{

	private static final long serialVersionUID = 6325904457346020510L;
	protected IOdsDao odsDao;
	public AbstractSourceFallbackService(){
		odsDao=new SourceHBaseDaoImpl();
	}
	/**
	 * 获取ods层配置的关键字段，主要读取SYS00XX_SOURCE_CONFIG配置文件
	 * 提取SOURCE表的KEY和SOURCE_INDEX表的KEY
	 * 这里暂时不提取 CUST的三要素(后续需要扩展)
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @return 关键字段集合
	 */
	protected Set<String> getSourceConfigKeyField(String sysCode,String tableName){
		Set<String> resultSet = new HashSet<String>();
		if (StringUtils.isBlank(sysCode) || StringUtils.isBlank(tableName)) {
			return resultSet;
		}
		SourceTableConfig sourceTableConfig = SourceTableConfigCache.getSourceTableConfig(sysCode, tableName);
		if (sourceTableConfig == null || sourceTableConfig.getTableName().isEmpty()) {
			return resultSet;
		}
		/**
		 * 主键
		 */
		resultSet.addAll(getRowKey(sysCode, tableName,sourceTableConfig));
		/**
		 * 索引
		 */
		for (List<String> indexs:getIndexKey(sysCode, tableName,sourceTableConfig).values()) {
			resultSet.addAll(indexs);
		}
		return resultSet;
	}
	/**
	 * 读取外部配置文件中定义的关键字段
	 * @param sysCode
	 * @param tableName
	 * @return
	 */
	protected Set<String> getSystemConfigKeyField(String sysCode,String tableName){
		Set<String> keyFieldSet = new HashSet<>();
		Properties properties = SystemUtil.getKeyFieldSysConfig();
		if (properties == null) {
			return keyFieldSet;
		}
		String keyField = properties.getProperty(tableName);
		if (StringUtils.isNotBlank(keyField)) {
			if (!keyField.contains(",")) {
				keyFieldSet.add(keyField);
			} else {
				String[] keyFields = keyField.split(",");
				keyFieldSet.addAll(Arrays.asList(keyFields));
			}
		}
		return keyFieldSet;
	}
	
	/**
	 * 获取source配置中索引的主键字段
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @param sourceTableConfig source表配置
	 * @return Map<String, List<String>> Key-->source表名,例如:SYS0003_POLICY; List<String>-->主键字段集合
	 * wz
	 */
	private Map<String, List<String>> getIndexKey(String sysCode, String tableName,SourceTableConfig sourceTableConfig) {
		Map<String, List<String>> indexMap = new HashMap<>();
		for (SourceTableIndexConfig sourceTableIndexConfig : sourceTableConfig.getIndexTables()) {
			String alias = sysCode + Constants.SPLIC_TOPIC + tableName + Constants.SPLIC_TOPIC+sourceTableIndexConfig.getAlias();
			String[] index_key = sourceTableIndexConfig.getKeyCols();
			indexMap.put(alias, Arrays.asList(index_key));
		}
		return indexMap;
	}
	/**
	 * 主键字段
	 * @param sysCode
	 * @param tableName
	 * @param sourceTableConfig
	 * @return
	 */
	private List<String> getRowKey(String sysCode, String tableName,SourceTableConfig sourceTableConfig){
		String[] keys=sourceTableConfig.getRowkeyCols();
		return Arrays.asList(keys);
	}
	/**
	 * 比较关键字段是否发生变化
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @param valueMap  比较值MAP
	 * @param valueMapInDB 比较值MAP
	 * @param keyFields 关键字段
	 * @return
	 */
	public boolean keyFieldComparison(String sysCode,String tableName,Map<String,String> valueMap, Map<String,String> valueMapInDB,Set<String> keyFields){
		/**
		 * 比较关键字段是否发生变更
		 */
		if (valueMapInDB == null || valueMap == null || (valueMap.isEmpty() && valueMapInDB.isEmpty()) ) {
			return false;
		}
		if (!keyFields.isEmpty()) {
			for (String field : keyFields) {
				String column1 = valueMap.get(field);
				String column2 = valueMapInDB.get(field);
				column1 = (column1 != null ? column1 : "");
				column2 = (column2 != null ? column2 : "");
				//此处注意 srcID_custID不能作为回退的关键字段 因为它里面包含scn wz
				if (!column1.equals(column2) && !field.equalsIgnoreCase("srcID_custID")) {
					//PrintLogUtil.println(">>>>>>>>>>>>>>>>>>>>>field:" + field + "::::column1=" + column1 + ";column2=" + column2);
					return true;
				}
			}
		}
		return false;
	}
	protected List<SourceRecord> getBeforeFallbackObject(SourceRecord sourceRecord,Set<String> keyfields) {
        List<SourceRecord> rollbackObjet = new ArrayList<SourceRecord>();
        /**
         * 如果已经有stop差异不执行before回退
         */
        if (sourceRecord.isStop()) {
            return rollbackObjet;
        }
        /**
         * 如果是衍生对象不执行before回退
         */
        if (sourceRecord.isDerived()) {
            return rollbackObjet;
        }
        /**
         * 如果不存在before不执行before回退
         */
        if (sourceRecord.getOriMessage().hasBefore() == false) {
            return rollbackObjet;
        }
        Map<String, String> afterValuesMap = sourceRecord.getOriMessage().getColumnValues();
        Map<String, String> beforeValuesMap = sourceRecord.getOriMessage().getBeforeColumnValues();
        /**
         * 如果before为空不执行before回退
         */
        if (beforeValuesMap == null || beforeValuesMap.isEmpty()) {
            return rollbackObjet;
        }
        /**
         * 判断关键字段是否发生变化 false表示没有变化
         */
        boolean flag = keyFieldComparison(sourceRecord.getSourceSystem(), sourceRecord.getTableName(),
                sourceRecord.getOriMessage().getColumnValues(), sourceRecord.getOriMessage().getBeforeColumnValues(),keyfields);
        if (flag == false) {
            return rollbackObjet;
        }
        /**
         * 如果有变化 根据before的信息查询在库的SOURCE
         * 1、如果在库的数据不存在，使用before的数据进行回退（SCN号怎么设定，）
         *    1）如果before的主键和SOURCE的主键一致，使用当前JSON的SCN号复制
         *    2) 如果before的主键和SOURCE的主键不一致，使用当前的JSON的SCN前面加上!进行复制
         * 2、如果在库的数据存在
         *    查询before的关键字段与在库的数据的关键字段是否一致
         *    1)一致：使用在库的数据进行回退
         *    2)不一致，使用在库的数据进行回退
         *             再使用before的数据进行回退使用在库的SCN进行复制
         */
        SourceRecord beforeSourceRecord = sourceRecord.getBeforeSourceRecord();
        SourceRecord beforeSourceRecord1InDB = new SourceRecord(beforeSourceRecord.getPersistSourceRecordInDb(), sourceRecord);
        if (beforeSourceRecord1InDB == null) {
            if (flag == true) {
                beforeSourceRecord.setTransferColMap("rb_status", "keyword");
                beforeSourceRecord.setTransferColMap("rb_rowkey", sourceRecord.getOriMessage().getRowkey());
                //增加回退标记字段 wz
                beforeSourceRecord.setTransferColMap("effective", "0");
                beforeSourceRecord1InDB.setTransferColMap("dataFallbackTime", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
                beforeSourceRecord.setSourceScn("!" + beforeSourceRecord.getScn());
                rollbackObjet.add(beforeSourceRecord);
                return rollbackObjet;
            }
            beforeSourceRecord.setTransferColMap("rb_status", "keyword");
            beforeSourceRecord.setTransferColMap("rb_rowkey", sourceRecord.getOriMessage().getRowkey());
            //增加回退标记字段 wz
            beforeSourceRecord.setTransferColMap("effective", "0");
            beforeSourceRecord1InDB.setTransferColMap("dataFallbackTime", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
            rollbackObjet.add(beforeSourceRecord);
            return rollbackObjet;
        }
        boolean beforeKeyFieldFlag = keyFieldComparison(sourceRecord.getSourceSystem(), sourceRecord.getTableName(),
                beforeSourceRecord.getTransferColMap(),
                beforeSourceRecord1InDB.getTransferColMap(),keyfields
        );
        if (beforeKeyFieldFlag == true) {
            beforeSourceRecord1InDB.setTransferColMap("rb_status", "keyword");
            beforeSourceRecord1InDB.setTransferColMap("rb_rowkey", sourceRecord.getOriMessage().getRowkey());
            //增加回退标记字段 wz
            beforeSourceRecord1InDB.setTransferColMap("effective", "0");
            beforeSourceRecord1InDB.setTransferColMap("dataFallbackTime", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
            /* 当请求数据scn小于在库scn时，当前代码逻辑：将在库scn赋值给当前请求对象做回退，导致scn小数据回退scn大数据
             *修改：当请求scn小于在库scn时，不走before回退流程 20200729 zt
             */
            if (beforeSourceRecord1InDB.getScn().compareTo(beforeSourceRecord.getScn()) > 0) {
                return rollbackObjet;
            }
            if (beforeSourceRecord1InDB.getScn().compareTo(beforeSourceRecord.getScn()) < 0) {
                rollbackObjet.add(beforeSourceRecord1InDB);
            }
            beforeSourceRecord.setTransferColMap("rb_status", "keyword");
            beforeSourceRecord.setTransferColMap("rb_rowkey", sourceRecord.getOriMessage().getRowkey());
            //增加回退标记字段 wz
            beforeSourceRecord.setTransferColMap("effective", "0");
            beforeSourceRecord1InDB.setTransferColMap("dataFallbackTime", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
            beforeSourceRecord.setSourceScn(beforeSourceRecord1InDB.getScn());
            rollbackObjet.add(beforeSourceRecord);
        } else {
            beforeSourceRecord1InDB.setTransferColMap("rb_status", "keyword");
            beforeSourceRecord1InDB.setTransferColMap("rb_rowkey", sourceRecord.getOriMessage().getRowkey());
            //增加回退标记字段 wz
            beforeSourceRecord1InDB.setTransferColMap("effective", "0");
            beforeSourceRecord1InDB.setTransferColMap("dataFallbackTime", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
            if (beforeSourceRecord1InDB.getScn().compareTo(beforeSourceRecord.getScn()) < 0) {
                rollbackObjet.add(beforeSourceRecord1InDB);
            }
        }

        return rollbackObjet;
    }
	
	/**
	 * 创建回退对象
	 * @param sourceRecord 请求的sourceRecord
	 * @param keyfields 关键字段列表
	 * @return
	 */
	protected SourceRecord getAfterFallbackObject(SourceRecord sourceRecord,Set<String> keyfields){
		if(keyfields==null||keyfields.isEmpty()){
			/**
			 * 无关键字段 保存的时候应该执行scn>=在库的操作
			 */
			sourceRecord.setExistKeyfields(false);
			return null;
		}
		if(sourceRecord==null){
			return null;
		}
		/**
		 * 查询在库的数据状态
		 */
		PersistSourceRecord indbRecord=sourceRecord.getPersistSourceRecordInDb();
		if(indbRecord==null){
			/**
			 * 有关键字段，并且在库的数据不存在，保存的时候应该执行checkAndInsert操作,在库的数据不存在为前提
			 */
			PrintLogUtil_V2.println_monitor("ODS","getAfterFallbackObject-1","reqestInfo="+sourceRecord.getTableInfo_brief());
			sourceRecord.setSaveSourceRecordCompareScnValue("");
			return null;
		}
		/**
		 * 如果在库的SCN大于请求的SCN不处理
		 */
		String indbScn=indbRecord.getScn();
		String requestScn=sourceRecord.getScn();
		if(indbScn.compareTo(requestScn)>0){
			/**
			 * 有关键字段，并且在库的数据比请求的数据新，请求的数据设置为过期
			 */
			PrintLogUtil_V2.println_monitor("ODS","getAfterFallbackObject-2","reqestInfo="+sourceRecord.getTableInfo_brief()+":indbScn="+indbScn);
			sourceRecord.setExpire(true);
			return null;
		}
		/**
		 * 比较请求和在库的关键字段是否不一致
		 */
		boolean checkChangeFieldFlag = keyFieldComparison(sourceRecord.getSourceSystem(), sourceRecord.getTableName(), sourceRecord.getTransferColMap(), indbRecord.getPrepareSaveColsMap(),keyfields);
		if (checkChangeFieldFlag == false) {
			/**
			 * 关键字段相同，不需要回退流程 
			 * 使用在库的SCN 作为 请求对象的保存SCN
			 */
			PrintLogUtil_V2.println_monitor("ODS","getAfterFallbackObject-3","reqestInfo="+sourceRecord.getTableInfo_brief()+":indbScn="+indbRecord.getScn());
			sourceRecord.setSaveSourceRecordCompareScnValue(indbRecord.getScn());
			return null;
		}
		/**
		 * 关键字段不一致 并且在库的SCN小于等于请求的SCN，创建回退对象
		 */
		SourceRecord fallbackRecord =  new SourceRecord(indbRecord,sourceRecord);//SourceRecord.createSourceRecordBaseIndbAndRequest(sourceRecord,indbRecord);
		/**
    	 * 部分字段赋值
    	 */
		fallbackRecord.setTransferColMap("rb_status", "keyword");
		fallbackRecord.setTransferColMap("rb_rowkey", sourceRecord.getOriMessage().getRowkey());
		fallbackRecord.setTransferColMap("effective", "0");
		fallbackRecord.setTransferColMap("dataFallbackTime", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
		fallbackRecord.setTransferColMap(Constants.OPER_TYPE, "D");
		fallbackRecord.getPersistSourceRecord().getPrepareSaveColsMap().putAll(fallbackRecord.getTransferColMap());
		fallbackRecord.setTableName(indbRecord.getTableName());
		fallbackRecord.setPriority(indbRecord.getPriority());
		fallbackRecord.setScn(indbRecord.getScn());
		PrintLogUtil_V2.println_monitor("ODS","getAfterFallbackObject-4","reqestInfo="+sourceRecord.getTableInfo_brief()+":indbScn="+indbRecord.getScn());
		//-----------------------
		//-----------------------
		/**
		 * 设置保存的SCN号
		 */
		sourceRecord.setSaveSourceRecordCompareScnValue(indbRecord.getScn());
		return fallbackRecord;
	}
	/**
     * 只有after的数据进行判定获取回退对象
     * after和在库数据进行比较，若有变化,且在库数据scn小于来源数据时，将在库数据进行回退操作
     *
     * @param sourceRecord
     * @return yhp
     *  yhp 2020-11-02作废
     */
	@Deprecated 
    protected SourceRecord getAfterFallbackObject_1(SourceRecord sourceRecord,Set<String> keyfields) {
        //List<SourceRecord> rollbackObjet = new ArrayList<SourceRecord>();
        PersistSourceRecord persistSourceRecord = sourceRecord.getPersistSourceRecordInDb();
        if (persistSourceRecord == null) {
            return null;
        }
        SourceRecord afterSourceRecord1InDB = new SourceRecord(persistSourceRecord, sourceRecord);
        String system = sourceRecord.getSourceSystem();
        String tableName = sourceRecord.getTableName();
        Map<String, String> indbValuesMap = afterSourceRecord1InDB.getPersistSourceRecord().getPrepareSaveColsMap();
        boolean checkChangeFieldFlag = keyFieldComparison(system, tableName, sourceRecord.getTransferColMap(), indbValuesMap,keyfields);
        if (checkChangeFieldFlag == false) {
        	/**
        	 * 不需要回退的场景
        	 */
        	sourceRecord.setSaveSourceRecordCompareScnValue(afterSourceRecord1InDB.getScn());
            return null;
        }
        String scn = sourceRecord.getScn();
        String scnInDB = afterSourceRecord1InDB.getScn();
        /*
         *若为max表回退，scn比较采用max的scn wz
         */
//        if (sourceRecord.getTableName().startsWith("MAX_")) {
//            scn = sourceRecord.getMaxScn();
//            scnInDB = afterSourceRecord1InDB.getMaxScn();
//        }
        PrintLogUtil.println("*-ODS-*-create Fallback infos-request SCN is "+scn+" indbScn is "+scnInDB+" requestTableInfo:"+sourceRecord.getTableInfo());
        if (StringUtils.isNotEmpty(scnInDB) && (scnInDB.compareTo(scn) <= 0)) {
        	/**
        	 * 需要回退在库的SCN小于请求的SCN
        	 */
            afterSourceRecord1InDB.setTransferColMap("rb_status", "keyword");
            afterSourceRecord1InDB.setTransferColMap("rb_rowkey", sourceRecord.getOriMessage().getRowkey());
            //增加回退标记字段 wz
            afterSourceRecord1InDB.setTransferColMap("effective", "0");
            afterSourceRecord1InDB.setTransferColMap("dataFallbackTime", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
			afterSourceRecord1InDB.getPersistSourceRecord().getPrepareSaveColsMap().putAll(afterSourceRecord1InDB.getTransferColMap());
			afterSourceRecord1InDB.setTableName(sourceRecord.getTableName());
			afterSourceRecord1InDB.setPriority(afterSourceRecord1InDB.getPersistSourceRecord().getPrepareSaveColsMap().get(Constants.PRIORITY));
			afterSourceRecord1InDB.setScn(afterSourceRecord1InDB.getPersistSourceRecord().getPrepareSaveColsMap().get(Constants.SCN));
			sourceRecord.setSaveSourceRecordCompareScnValue(afterSourceRecord1InDB.getScn());
            //rollbackObjet.add(afterSourceRecord1InDB);
        }
        else if(StringUtils.isNotEmpty(scnInDB) && (scnInDB.compareTo(scn) > 0)){
        	/**
        	 * 设置为过期
        	 */
        	sourceRecord.setExpire(true);
        }
        PrintLogUtil.println("*-ODS-*-return fallback info is  "+afterSourceRecord1InDB.getTableInfo()+"  requestTableInfo is :"+sourceRecord.getTableInfo());
        return afterSourceRecord1InDB;
    }
	/**
	 * 索引全部回退完毕，有一个失败即失败
	 * @param fallbackRecord
	 * @return
	 * YHP 2020-11-10 10:49
	 */
	protected boolean fallbackSourceIndex(SourceRecord fallbackRecord){
		SourceRecord requestRecord=fallbackRecord.getRequestSourceRecord();
		if(requestRecord.isContinueError()||requestRecord.isStop()){
			return false;
		}
		Map<String, PersistSourceRecord> fallbackIndexMap= fallbackRecord.getIndexMap();
		if(fallbackIndexMap==null||fallbackIndexMap.isEmpty()){
			return true;
		}
		boolean result=true;
		for(PersistSourceRecord fallbackIndex:fallbackIndexMap.values()){
			/*
			 * 保存sourceIndex的数据
			 * 1.有在库数据，比较scn进行存储
			 * 2.无在库数据，直接插入进行存储
			 */
			boolean isExists = odsDao.isExists(fallbackIndex.getIndexHBaseTableName(),fallbackIndex.getRowkey());
			if(isExists){
				boolean flag=odsDao.checkAndDelete(fallbackIndex.getIndexHBaseTableName(),fallbackIndex.getRowkey(), Constants.SCN, fallbackIndex.getColVal(Constants.SCN), DaoCompareOp.GREATER_OR_EQUAL.getValue());
				if(flag==false){
					result=false;
				}
			}			
		}
		if(result==false){
			/**
			 * 索引回退失败
			 */
			String[] arr={
				requestRecord.getTableName(),
				requestRecord.getRowkey(),
				requestRecord.getScn(),
				fallbackRecord.getTableName(),
				fallbackRecord.getRowkey(),
				fallbackRecord.getScn()
			};
			SourceErrorUtil.setSourceErrorCode_Stop(requestRecord, "fallbackSourceIndex", "SOURCE-ERROR-1034", arr, null, "");
			return false;
		}
		return true;
	}
    /**
     * 回退source层的数据
     * @param fallbackRecord
     * @return 
     * YHP 2020-11-10 10:56
     */
	protected boolean fallbackSource(SourceRecord fallbackRecord){
		SourceRecord requestRecord=fallbackRecord.getRequestSourceRecord();
		if(requestRecord.isContinueError()||requestRecord.isStop()){
			return false;
		}
		PersistSourceRecord persistSourceRecord = fallbackRecord.getPersistSourceRecord();
		String tableName = persistSourceRecord.getHBaseTableName();
		String rowKey = persistSourceRecord.getRowkey();
		String scn = persistSourceRecord.getScn();
		boolean isSuccess = odsDao.checkAndUpdate(tableName, Constants.HBASE_TABLES_FAMILY,rowKey,persistSourceRecord.getPrepareSaveColsMap(),
				Constants.SCN,persistSourceRecord.getScn(), DaoCompareOp.GREATER_OR_EQUAL,null);
		if(isSuccess==false){
			String[] arr={
					requestRecord.getTableName(),
					requestRecord.getRowkey(),
					requestRecord.getScn(),
					fallbackRecord.getTableName(),
					fallbackRecord.getRowkey(),
					fallbackRecord.getScn()
				};
			SourceErrorUtil.setSourceErrorCode_Stop(requestRecord, "fallbackSource", "SOURCE-ERROR-1035", arr, null, "");
			return false;
		}
		return true;
	}
	/**
	 * 回退source数据
	 * @param sourceRecord 待回退的source数据
	 * @return 回退结果 true-->回退成功 false-->回退失败
	 * wz
	 */
	@Deprecated
	protected boolean fallbackSource_1(SourceRecord sourceRecord){
		boolean isSuccess = false;
		try {
			PersistSourceRecord persistSourceRecord = sourceRecord.getPersistSourceRecord();
			String tableName = Constants.SOURCE_PARTION + persistSourceRecord.getSourceSystem().toUpperCase() +
					Constants.SPLIC_TOPIC+ persistSourceRecord.getTableName().toUpperCase();
			String rowKey = persistSourceRecord.getRowkey();
			String scn = persistSourceRecord.getScn();
			// TODO: 2020/8/23 考虑回退source是否修改操作类型 为D max不做回退
			//map.put(Constants.OPER_TYPE, Constants.SRC_OPTTYPE_D);
			// TODO: 2020/8/23 考虑是否设置数据的时间有效性
			isSuccess = odsDao.checkAndUpdate(tableName, Constants.HBASE_TABLES_FAMILY,rowKey,persistSourceRecord.getPrepareSaveColsMap(),
					Constants.SCN,persistSourceRecord.getScn(), DaoCompareOp.GREATER_OR_EQUAL,null);
			if(isSuccess==false){
				String[] arr={sourceRecord.getSourceSystem(),tableName,rowKey};
				String additionInfo="scn is "+scn;
				SourceErrorUtil.setSourceErrorCode_Stop(sourceRecord, "dataFallbackSource", "SOURCE-ERROR-1031", arr, null, additionInfo);
			}
		} catch (Exception e) {
			String[] arr={
					sourceRecord.getTableName(),
					sourceRecord.getRowkey(),
					sourceRecord.getOriMessage().getRowkey()};
			SourceErrorUtil.setSourceErrorCode_Stop(sourceRecord, "dataFallbackSource", "SOURCE-ERROR-1029", arr, e, "");
			return isSuccess;
		}
		sourceRecord.addLog("dataFallbackSource-A01"+":sourceName="+sourceRecord.getTableName()
				+":rowKey="+sourceRecord.getRowkey()+":scn="+sourceRecord.getScn()+":result:"+isSuccess);
		return isSuccess;
	}
}
