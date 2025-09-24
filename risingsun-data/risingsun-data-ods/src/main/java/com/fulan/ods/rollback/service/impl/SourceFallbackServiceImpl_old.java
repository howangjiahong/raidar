package com.fulan.ods.rollback.service.impl;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import com.fulan.core.base.util.DateUtil;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.PersistSourceRecord;
import org.apache.commons.lang3.StringUtils;
import com.fulan.ods.model.SourceRecord;

/**
 * 本类主要实现创建回退对象的操作，
 * 1、生成before的回退对象
 * 2、生成after回退对象
 *
 * @author yhp
 */
public class SourceFallbackServiceImpl_old implements Serializable {
    
	private static final long serialVersionUID = 3722168157052567376L;
	/**
     * 关键字段比较
     */
    private OdsAnalysisKeyFieldServiceImpl analysisKeyFieldService;

    public SourceFallbackServiceImpl_old() {
        analysisKeyFieldService = new OdsAnalysisKeyFieldServiceImpl();
    }

    /**
     * 生成回退对象
     *
     * @param sourceRecord
     * @return yhp
     */
    public List<SourceRecord> generateFallbackObject(SourceRecord sourceRecord) {
        List<SourceRecord> rollBackList = new ArrayList<>();
        try {
            /**
             * 获取before的回退对象
             */
            List<SourceRecord> listBefore = getBeforeFallbackObject(sourceRecord);
            /**
             * 获取after的回退对象
             */
            List<SourceRecord> listAfter = getAfterFallbackObject(sourceRecord);

            rollBackList.addAll(listBefore);

            rollBackList.addAll(listAfter);
            /**
             * 设置回退是由那个request触发的
             */
            for (SourceRecord back : rollBackList) {
            	/**
            	 * 设置操作类型为回退
            	 */
            	back.setFallback(true);
                back.setRequestSourceRecord(sourceRecord);
            }
        } catch (Exception e) {
            SourceErrorUtil.setSourceErrorCode_continue(sourceRecord,
                    sourceRecord.getTableName(),
                    "SOURCE-ERROR-1028-0",
                    new String[]{
                    sourceRecord.getTableName(),
                    sourceRecord.getRowkey(),
                    sourceRecord.getOriMessage().getRowkey(),
                    ""
                    },
                    e,
                    "");
        }
        return rollBackList;
    }

    /***
     * 生产before的回退对象 before的max不做回退
     * @param sourceRecord
     * @return
     * yhp
     */
    @SuppressWarnings("unused")
    private List<SourceRecord> getBeforeFallbackObject(SourceRecord sourceRecord) {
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
        boolean flag = analysisKeyFieldService.keyFieldComparison(sourceRecord.getSourceSystem(), sourceRecord.getTableName(),
                sourceRecord.getOriMessage().getColumnValues(), sourceRecord.getOriMessage().getBeforeColumnValues());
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
        boolean beforeKeyFieldFlag = analysisKeyFieldService.keyFieldComparison(sourceRecord.getSourceSystem(), sourceRecord.getTableName(),
                beforeSourceRecord.getTransferColMap(),
                beforeSourceRecord1InDB.getTransferColMap()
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
     * 只有after的数据进行判定获取回退对象
     * after和在库数据进行比较，若有变化,且在库数据scn小于来源数据时，将在库数据进行回退操作
     *
     * @param sourceRecord
     * @return yhp
     */
    private List<SourceRecord> getAfterFallbackObject(SourceRecord sourceRecord) {
        List<SourceRecord> rollbackObjet = new ArrayList<>();
        PersistSourceRecord persistSourceRecord = sourceRecord.getPersistSourceRecordInDb();
        if (persistSourceRecord == null) {
            return rollbackObjet;
        }
        SourceRecord afterSourceRecord1InDB = new SourceRecord(persistSourceRecord, sourceRecord);
        String system = sourceRecord.getSourceSystem();
        String tableName = sourceRecord.getTableName();
        Map<String, String> indbValuesMap = afterSourceRecord1InDB.getPersistSourceRecord().getPrepareSaveColsMap();
        boolean checkChangeFieldFlag = analysisKeyFieldService.keyFieldComparison(system, tableName, sourceRecord.getTransferColMap(), indbValuesMap);
        if (checkChangeFieldFlag == false) {
            return rollbackObjet;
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
        if (StringUtils.isNotEmpty(scnInDB) && (scnInDB.compareTo(scn) < 0)) {
            afterSourceRecord1InDB.setTransferColMap("rb_status", "keyword");
            afterSourceRecord1InDB.setTransferColMap("rb_rowkey", sourceRecord.getOriMessage().getRowkey());
            //增加回退标记字段 wz
            afterSourceRecord1InDB.setTransferColMap("effective", "0");
            afterSourceRecord1InDB.setTransferColMap("dataFallbackTime", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
			afterSourceRecord1InDB.getPersistSourceRecord().getPrepareSaveColsMap().putAll(afterSourceRecord1InDB.getTransferColMap());
            rollbackObjet.add(afterSourceRecord1InDB);
        }

        return rollbackObjet;
    }
}
