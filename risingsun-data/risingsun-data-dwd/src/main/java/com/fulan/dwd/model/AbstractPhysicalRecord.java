package com.fulan.dwd.model;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.constants.DwdConstants;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.handler.service.SpecialHandler;
import com.fulan.dwd.handler.service.SpecialHandlerFactory;
import com.fulan.dwd.json.enumeration.SpecialHandlerTypeEnum;
import com.fulan.dwd.json.model.Column;
import com.fulan.dwd.json.model.CombinationMap;
import com.fulan.dwd.json.model.JoinTypeEnum;
import com.fulan.dwd.json.model.SourcePrimaryTable;
import com.fulan.dwd.json.model.SpecialHandleConfig;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.parameter.service.ParameterService;
import com.fulan.dwd.parameter.service.impl.ParameterServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.constants.SourceContants;
import com.fulan.ods.enumeration.MessageOperType;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;

import org.apache.commons.lang3.StringUtils;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class AbstractPhysicalRecord implements Serializable{
    ParameterService parameterService;
    protected IBaseDao baseDao;
    public AbstractPhysicalRecord(){
        parameterService = new ParameterServiceImpl();
        baseDao=new BaseHBaseDaoImpl();
    }

    /**
     * 为物理表数据的字段赋值
     * @param physicalRecord 找完关系后的物理表数据
     * wz
     */
    public void initColumns(PhysicalRecord physicalRecord) {
        try{
            if (physicalRecord.isStop()||physicalRecord.isExpire()) {
                return;
            }
            TargetTableInfo physicTableConfig = physicalRecord.getPhysicTableConfig();
            Map<String, String> combinValueMap = physicalRecord.getCombinValueMap();
            Map<String, String> businessColumnMap = physicalRecord.getBusinessColumnMap();
            //获取所有的待计算列
            List<CombinationMap> combinationMapList = physicTableConfig.getCombinationMap();
            for (CombinationMap combin : combinationMapList) {
                //执行计算
                combinValueMap.put(combin.getAlias(), physicalRecord.getSpecialColumnValue(physicalRecord,combin.getSpecialHandle()));
            }
            //计算所有目标列
            List<Column> columnList = physicTableConfig.getColumnList();
            for (Column column : columnList) {
                businessColumnMap.put(column.getDstColumnName(),
                        parameterService.getParaValue(physicalRecord, column.getSrcColumnName())[0]);
            }
        }catch (Exception e){
            SourceRecord requestSourceRecord = physicalRecord.getRequestSourceRecord();
            String[] errorInformationArray = new String[]{
                    physicalRecord.getSystemCode(),
                    physicalRecord.getTableName(),
                    requestSourceRecord.getSourceSystem(),
                    requestSourceRecord.getTableName(),
                    requestSourceRecord.getRowkey(),
                    BusinessException.getErrorMessage(e)
            };
            PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-0002",errorInformationArray,e,"");
        }
    }


    /**
     * 为物理表数据的主键赋值
     * @param physicalRecord 找完关系后的物理表数据
     */
    public void initRowkey(PhysicalRecord physicalRecord) {
        try{
            if (physicalRecord.isExpire()||physicalRecord.isStop()) {
                return;
            }
            TargetTableInfo physicTableConfig = physicalRecord.getPhysicTableConfig();
            String[] rowKeyColumnNames = physicTableConfig.getRowKey();
            String[] rowkeyColumnValues = new String[rowKeyColumnNames.length];
            for (int i = 0; i < rowkeyColumnValues.length; i++) {
                rowkeyColumnValues[i] = parameterService.getParaValue(physicalRecord, rowKeyColumnNames[i])[0];
                if (StringUtils.isEmpty(rowkeyColumnValues[i])) {
                    physicalRecord.setRowkey(Constants.EMPTY_STR);
                    return;
                }
            }
            if (StringUtils.isNotBlank(rowkeyColumnValues[0]) && rowkeyColumnValues[0].length() >= 6){
                rowkeyColumnValues[0] = rowkeyColumnValues[0].substring(0, 6);
            } else{
                physicalRecord.setRowkey(Constants.EMPTY_STR);
                return;
            }
            physicalRecord.setRowkey(StringUtils.join(rowkeyColumnValues, Constants.ROWKEY_DEMILITER));
        }catch (Exception e){
            SourceRecord requestSourceRecord = physicalRecord.getRequestSourceRecord();
            String[] errorInformationArray = new String[]{
                    physicalRecord.getSystemCode(),
                    physicalRecord.getTableName(),
                    requestSourceRecord.getSourceSystem(),
                    requestSourceRecord.getTableName(),
                    requestSourceRecord.getRowkey(),
                    BusinessException.getErrorMessage(e)
            };
            PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-0003",errorInformationArray,e,"");
        }finally {
            if (StringUtils.isEmpty(physicalRecord.getRowkey())) {
                physicalRecord.setStop(true);
            }
        }

    }

    /**
     * 为物理表数据添加 source数据对应的 scn
     * @param physicalRecord 找完关系后的物理表数据
     *wz
     */
    public void initScnMap(PhysicalRecord physicalRecord) {
        try{
            if (physicalRecord.isStop()||physicalRecord.isExpire()) {
                return;
            }
            Map<String, String> physicalRecordScnMap = new HashMap<>();
            physicalRecord.getDatas().entrySet().stream().forEach(entry -> {
                String sourceTableAlias = entry.getKey();
                PersistSourceRecord persistSourceRecord = entry.getValue();
                String sourceSystemCode = persistSourceRecord.getSourceSystem();
                String sourceTableName = persistSourceRecord.getTableName();
                String physicalRecordScnName = physicalRecord.getPhysicalRecordScnName(sourceSystemCode, sourceTableName, sourceTableAlias);
                String scnValue = persistSourceRecord.getScn();
                physicalRecordScnMap.put(physicalRecordScnName,scnValue);
            });
            physicalRecord.setPhysicalRecordScnMap(physicalRecordScnMap);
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
            PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-0005",errorInformationArray,e,"");
        }
    }


    /**
     * 为物理表数据添加 待持久化的物理表数据集合  每条source对应1个待持久化的物理表数据
     * @param physicalRecord 找完关系后的物理表数据
     *wz
     */
    public void initPersistPhysicalRecordMap(PhysicalRecord physicalRecord) {
        try{
            Map<String, PersistPhysicalRecord> persistPhysicalMap = new HashMap<>();

            if (physicalRecord.isExpire()||physicalRecord.isStop()) {
                return;
            }
            Map<String, PersistSourceRecord> sourceMap = physicalRecord.getDatas();
            if (sourceMap == null || sourceMap.isEmpty()) {
                return;
            }
            Set<String> sourceAliasSet = sourceMap.keySet();
            for (String sourceAlias : sourceAliasSet) {
                PersistPhysicalRecord persistPhysicalRecord = new PersistPhysicalRecord();
                PersistSourceRecord persistSourceRecord = sourceMap.get(sourceAlias);
                if (persistSourceRecord == null) {
                    continue;
                }

                Set<String> targetCloumns = physicalRecord.getPhysicTableConfig().getSourceAliasRelyTargetColumns(sourceAlias);

                if (targetCloumns != null && !targetCloumns.isEmpty()) {
                    for (String colName : targetCloumns) {
                        persistPhysicalRecord.addCol(colName, physicalRecord.getColumnValue(colName));

                    }
                }
                /*
                 * 获取常量字段, 并为所有从表赋值
                 * 1."$${xxx}"
                 * 2."xxx"
                 * -> 非 ${ 开头的源数据
                 */
                Map<String, String> businessColumnMap = physicalRecord.getBusinessColumnMap();
                List<Column> columnList = physicalRecord.getPhysicTableConfig().getColumnList();
                for (Column column:columnList) {
                    String srcCol = column.getSrcColumnName();
                    if (!srcCol.startsWith("${")) {
                        String columnName = column.getDstColumnName();
                        if (!persistPhysicalRecord.getColumnMap().keySet().contains(columnName)) {
                            persistPhysicalRecord.addCol(columnName,businessColumnMap.get(columnName));
                        }
                    }
                }

                /**
                 * 设置SCN号
                 * 设置sourcerowkey
                 * 设置ct_exception_key
                 */
                String scnName = physicalRecord.getPhysicalRecordScnName(persistSourceRecord.getSourceSystem(), persistSourceRecord.getTableName(), sourceAlias);
                // max表使用scn_max作为scn进行物理表比较
                String scnValue = persistSourceRecord.getScn();
                if (persistSourceRecord.getTableName().startsWith("MAX_")) {
                    scnValue = persistSourceRecord.getColVal("scn_max");
                }
                persistPhysicalRecord.addCol(scnName,scnValue);

                String keyName = physicalRecord.getPhysicalRecordSourceName(persistSourceRecord.getSourceSystem(), persistSourceRecord.getTableName(), sourceAlias);
                persistPhysicalRecord.addCol(keyName, persistSourceRecord.getRowkey());

                /**
                 * 设置技术字段 --注意这里设置了
                 * etl_crt_tm
                 * src_sys 时间
                 * 如果是UPDATE逻辑需要删除
                 */

                persistPhysicalRecord.addCol(DwdConstants.TECH_COL_UPDATE_SYS, physicalRecord.getSystemCode());
                persistPhysicalRecord.addCol(DwdConstants.TECH_COL_ETL_UPD_TM, DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
                /**
                 * 注意如何是UPDATE操作需要将这两个设置在入库时设置为空 或者remove掉
                 */
                //查看历史表记录，创建first_crt_tm
                if (physicalRecord.getPersistPhyRecordInHbase()==null) {
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_SRC_SYS, physicalRecord.getSystemCode());
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_ETL_CRT_TM, DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
                }else {
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_SRC_SYS, physicalRecord.getPersistPhyRecordInHbase().getColumnValue(DwdConstants.TECH_COL_SRC_SYS));
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_ETL_CRT_TM, physicalRecord.getPersistPhyRecordInHbase().getColumnValue(DwdConstants.TECH_COL_ETL_CRT_TM));
                }
                /**
                 * 判断是否请求数据 如果是进行技术字段赋值
                 * 1、提取请求表的别名
                 */

                if (sourceAlias.equals(physicalRecord.getRequestSourceAlias())) {
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_REQUEST_TB, persistSourceRecord.getSourceSystem()+Constants.SPLIC_TOPIC+persistSourceRecord.getTableName());
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_REQUEST_TM, persistSourceRecord.getColVal(JsonParsingConstants.ETL_UPD_TM));
                }
                /***
                 * 存储比较字段，用于数据库操作时比较操作
                 */
                persistPhysicalMap.put(sourceAlias, persistPhysicalRecord);
            }
            physicalRecord.setPersistPhysicalRecordMap(persistPhysicalMap);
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
            PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-0006",errorInformationArray,e,"");
        }
    }

    /**
     * 为物理表数据添加 待持久化的物理表数据
     * @param physicalRecord 找完关系后的物理表数据
     *wz
     */
    public void initPersistPhysicalRecord(PhysicalRecord physicalRecord) {
        try{
            if (physicalRecord.isExpire()||physicalRecord.isStop()) {
                return ;
            }
            Map<String, PersistSourceRecord> sourceMap = physicalRecord.getDatas();
            if (sourceMap == null || sourceMap.isEmpty()) {
                return ;
            }
            PersistPhysicalRecord persistPhysicalRecord = new PersistPhysicalRecord();
            Set<String> sourceAliasSet = sourceMap.keySet();
            for (String sourceAlias : sourceAliasSet) {
                PersistSourceRecord persistSourceRecord = sourceMap.get(sourceAlias);
                if (persistSourceRecord == null) {
                    continue;
                }

                Set<String> targetCloumns = physicalRecord.getPhysicTableConfig().getSourceAliasRelyTargetColumns(sourceAlias);

                if (targetCloumns != null && !targetCloumns.isEmpty()) {
                    for (String colName : targetCloumns) {
                        persistPhysicalRecord.addCol(colName, physicalRecord.getColumnValue(colName));
                    }
                }
                /*
                 * 获取常量字段, 并为所有从表赋值
                 * 1."$${xxx}"
                 * 2."xxx"
                 * -> 非 ${ 开头的源数据
                 */
                Map<String, String> businessColumnMap = physicalRecord.getBusinessColumnMap();
                Map<String, String> columnMap = persistPhysicalRecord.getColumnMap();
                List<Column> columnList = physicalRecord.getPhysicTableConfig().getColumnList();
                for (Column column:columnList) {
                    String srcCol = column.getSrcColumnName();
                    if (!srcCol.startsWith("${")) {
                        String columnName = column.getDstColumnName();
                        if (!columnMap.keySet().contains(columnName)) {
                            columnMap.put(columnName,businessColumnMap.get(columnName));
                        }
                    }
                }

                /**
                 * 设置SCN号
                 * 设置sourcerowkey
                 * 设置ct_exception_key
                 */
                String scnName = physicalRecord.getPhysicalRecordScnName(persistSourceRecord.getSourceSystem(), persistSourceRecord.getTableName(), sourceAlias);
                // max表使用scn_max作为scn进行物理表比较
                String scnValue = persistSourceRecord.getScn();
                if (persistSourceRecord.getTableName().startsWith("MAX_")) {
                    scnValue = persistSourceRecord.getColVal("scn_max");
                }
                persistPhysicalRecord.addCol(scnName,scnValue);

                String keyName = physicalRecord.getPhysicalRecordSourceName(persistSourceRecord.getSourceSystem(), persistSourceRecord.getTableName(), sourceAlias);
                persistPhysicalRecord.addCol(keyName, persistSourceRecord.getRowkey());

                /**
                 * 设置技术字段 --注意这里设置了
                 * etl_crt_tm
                 * src_sys 时间
                 * 如果是UPDATE逻辑需要删除
                 */

                persistPhysicalRecord.addCol(DwdConstants.TECH_COL_UPDATE_SYS, physicalRecord.getSystemCode());
                persistPhysicalRecord.addCol(DwdConstants.TECH_COL_ETL_UPD_TM, DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
                /**
                 * 注意如何是UPDATE操作需要将这两个设置在入库时设置为空 或者remove掉
                 */
                //查看历史表记录，创建first_crt_tm
                if (physicalRecord.getPersistPhyRecordInHbase()==null) {
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_SRC_SYS, physicalRecord.getSystemCode());
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_ETL_CRT_TM, DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
                }else {
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_SRC_SYS, physicalRecord.getPersistPhyRecordInHbase().getColumnValue(DwdConstants.TECH_COL_SRC_SYS));
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_ETL_CRT_TM, physicalRecord.getPersistPhyRecordInHbase().getColumnValue(DwdConstants.TECH_COL_ETL_CRT_TM));
                }
                /**
                 * 判断是否请求数据 如果是进行技术字段赋值
                 * 1、提取请求表的别名
                 */

                if (sourceAlias.equals(physicalRecord.getRequestSourceAlias())) {
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_REQUEST_TB, sourceAlias);
                    persistPhysicalRecord.addCol(DwdConstants.TECH_COL_REQUEST_TM, persistSourceRecord.getColVal(JsonParsingConstants.ETL_UPD_TM));
                }
            }
            physicalRecord.setPersistPhysicalRecord(persistPhysicalRecord);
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
            PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-0007",errorInformationArray,e,"");
        }
    }


    /**
     * 为物理表数据的操作类型赋值
     * @param physicalRecord 物理表数据
     *wz
     */
    public void initOperateType(PhysicalRecord physicalRecord) {
        try{
            Map<String, PersistSourceRecord> persistSourceRecordMap = physicalRecord.getDatas();
            Map<String, PersistPhysicalRecord> persistPhysicalRecordMap = physicalRecord.getPersistPhysicalRecordMap();
            for (String sourceAlia : persistPhysicalRecordMap.keySet()) {
                PersistSourceRecord persistSourceRecord = persistSourceRecordMap.get(sourceAlia);
                boolean isPersistSourDeleted=physicalRecord.isPersistSourDeleted(persistSourceRecord);
                boolean isInner = physicalRecord.isInner(physicalRecord, sourceAlia);
                if (isInner&&isPersistSourDeleted) {
                    physicalRecord.setOperateType(MessageOperType.DELETE);
                    return;
                }
            }
            if (physicalRecord.getPersistPhyRecordInHbase()==null) {
                physicalRecord.setOperateType(MessageOperType.CREATE);
                return;
            }else {
                physicalRecord.setOperateType(MessageOperType.UPDATE);
                return;
            }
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
            PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-0008",errorInformationArray,e,"");
        }
    }


    /**
     * wz
     *
     * @param physicalRecord
     * @param relationRecords
     * @param relationTableAlias
     * @param relationType
     * @return
     */
    public final List<PhysicalRecord> getPhysicalRecordByPersistSourceRecord(PhysicalRecord physicalRecord, List<PersistSourceRecord> relationRecords, String relationTableAlias, JoinTypeEnum relationType) {
        ArrayList<PhysicalRecord> result = new ArrayList<>();
//        TargetTableInfo physicTableConfig = physicalRecord.getPhysicTableConfig();
//        List<PhysicalRecord> list = new ArrayList<>();
//        if (relationRecords == null || relationRecords.isEmpty()) {
//            // 处理左连接无数据的情况
//            String[] aliasArray = new String[datas.size() + 1];
//            PersistSourceRecord[] records = new PersistSourceRecord[datas.size() + 1];
//            int i = 0;
//            for (String alias : datas.keySet()) {
//
//                aliasArray[i] = alias;
//                records[i] = datas.get(alias);
//                i++;
//            }
//
//            aliasArray[i] = relationTableAlias;
//            records[i] = null;
//            list.add(new PhysicalRecord(records, aliasArray, physicTableConfig,relationType));
//        } else {
//            for (PersistSourceRecord record : relationRecords) {
//                String[] aliasArray = new String[datas.size() + 1];
//                PersistSourceRecord[] records = new PersistSourceRecord[datas.size() + 1];
//                int i = 0;
//                for (String alias : datas.keySet()) {
//
//                    aliasArray[i] = alias;
//                    records[i] = datas.get(alias);
//                    i++;
//                }
//
//                aliasArray[i] = relationTableAlias;
//                records[i] = record;
//
//                list.add(new PhysicalRecord(records, aliasArray, physicTableConfig,relationType));
//            }
//        }
        if (relationRecords==null || relationRecords.isEmpty()) {
            if (relationType== JoinTypeEnum.INNER) {
                return result;
            }else {
                result.add(physicalRecord);
                return result;
            }
        }else{
            relationRecords.forEach(relationSourceRecord -> {
                if (relationSourceRecord!=null) {
                    TargetTableInfo physicTableConfig = physicalRecord.getPhysicTableConfig();
                    Map<String, PersistSourceRecord> datas = physicalRecord.getDatas();
                    datas.put(relationTableAlias,relationSourceRecord);
                    result.add(new PhysicalRecord(physicalRecord.getRequestSourceAlias(),physicalRecord.getRequestSourceRecord(),physicTableConfig,datas));
                }
            });
            return result;
        }

    }
    public String getPhysicalRecordScnName(String sourceSystemCode, String sourceTableName, String sourceTableAlias) {
        String physicalRecordScnName = DwdConstants.SCN_LOCK_PRI + sourceSystemCode + Constants.SPLIC_TABLENAME + sourceTableName
                + Constants.SPLIC_TABLENAME + sourceTableAlias;
        return physicalRecordScnName.toLowerCase();
    }
    public String getPhysicalRecordSourceName(String sourceSystemCode, String sourceTableName, String sourceTableAlias) {
        String physicalRecordSourceName = DwdConstants.SK_LOCK_PRI + sourceSystemCode + Constants.SPLIC_TABLENAME + sourceTableName
                + Constants.SPLIC_TABLENAME + sourceTableAlias;
        return physicalRecordSourceName.toLowerCase();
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
	public String getOriOperTypeNameByTableName(String sourceSystem, String srcTableName, String alias) {
		String scnKey = Constants.OPERTYPE_LOCK_PRI_ORI + sourceSystem + SourceContants.UNDERLINE_JOIN + srcTableName
				+ SourceContants.UNDERLINE_JOIN + alias;
		return scnKey.toLowerCase();
	}
    public boolean isPersistSourDeleted(PersistSourceRecord persistSourceRecord){
        boolean isPersistSourDeleted =false;
        if (persistSourceRecord==null) {
            return isPersistSourDeleted;
        }
        MessageOperType operType = MessageOperType.getOperTypeByValue(persistSourceRecord.getColVal(JsonParsingConstants.OPERATION_TYPE));
        String effective =persistSourceRecord.getColVal(JsonParsingConstants.EFFECTIVE);

        effective=effective==null?"":effective;
        if (operType == MessageOperType.DELETE ||effective.equals("0")) {
            return true;
        }
        return isPersistSourDeleted;
    }
    public boolean isInner(PhysicalRecord physicalRecord,String sourceAlia){
        boolean isInner=false;
        Map<String, SourcePrimaryTable> innerSourcePrimaryTable=physicalRecord.getPhysicTableConfig().getInnerSourcePrimaryTableMap();
        if(innerSourcePrimaryTable.containsKey(sourceAlia)){
            isInner=true;
        }
        return isInner;
    }
    public String getSpecialColumnValue(PhysicalRecord physicalRecord, SpecialHandleConfig handlerConfig) {
        if(handlerConfig.getHandleType() == SpecialHandlerTypeEnum.GROUP){
            return Constants.EMPTY_STR;
        }
        SpecialHandler handler = SpecialHandlerFactory.getSpecialHandler(handlerConfig.getHandleName());
        if (handler == null) {
            return Constants.EMPTY_STR;
        }
        return handler.execute(physicalRecord, handlerConfig.getParameters());
    }

    public static void main(String[] args) {
        if (JoinTypeEnum.INNER==JoinTypeEnum.INNER) {
            System.out.println("true");
        }else {
            System.out.println("false");
        }
    }
}
