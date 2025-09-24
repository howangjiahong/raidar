package com.fulan.dwd.relation;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.json.filter.service.impl.DefaultPersistSourceRecordFilter;
import com.fulan.dwd.json.model.JoinTypeEnum;
import com.fulan.dwd.json.model.RelationCondition;
import com.fulan.dwd.json.model.SourcePrimaryTable;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.where.Where;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 *
 */
// TODO: 2020/8/21 旧的找关系类RelationFindServiceImpl实现类舍弃 处理group by sum等特殊处理，等待重构  待后续仔细重构
public class AbstractFindRelationship {
    protected ExtractRelationalData extractRelationalData;

    public AbstractFindRelationship() {
        extractRelationalData = new ExtractRelationalData();
    }
    /***
     * 针对每张物理表配置执行找关系
     * @param requestSourceRecord 请求的sourceRecord对象
     * @param targetTableList 待执行找关系的物理表配置
     * @param resultPhysicalRecords 待执行找关系处理的物理表数据
     *wz
     */
    protected void findRelationship_Loop_TargetTableInfo(SourceRecord requestSourceRecord, List<TargetTableInfo> targetTableList,
                                                       List<PhysicalRecord> resultPhysicalRecords) {
        if (targetTableList == null || targetTableList.isEmpty()) {
            return;
        }
        /**
         * 循环对每张物理表配置执行找关系
         * 异常处理解决当sourceRecord根据1个targetTableInfo找关系失败后，不影响sourceRecord根据其他targetTableInfo找关系
         */
        for (TargetTableInfo targetTableInfo : targetTableList) {
            try 
            {
                if (targetTableInfo==null) {
                    continue;
                }
                //1.获取当前请求数据对应的主表配置 该sourcePrimaryTables永远只有1条数据
                List<SourcePrimaryTable> sourcePrimaryTables = targetTableInfo.getSourcePrimaryTableByTableName(requestSourceRecord.getSourceSystem(), requestSourceRecord.getTableName());
                /**
                 * 这里再次查询数据库 判断当前在库的SCN是否已经发生变化 
                 * 如果变化异常重投
                 */
                PersistSourceRecord sourceRecordIndb=requestSourceRecord.getPersistSourceRecordInDb();
                if(sourceRecordIndb!=null&&requestSourceRecord.getScn().compareTo(sourceRecordIndb.getScn())<0){
                	String[] arr = new String[]{
                            targetTableInfo.getSourceSystem(),
                            targetTableInfo.getTargetTableName(),
                            requestSourceRecord.getSourceSystem(),
                            requestSourceRecord.getTableName(),
                            requestSourceRecord.getRowkey(),
                            requestSourceRecord.getScn(),
                            sourceRecordIndb.getScn()
                    };
                    //SourceErrorUtil.setSourceErrorCode_Stop(requestSourceRecord, "findRelationship_Loop_SourcePrimaryTable", "PHYSICAL-ERROR-1017", arr, null, "");
                	continue;
                }
                //2.根据主表配置进行找关系处理
                this.findRelationship_Loop_SourcePrimaryTable(requestSourceRecord, targetTableInfo, sourcePrimaryTables, resultPhysicalRecords);
            } 
            catch (Exception e) {
                    String[] arr = new String[]{
                            targetTableInfo.getSourceSystem(),
                            targetTableInfo.getTargetTableName(),
                            requestSourceRecord.getSourceSystem(),
                            requestSourceRecord.getTableName(),
                            requestSourceRecord.getRowkey(),
                            BusinessException.getErrorMessage(e)
                    };
                    SourceErrorUtil.setSourceErrorCode_continue(requestSourceRecord, "findRelationship_Loop_SourcePrimaryTable", "PHYSICAL-ERROR-0001", arr, e, "");
            }
        }
    }

    /**
     * 针对主表配置执行找关系处理
     * 注意事项:物理表配置中 表A inner 表B left 表C ,sourcePrimaryTable配置的是 表A, 但是当该方法的形参sourceRecord是表C的数据时,那么该方法的形参sourcePrimaryTables中只有表C的sourcePrimaryTable;表A和表B来了同理.
     * @param requestSourceRecord    当前请求的source数据
     * @param targetTableInfo        物理表配置
     * @param sourcePrimaryTables    物理表配置中的主表配置,永远只有1条数据
     * @param findPrimaryTableResult 处理结果
     * wz
     */
    private void findRelationship_Loop_SourcePrimaryTable(SourceRecord requestSourceRecord, TargetTableInfo targetTableInfo, List<SourcePrimaryTable> sourcePrimaryTables,
                                                          List<PhysicalRecord> findPrimaryTableResult) {
        if (sourcePrimaryTables == null || sourcePrimaryTables.isEmpty()) {
            return;
        }
        if(requestSourceRecord.isStop()){
        	return;
        }
        /**
         *	对每个sourcePrimaryTable配置进行循环处理 该sourcePrimaryTables其实一直只有1个sourcePrimaryTable
         */
        for (SourcePrimaryTable sourcePrimaryTable : sourcePrimaryTables) {
            /**
             * 1.先执行过滤条件，判断请求的数据是否满足过滤条件 不满足执行下一个sourcePrimaryTable
             */
            if (sourcePrimaryTable.getFilter() != null) {
            
                DefaultPersistSourceRecordFilter filter = new DefaultPersistSourceRecordFilter(sourcePrimaryTable.getFilter());
                boolean filterFlag=filter.executeFilter(requestSourceRecord.getPersistSourceRecord());
                //PrintLogUtil.printLog("执行数据的过滤条件:请求的表信息:"+requestSourceRecord.getSourceSystem()+"--"+requestSourceRecord.getTableName()+"--"+"过滤结果:"+"--"+filterFlag);
                if (!filterFlag) {
                    continue;
                }
            }
            /**
             * 基于请求的 source对象构建一个流转的physical对象
             * 这里只是做一个最简单的初始化操作，不涉及到字段赋值
             */
           
            PhysicalRecord physicalRecord = new PhysicalRecord(sourcePrimaryTable.getAlias(), requestSourceRecord, targetTableInfo);
            
            /**
             * 提取关联关系
             */
            List<RelationCondition> relationConditions = sourcePrimaryTable.getRelationCondition();
           
            /**
             * 纪录哪些表已经执行完毕找关系
             * 将当前请求的source表标记为 找完关系的状态
             */
            List<String> processedAliasList = new ArrayList<>();
            processedAliasList.add(sourcePrimaryTable.getAlias());
            /**
             * 执行 针对主表配置找关系 前的物理表数据
             * 将当前请求的source数据对应的的物理表数据 标记为  执行 针对主表配置找关系 前的物理表数据
             */
            List<PhysicalRecord> findRelationShipResult = new ArrayList<>();
            findRelationShipResult.add(physicalRecord);
            /**
             * 执行 针对主表配置的找关系
             */
            List<PhysicalRecord> physicalRecords = this.findRelationship_Loop_RelationCondition(relationConditions, findRelationShipResult, processedAliasList);
            /**
             * 4.封装找完主表配置的结果
             */
            if (physicalRecords != null && !physicalRecords.isEmpty()) {
                findPrimaryTableResult.addAll(physicalRecords);
            }
        }
    }

    /**
     * 针对关联条件执行找关系
     * 注意事项:每次找完关联条件的物理表数据,是下一次根据关联条件,执行找关系前的物理表数据
     * @param relationConditions 当前请求source数据对应的主表配置涉及的所有关联条件
     * @param findRelationShipResult 找关系前的物理表数据
     * @param processedAliasList 已找完关系的从表别名
     * @return 找关系后生成的物理对象列表
     * wz
     */
    private List<PhysicalRecord> findRelationship_Loop_RelationCondition(List<RelationCondition> relationConditions, List<PhysicalRecord> findRelationShipResult, List<String> processedAliasList) {
        if (relationConditions == null || relationConditions.isEmpty()) {
            return findRelationShipResult;
        }
        /**
         * 1.遍历关联条件集合 针对关联条件执行找关系
         */
        for (RelationCondition relationCondition : relationConditions) {
        	
            /**
             *	1.1 将找关系前的物理表数据集合另存,方便后续对 找关系前的物理表数据集合 重新赋值
             */
            List<PhysicalRecord> lastList = new ArrayList<>();
            lastList.addAll(findRelationShipResult);
            findRelationShipResult.clear();
            /**
             * 1.2 将当前执行的关联条件中的从表标记为 已找完关系状态
             */
            processedAliasList.add(relationCondition.getSlaveTableAlias());
            
            /**
             * 1.3 遍历找关系前 的物理表数据集合,针对 关联条件 查询从表数据,并针对查询后的结果 生成物理表数据
             */
            for (PhysicalRecord physicalRecord : lastList) {
                /**
                 * 1.3.1 找关系找到从表的source数据
                 */
                List<PersistSourceRecord> slaveSourceRecordList = extractRelationalData.excute(physicalRecord, relationCondition);
                //--------------------------------
                //PrintLogUtil.printLog("找关系结果--"+"主:"+relationCondition.getPrimaryTableAlias()+"--从:"+relationCondition.getSlaveTableAlias()+"--结果"+slaveSourceRecordList.size());
                //--------------------------------
				/*
				 *1.3.2 根据 关联关系 和 查询从表结果,判断是否生成物理表数据
				 * 关联关系为内关联,且从表数据为空,则不生成物理表数据
				 */
                JoinTypeEnum relationType = relationCondition.getJoinType();
                if ((null == slaveSourceRecordList || slaveSourceRecordList.isEmpty())
                        && relationType == JoinTypeEnum.INNER) {
                    continue;
                }
                /*
                 *1.3.3 对从表数据执行filter过滤,不满足过滤条件的不生成物理表数据
                 */
                if (slaveSourceRecordList != null && !slaveSourceRecordList.isEmpty()) {
                    SourcePrimaryTable slaveSourcePrimaryTable = relationCondition.getTargetTable();
                    slaveSourceRecordList = slaveSourceRecordList.stream().filter(slavePersistSourceRecord -> {
                        DefaultPersistSourceRecordFilter filter = new DefaultPersistSourceRecordFilter(slaveSourcePrimaryTable.getFilter());
                        return filter.executeFilter(slavePersistSourceRecord);
                    }).collect(Collectors.toList());
                }
                //--------------------------------
                //PrintLogUtil.printLog("  找关系后执行filter结果--"+"主:"+relationCondition.getPrimaryTableAlias()+"--从:"+relationCondition.getSlaveTableAlias()+"--结果"+slaveSourceRecordList.size());
                //--------------------------------
                /*
                 * 1.3.4 根据 找关系前的物理表数据 和 找到的从表数据 重新构造 物理表数据
                 */
                List<PhysicalRecord> physicalRecordList = physicalRecord.getPhysicalRecordByPersistSourceRecord(physicalRecord, slaveSourceRecordList, relationCondition.getSlaveTableAlias(), relationType);

                /*
                 * 1.3.4 将此次找完关系生成的物理表数据 设置为下一次找关系前的物理表数据
                 */
                findRelationShipResult.addAll(physicalRecordList);
            }
            /*
             *1.4 处理关联条件中的子关联条件
             */
            List<RelationCondition> paramChildRelationConditions = new ArrayList<>();//待处理的从属关系
            List<RelationCondition> childRelationConditions = relationCondition.getChildRelationConditions();
            for (RelationCondition childRelationCondition : childRelationConditions) {
                //判断从表是否执行过找关系
                if (!processedAliasList.contains(childRelationCondition.getSlaveTableAlias())) {
                    paramChildRelationConditions.add(childRelationCondition);
                }
            }
            /*
             *1.5 关联条件的子关联田间不为空,针对 子关联条件 执行找关系
             */
            if (paramChildRelationConditions != null && paramChildRelationConditions.size() > 0) {
                findRelationship_Loop_RelationCondition(paramChildRelationConditions, findRelationShipResult, processedAliasList);
            }
        }
        /*
         *2. 返回 找完1张主表配置中所有关联条件 的物理表数据集合
         */
        return findRelationShipResult;
    }

}
