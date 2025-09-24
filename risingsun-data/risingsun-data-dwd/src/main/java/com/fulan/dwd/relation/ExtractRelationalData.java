package com.fulan.dwd.relation;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.json.filter.service.impl.DefaultPersistSourceRecordFilter;
import com.fulan.dwd.json.model.Condition;
import com.fulan.dwd.json.model.RelationCondition;
import com.fulan.ods.enumeration.TableTypeEnum;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.util.CreateRowkey;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
/**
 * 根据1条关联关系执行找关系的实现步骤
 * wz
 */
public class ExtractRelationalData extends AbstractExtractRelationalData{
	/**
	 * 根据1条关系条件执行找关系的实现步骤
	 * @param physicalRecord 物理表数据
	 * @param relationCondition 待执行的关系条件
	 * @return 找完关系后的物理表数据
	 * wz
	 */
	public List<PersistSourceRecord> excute(PhysicalRecord physicalRecord, RelationCondition relationCondition){
		/**
		 * 1.判断从表的关联字段是否为从表的主键字段 true-->是
		 */
		boolean isRowkey = this.isRowkey(relationCondition);
		/**
		 * 2.查询从表数据
		 */
		if (isRowkey) {
			/**
			 * 从表的关联字段为主键字段,直接查询source表数据
			 */
			return this.getSlaveSourceByRowkey(physicalRecord,relationCondition);
		}else {
			/**
			 * 从表的关联字段为索引字段,先查询索引表,再根据索引表查询source表
			 */
			return this.getSlaveSourceByIndex(physicalRecord,relationCondition);
		}
	}
	
    /**
     * 本类实现的是关联字段是从表的rowkey，直接根据关联知道查询从表的source表
     * @param physicalRecord 待找关系待完善的物理对象
     * @param relationCondition 关系
     * @return 根据relationCondition关系找到从表的数据
     */
    protected List<PersistSourceRecord> getSlaveSourceByRowkey(PhysicalRecord physicalRecord, RelationCondition relationCondition){
        List<PersistSourceRecord> resultList=new ArrayList<>();
        /**
         * 提取从表的关联字段
         */
        String[] slaveColumns = relationCondition.getSlaveSourceRecordColumns();
        /**
         * 如果关联条件包含非法字段名着抛出异常
         */
        for (String slaveColumn : slaveColumns) {
            if (StringUtils.isBlank(slaveColumn)) {
                throw new BusinessException("JSONCONFIG-1006",
                        new Object[] { 
                				relationCondition.getTargetTableInfo().getTargetTableName(),
                				relationCondition.getTargetTableInfo().getOrder().toString(),
                                relationCondition.getSlaveTableSystem(), 
                                relationCondition.getSlaveTableName(),
                                relationCondition.getSlaveTableAlias() });
            }
        }
        /**
         * 提取关系中主表的字段
         */
        String[] srcColumns=relationCondition.getPrimarySourceRecordColumns();
        /**
         * 从srcSourceRecord中提取对应的字段值
         */
        String[] srcColVals=physicalRecord.getColumnValues(relationCondition.getPrimaryTableAlias(),srcColumns);
        /**
         * 查询数据库提取数据 wz
         */
        String slaveTableSystem = relationCondition.getSlaveTableSystem();
        String slaveTableName = relationCondition.getSlaveTableName();
        PersistSourceRecord persistSourceRecord=sourceDao.findSourceByRelationColInfo(slaveTableSystem, slaveTableName, relationCondition.getSlaveSourceRecordColumns(), srcColVals);
        if(persistSourceRecord!=null && persistSourceRecord.getPrepareSaveColsMap().size()>0){
            Condition filter =relationCondition.getTargetTable().getFilter();
            DefaultPersistSourceRecordFilter sourcefilter = new DefaultPersistSourceRecordFilter(filter);
            if (sourcefilter.executeFilter(persistSourceRecord)) {
                persistSourceRecord.setTableType(TableTypeEnum.SOURCE);
                resultList.add(persistSourceRecord);
            }

        }
        return resultList;
    }
    /**
     * 本例实现根据索引查询被关联表的数据
     * @param physicalRecord 待找关系待完善的物理对象
     * @param relationCondition
     * @return
     */
    protected List<PersistSourceRecord> getSlaveSourceByIndex(PhysicalRecord physicalRecord, RelationCondition relationCondition){
        List<PersistSourceRecord> resultList=new ArrayList<>();
       
        /**
         * 提取从表的关联字段
         */
        String[] slaveColumns = relationCondition.getSlaveSourceRecordColumns();
        /**
         * 如果关联条件包含空着抛出异常
         */
        for (String slaveColumn : slaveColumns) {
        	if (StringUtils.isBlank(slaveColumn)) {
                throw new BusinessException("JSONCONFIG-1007",
                        new Object[] { 
                				relationCondition.getTargetTableInfo().getTargetTableName(),
                				relationCondition.getTargetTableInfo().getOrder().toString(),
                                relationCondition.getSlaveTableSystem(), 
                                relationCondition.getSlaveTableName(),
                                relationCondition.getSlaveTableAlias() });
            }
        }
        /**
         * 找到对应的索引名
         */
        SourceTableConfig slaveSourceTableConfig=SourceTableConfigCache.getSourceTableConfig(relationCondition.getSlaveTableSystem(),
                relationCondition.getSlaveTableName());
        String indexAlias = slaveSourceTableConfig.getIndexAlias(slaveColumns);
        if(StringUtil.isEmpty(indexAlias)){
            //PrintLogUtil.println("--------------缺失索引配置：table = "+relationCondition.getSlaveTableName()+indexAlias+";columns="+ Arrays.stream(slaveColumns).collect(Collectors.joining(";")));
        	throw new BusinessException(
                    "JSONCONFIG-1010",
                    new String[] { slaveSourceTableConfig.getSourceSystem(),
                            slaveSourceTableConfig.getTableName(),
                            StringUtils.join(slaveColumns, ",") });
        }
        
        /**
         * 提取关系中主表的字段
         */
        String[] srcColumns=relationCondition.getPrimarySourceRecordColumns();
        /**
         * 从srcSourceRecord中提取对应的字段值
         */
        String[] srcColVals=physicalRecord.getColumnValues(relationCondition.getPrimaryTableAlias(),srcColumns);
        /**
         * 如果组成字段有空值不执行查询操作
         */
        if(srcColVals==null){
            return resultList;
        }
        for(String temp:srcColVals){
            if (StringUtils.isBlank(temp)){
                return resultList;
            }
        }
        /**
         * 创建index索引
         */
        String rowkey = CreateRowkey.getIndexRowkey(slaveSourceTableConfig.getSourceSystem(),
				slaveSourceTableConfig.getTableName(), indexAlias, relationCondition.getSlaveSourceRecordColumns(),
				srcColVals);
        /***
         * 从JSON配置中提取被关联对象的filter
         */
        Condition filter =relationCondition.getTargetTable().getFilter();
        /**
         * rowkey的前缀进行数据查询
         */
        resultList = findPersitSourceRecordByIndex(slaveSourceTableConfig.getSourceSystem(), slaveSourceTableConfig.getTableName(), indexAlias, rowkey);
        /**
         * 对查询的结果进行filter过滤
         */
        List<PersistSourceRecord> sourceList=new ArrayList<PersistSourceRecord>();
        if(resultList.isEmpty()){
            return sourceList;
        }
        if(filter != null){
        	for(PersistSourceRecord indexRecord:resultList){
        		 DefaultPersistSourceRecordFilter sourcefilter = new DefaultPersistSourceRecordFilter(filter);
        		 if (sourcefilter.executeFilter(indexRecord)) {
        			 sourceList.add(indexRecord);
                 }
        	}
        }else{
            sourceList.addAll(resultList);
        }
        return sourceList;
    }
}
