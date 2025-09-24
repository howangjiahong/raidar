package com.fulan.dwd.relation;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.constants.DwdConstants;
import com.fulan.dwd.json.filter.service.impl.DefaultPersistSourceRecordFilter;
import com.fulan.dwd.json.model.Condition;
import com.fulan.dwd.json.model.RelationCondition;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.relation.filter.model.RelationFilter;
import com.fulan.dwd.relation.filter.service.impl.PersistSourceReordRelationFilter;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.dao.IOdsDao;
import com.fulan.ods.enumeration.TableTypeEnum;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.source.config.model.SourceTableIndexConfig;
import com.fulan.ods.source.dao.impl.SourceHBaseDaoImpl;
import com.fulan.ods.util.CreateRowkey;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.filter.CompareFilter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.filter.SingleColumnValueFilter;
import org.apache.hadoop.hbase.util.Bytes;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class AbstractExtractRelationalData {
	protected IOdsDao sourceDao;
    public AbstractExtractRelationalData(){
    	sourceDao = new SourceHBaseDaoImpl();

    }
    /**
     * 判断从表的关联字段是否为主键字段
     * @param relationCondition 关联条件
     * @return true-->从表的关联字段是主键字段
     * wz
     */
    protected boolean isRowkey(RelationCondition relationCondition){
    	/**
    	 * 读取从表的SOURCE_CONFIG配置文件
    	 */
        String slaveTableSystem = relationCondition.getSlaveTableSystem();
        String slaveTableName = relationCondition.getSlaveTableName();
        SourceTableConfig slaveSourceTableConfig= SourceTableConfigCache.getSourceTableConfig(slaveTableSystem, slaveTableName);
        if (slaveSourceTableConfig==null) {
            throw new BusinessException("JSONCONFIG-1005", new Object[] { relationCondition.getTargetTableInfo().getTableKey(), slaveTableName, slaveTableSystem });
        }
        /**
         * 使用关联条件的字段与从表的主键进行比较，如果相同表示使用主键关联
         */
        String[] slaveColumns = relationCondition.getSlaveSourceRecordColumns();
        return slaveSourceTableConfig.isRowkey(slaveColumns);
    }
    
    /**
     * 根据索引数据查询对应的source数据
     * 1、如果索引数据是别标记过Effective=0(表示无效)直接使用索引的数据生成PersistSourceRecord,  todo why
     *
     * 2、否则根据索引的数据查询对应的SourceRecord数据，使用SourceRecord的数据生成PersistSourceRecord
     * @param indexList 找到的索引表的数据
     * @return
     */
    private List<PersistSourceRecord> querySourceRecordBaseSourceIndex(List<PersistSourceRecord> indexList,String priRowkey) {
        List<PersistSourceRecord> resultList = new ArrayList<PersistSourceRecord>();
        // TODO: 2020/8/27 此处只做简单的根据index找source,找到source说明找到关系,找不到source说明找不到关系
        for (PersistSourceRecord indexPersistSourceRecord : indexList) {
            String indexRowkey = indexPersistSourceRecord.getRowkey();
            String sourceRowkey = indexRowkey.substring(priRowkey.length() + 1);
            String sourceSystem = indexPersistSourceRecord.getSourceSystem();
            String tableName = indexPersistSourceRecord.getTableName();
            Map<String, String> rowMap = sourceDao.getRowMap(Constants.SOURCE_PARTION + sourceSystem + Constants.SPLIC_TOPIC + tableName, sourceRowkey);
            if(rowMap==null||rowMap.isEmpty()){
            	continue;
            }
            PersistSourceRecord persistSourceRecord = new PersistSourceRecord(sourceSystem, tableName, sourceRowkey, rowMap, TableTypeEnum.SOURCE);
            resultList.add(persistSourceRecord);
        }
        return resultList;
    }
    /**
     * 查询source的数据，根据索引的数据查询source数据
     * @param sourceSystem
     * @param tableName
     * @param indexAlias
     * @param rowkey
     * @return
     */
    public List<PersistSourceRecord> findPersitSourceRecordByIndex(String sourceSystem, String tableName, String indexAlias, String rowkey){
    	 List<PersistSourceRecord> indexList = sourceDao.findPersitSourceRecordByIndex(sourceSystem,tableName, indexAlias, rowkey,null);
    	 List<PersistSourceRecord> sourceList=this.querySourceRecordBaseSourceIndex(indexList, rowkey);
    	 return sourceList;
    }
    /**
     * 根据索引前缀scan数据
     * 旧办法，此方法暂时考虑启用 
     * @param sourceSystem
     * @param tableName
     * @param indexAlias
     * @param rowkey
     * @param filter
     * @param rFilter
     * @return
     */
    @Deprecated
    protected List<PersistSourceRecord> findPersitSourceRecordByIndex(String sourceSystem, String tableName, String indexAlias, String rowkey,
                                                                    DefaultPersistSourceRecordFilter filter, PersistSourceReordRelationFilter rFilter) {
        List<RelationFilter> relationFilterList = rFilter.executeFilter(sourceSystem, tableName);
        FilterList filterList = null;
        FilterList orFilterList=null;
        boolean existsOr=false;

        if(relationFilterList != null){
            filterList = new FilterList(FilterList.Operator.MUST_PASS_ALL );
            orFilterList=new FilterList(FilterList.Operator.MUST_PASS_ONE );
            outer : for(RelationFilter relationFilter : relationFilterList){
                SingleColumnValueFilter filter1 = null;
                if("<>".equals(relationFilter.getExpression())){
                    filter1 = new SingleColumnValueFilter(Bytes.toBytes("pi"),Bytes.toBytes(relationFilter.getLeftValue()), CompareFilter.CompareOp.NOT_EQUAL,Bytes.toBytes(relationFilter.getRightValue()[0]));
                }else if("=".equals(relationFilter.getExpression())){
                    filter1 = new SingleColumnValueFilter(Bytes.toBytes("pi"),Bytes.toBytes(relationFilter.getLeftValue()), CompareFilter.CompareOp.EQUAL,Bytes.toBytes(relationFilter.getRightValue()[0]));
                }else if(">".equals(relationFilter.getExpression())){
                    filter1 = new SingleColumnValueFilter(Bytes.toBytes("pi"),Bytes.toBytes(relationFilter.getLeftValue()), CompareFilter.CompareOp.GREATER,Bytes.toBytes(relationFilter.getRightValue()[0]));
                }else if(">=".equals(relationFilter.getExpression())){
                    filter1 = new SingleColumnValueFilter(Bytes.toBytes("pi"),Bytes.toBytes(relationFilter.getLeftValue()), CompareFilter.CompareOp.GREATER_OR_EQUAL,Bytes.toBytes(relationFilter.getRightValue()[0]));
                }else if("<".equals(relationFilter.getExpression())){
                    filter1 = new SingleColumnValueFilter(Bytes.toBytes("pi"),Bytes.toBytes(relationFilter.getLeftValue()), CompareFilter.CompareOp.LESS,Bytes.toBytes(relationFilter.getRightValue()[0]));
                }else if("<=".equals(relationFilter.getExpression())){
                    filter1 = new SingleColumnValueFilter(Bytes.toBytes("pi"),Bytes.toBytes(relationFilter.getLeftValue()), CompareFilter.CompareOp.LESS_OR_EQUAL,Bytes.toBytes(relationFilter.getRightValue()[0]));
                }else if (StringUtils.equals("in", relationFilter.getExpression())) {
                    String[] rightValue = relationFilter.getRightValue();
                    for (String rightVal : rightValue) {
                        orFilterList.addFilter(new SingleColumnValueFilter(Bytes.toBytes("pi"),Bytes.toBytes(relationFilter.getLeftValue()), CompareFilter.CompareOp.EQUAL,Bytes.toBytes(rightVal)));
                        existsOr=true;
                    }

                    continue outer;
                } else if (StringUtils.equalsIgnoreCase("notin", relationFilter.getExpression())) {
                    String[] rightValue = relationFilter.getRightValue();
                    for (String rightVal : rightValue){
                    	filterList.addFilter(new SingleColumnValueFilter(Bytes.toBytes("pi"),Bytes.toBytes(relationFilter.getLeftValue()), CompareFilter.CompareOp.NOT_EQUAL,Bytes.toBytes(rightVal)));
                    }
                    continue outer;
                }

                if(filter1 != null){
                    filterList.addFilter(filter1);
                    if(existsOr){
                        filterList.addFilter(orFilterList);
                    }

                }

            }
        }

        List<PersistSourceRecord> list = sourceDao.findPersitSourceRecordByIndex(sourceSystem,tableName, indexAlias, rowkey,filterList);

        for(Iterator<PersistSourceRecord> iter = list.iterator(); iter.hasNext();){
            PersistSourceRecord record = iter.next();
            if(!filter.executeFilter(record)){
                iter.remove();
            }
        }
        return list;
    }
     
}
