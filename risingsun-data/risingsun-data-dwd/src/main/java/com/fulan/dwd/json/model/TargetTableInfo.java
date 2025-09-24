package com.fulan.dwd.json.model;



import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.json.enumeration.SpecialHandlerTypeEnum;
import com.fulan.dwd.json.utils.ParamAnalysis;
import com.fulan.ods.constants.SourceContants;
import com.fulan.ods.enumeration.DataTypeEnum;
import com.fulan.ods.enumeration.ParamTypeEnum;
import com.fulan.ods.source.config.model.SourceTableIndexConfig;

import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

/**
 * 目标表对象
 *
 * @author Kim
 */
public class TargetTableInfo extends BaseModel {


	/**
	 *
	 */
	private static final long serialVersionUID = 1L;

	// 每个目标表的rowKey所依赖的所有源表别名以及字段
	private Map<String, Set<String>> targetTableRowKeyRely = new HashMap<>();
	//条件中的强关联源表源字段
	private Map<String, Set<String>> targetTableStrongConditionRely = new HashMap<>();

	// 目标表中所有源表依赖的源列  key是源表别名,value是与他有关联的其余源表(where t1.id = t2.code) t1和t2会相互关联 TODO 重新做初始化
	//弱关联(包括了条件中的leftJoin和字段中的和column里面的字段)
	//目标表中字段使用到的源表的列名
	private Map<String, Set<String>> sourceTableAliasRelySourceColumns = new HashMap<>();
	//目标表中所有源表影响的目标列
	private Map<String, Set<String>> sourceTableAliasRelyTargetColumns = new HashMap<>();

	private String sourceSystem; // 来源系统

	private String targetTableName; // 目标表名称

	private String srcBranchcode;

	private String rowKey[] = new String[0]; // rowKey的组装表达式

	private Integer order; // order

	private String targetScn[] = new String[0];

	private SourcePrimaryTable sourcePrimaryTable; // 关联查询的源表中的主表

	private Condition where; // where条件

	private List<Relation> relations = new ArrayList<>(); // 关联查询的从表查询条件组(包含关系)

	private List<CombinationMap> combinationMap; // 组合字段信息

	private Map<String,CombinationMap> combinationColMap = new HashMap<>();

	private List<Column> columnList; // 列信息

	private List<Column> groupColumnList = new ArrayList<>();

	private Map<String, Column> columnMap = new HashMap<>();

	private Map<String, SourcePrimaryTable> priTableMap = new HashMap<>();

	private Map<String, List<SourcePrimaryTable>> sourcePrimaryTableIndex = new HashMap<>();

	private SourceTableIndexConfig[] indexTables = new SourceTableIndexConfig[0];

	private String tableKey;
	
	

	private void addSourcePrimaryTableToIndex(SourcePrimaryTable table) {
		List<SourcePrimaryTable> list = this.sourcePrimaryTableIndex.get(table.getTableName());
		if (list == null) {
			list = new ArrayList<SourcePrimaryTable>();
			this.sourcePrimaryTableIndex.put(table.getTableName(), list);
		}
		list.add(table);
	}


    /**
     * 根据目标字段名查询源表名
     */
    public String  getTableNameByColumns(String colums){
        Set<String> tableNameKey = this.sourceTableAliasRelyTargetColumns.keySet();
        for (String key : tableNameKey) {
            Set<String> columsSet = this.sourceTableAliasRelyTargetColumns.get(key);
            if(columsSet.contains(colums)){
                return key;
            }
        }
        return null;
    }

	/**
	 * 参数：系统号.表名
	 *
	 * @param tableName
	 * @return
	 */
	public List<SourcePrimaryTable> getSourcePrimaryTableByTableName(String tableName) {
		return this.sourcePrimaryTableIndex.get(tableName);
	}

	/**
	 * 提取表名在配置中有几个别名
	 * @param sourceSystem
	 *            系统号
	 * @param tableName
	 *            表名
	 * @return
	 */
	public List<SourcePrimaryTable> getSourcePrimaryTableByTableName(String sourceSystem, String tableName) {
		String key = sourceSystem + SourceContants.TABLE_SEP + tableName;
		return this.sourcePrimaryTableIndex.get(key);
	}

	public String getTableKey() {
		return this.tableKey;
	}

	public void initTableKey() {
		StringBuilder sb = new StringBuilder();
		if(StringUtil.isEmpty(this.getSourceSystem())){
			sb.append(this.targetTableName)
			.append(SourceContants.TABLE_SEP).append(this.getOrder());
		}
		else
		{
			sb.append(this.getSourceSystem()).append(SourceContants.TABLE_SEP).append(this.targetTableName)
			.append(SourceContants.TABLE_SEP).append(this.getOrder());
		}
		
		this.tableKey = sb.toString();
	}

	public String getSourceSystem() {
		return sourceSystem;
	}

	public void setSourceSystem(String sourceSystem) {
		this.sourceSystem = sourceSystem;
	}

	public String getTargetTableName() {
		return targetTableName;
	}

	public void setTargetTableName(String targetTableName) {
		this.targetTableName = targetTableName;
	}

	public String[] getRowKey() {
		return rowKey;
	}

	public void setRowKey(String[] rowKey) {
		this.rowKey = rowKey;
	}

	public SourcePrimaryTable getSourcePrimaryTable() {
		return sourcePrimaryTable;
	}

	public String getSrcBranchcode() {
		return srcBranchcode;
	}

	public void setSrcBranchcode(String srcBranchcode) {
		this.srcBranchcode = srcBranchcode;
	}

	//	public void setSourcePrimaryTable(SourcePrimaryTable sourcePrimaryTable) {
//		this.sourcePrimaryTable = sourcePrimaryTable;
//		this.priTableMap.put(sourcePrimaryTable.getAlias().toUpperCase(), sourcePrimaryTable);
//		addSourcePrimaryTableToIndex(sourcePrimaryTable);
//	}

	public void setSourcePrimaryTable(SourcePrimaryTable sourcePrimaryTable) {
		this.sourcePrimaryTable = sourcePrimaryTable;
		this.priTableMap.put(sourcePrimaryTable.getAlias().toUpperCase(), sourcePrimaryTable);
		//主表中也配置source功能，如果是source==false，则不进行查找
		if(sourcePrimaryTable.isSource())
			addSourcePrimaryTableToIndex(sourcePrimaryTable);
	}

	public Condition getWhere() {
		return where;
	}

	public void setWhere(Condition where) {
		this.where = where;
	}

	public List<Relation> getRelations() {
		return relations;
	}

	public void setRelations(List<Relation> relations) {
		this.relations = relations;
		for (Relation relation : relations) {
			SourcePrimaryTable table = new SourcePrimaryTable();
			table.setAlias(relation.getAlias());
			table.setTableName(relation.getSourceTableName());
			table.setJoinType(relation.getRelationType());
			table.setExceptAlias(relation.getExceptAlias());
			this.priTableMap.put(relation.getAlias().toUpperCase(), table);
			if(relation.isSource())
				addSourcePrimaryTableToIndex(table);

			table.setFilter(relation.getFilter());
		}

		for (Relation relation : relations) {
			SourcePrimaryTable targetTable = this.priTableMap.get(relation.getAlias().toUpperCase());
			SourcePrimaryTable srcTable = this.priTableMap.get(relation.getRelationSrcSourceTableName().toUpperCase());
			RelationCondition lineLeft = new RelationCondition(srcTable, targetTable, relation,false);
			srcTable.getRelationCondition().add(lineLeft);
			lineLeft.setTargetTableInfo(this);
			RelationCondition lineRight = new RelationCondition(targetTable, srcTable, relation,true);
			targetTable.getRelationCondition().add(lineRight);
			lineRight.setTargetTableInfo(this);
		}
	}

	public Map<String, SourcePrimaryTable> getPriTableMap() {
		return priTableMap;
	}

	public SourcePrimaryTable getSourcePrimaryTableByAlias(String tableAlias) {
		return this.priTableMap.get(tableAlias);
	}

	public List<CombinationMap> getCombinationMap() {
		return combinationMap;
	}

	public Map<String,CombinationMap> getCombinationColMap() {
		return combinationColMap;
	}

	public void setCombinationMap(List<CombinationMap> combinationMap) {
		this.combinationMap = combinationMap;
		if(this.combinationMap != null){
			for(CombinationMap item:this.combinationMap){
				this.combinationColMap.put(item.getAlias(), item);
			}
		}
	}

	public List<Column> getColumnList() {
		return columnList;
	}

	public void setColumnList(List<Column> columnList) {
		this.columnList = columnList;
		if (this.columnList != null && !this.columnList.isEmpty()) {
			for (Column col : this.columnList) {
				this.columnMap.put(col.getDstColumnName(), col);
				Parameter parameter = ParamAnalysis.paramAnalysis(col.getSrcColumnName());
				if(ParamTypeEnum.HANDLE.equals(parameter.getType())){
					SpecialHandleConfig config = (SpecialHandleConfig)parameter.getValue();

					col.setSpecialHandle(config);
					if(config != null && config.getHandleType() == SpecialHandlerTypeEnum.GROUP){
						DataTypeEnum dataType = config.getDataType();
						int pointNum = config.getPointNum();
						String formatter = config.getFormatter();
						if (dataType != null)
							col.setDataType(dataType.getDataType());

						if (StringUtils.isNotBlank(formatter))
							col.setFormatter(formatter);

						if (pointNum > 0)
							col.setPointNum(pointNum);

						this.groupColumnList.add(col);
					}
				}
			}
		}
	}

	public boolean hasGroupColumn(){
		return this.groupColumnList!= null && !this.groupColumnList.isEmpty();
	}

	public List<Column> getGroupColumnList() {
		return groupColumnList;
	}

	public Column getColumnByDstColName(String colName) {
		return this.columnMap.get(colName);
	}

	/**
	 * 取得 order
	 *
	 * @return order
	 */
	public Integer getOrder() {
		return order;
	}

	/**
	 * 设定 order
	 *
	 * @param order
	 *
	 */
	public void setOrder(Integer order) {
		this.order = order;
	}

	public String[] getTargetScn() {
		return targetScn;
	}

	public void setTargetScn(String[] targetScn) {
		this.targetScn = targetScn;
	}

	// 2018/2/2 新增客户号查询保单，保单号查询客户索引表逻辑 START
	public SourceTableIndexConfig[] getIndexTables() {
		return indexTables;
	}

	public void setIndexTables(SourceTableIndexConfig[] indexTables) {
		this.indexTables = indexTables;

	}

	private Set<String> getRelySourceTableNameByType(String sourceTableSystem, String sourceTableName, String sourceTableAlias, String[] colNames, JoinTypeEnum joinType) {
		Set<String> result = new HashSet<>();
		if (joinType == JoinTypeEnum.INNER) {
			checkRequiredType(targetTableStrongConditionRely, sourceTableAlias, colNames, result, joinType);
			checkRequiredType(targetTableRowKeyRely, sourceTableAlias, colNames, result, joinType);
			//弱依赖
		} else {
			Map<String, String> paramColMap = new HashMap<>();
			for (String colName : colNames){
				paramColMap.put(colName, colName);
			}
				

			String systemAndTableName = sourceTableSystem + SourceContants.TABLE_SEP + sourceTableName;
			List<SourcePrimaryTable> sourcePrimaryTables = this.getSourcePrimaryTableByTableName(systemAndTableName);
			//弱依赖
			if (sourcePrimaryTables != null && !sourcePrimaryTables.isEmpty())
				for (SourcePrimaryTable sourcePrimaryTable : sourcePrimaryTables) {
					List<String> aliasList = new ArrayList<>();
					setRelyTable(result, sourcePrimaryTable.getRelationCondition(), paramColMap, sourceTableAlias, aliasList);
				}
		}
		//把当前源表去掉
		result.remove(sourceTableAlias);
		return result;
	}

	/**
	 * 获取强关联的源表
	 * @param sourceTableSystem
	 * @param sourceTableName
	 * @param sourceTableAlias
	 * @param colNames
	 * @return
	 */
	public Set<String> getStrongRelySourceTableName(String sourceTableSystem, String sourceTableName, String sourceTableAlias, String[] colNames) {
		return this.getRelySourceTableNameByType(sourceTableSystem, sourceTableName, sourceTableAlias, colNames, JoinTypeEnum.INNER);
	}

	/**
	 * 获取弱关联的源表
	 * @param sourceTableSystem
	 * @param sourceTableName
	 * @param sourceTableAlias
	 * @param colNames
	 * @return
	 */
	public Set<String> getWeaklyRelySourceTableName(String sourceTableSystem, String sourceTableName, String sourceTableAlias, String[] colNames) {
		return this.getRelySourceTableNameByType(sourceTableSystem, sourceTableName, sourceTableAlias, colNames, JoinTypeEnum.LEFT);
	}

	/**
	 * 如果是强关联,就返回rowKey依赖的源表
	 * @param sourceTableAlias
	 * @param colNames
	 * @param result
	 * @param joinType
	 */
	public void checkRequiredType(Map<String, Set<String>> relationMap, String sourceTableAlias, String[] colNames, Set<String> result, JoinTypeEnum joinType) {

		if (!relationMap.containsKey(sourceTableAlias))
			return;

		Set<String> sourceTableRelyColumns = getTargetTableRowKeyRelyAlias(sourceTableAlias);
		// 1、获取目标表所有依赖的源表 统一都是别名
		// 2、获取和当前源表有关系的表
		// 3、通过查找rowKey依赖的源表方法过滤是内连接还是外连接
		// 如果主键依赖的字段包含当前源表,说明都是强依赖
		//如果源表在rowKey依赖的表中,把其他表也加进去,得校验字段是否包含当前表的字段
		if (sourceTableRelyColumns != null)
			for (String relyColumn : colNames)
				if (sourceTableRelyColumns.contains(relyColumn)) {
					result.addAll(relationMap.keySet());
					break;
				}
	}

	/**
	 * 根据是否强关联添加依赖的源表
	 * @param result
	 * @param relationConditions
	 * @param paramColMap
	 * @param sourceTableName
	 * @param aliasList
	 */
	private void setRelyTable(Set<String> result, List<RelationCondition> relationConditions,
							  Map<String, String> paramColMap, String sourceTableName, List<String> aliasList) {
		// 递归condition,找关系
		for (RelationCondition relationCondition : relationConditions) {
			String targetTable = getTargetTable(relationCondition, sourceTableName);
			// 标记当前别名已经找完, 为了兼容条件中不含传过来的源表的情况
			if (StringUtils.isBlank(targetTable))
				continue;
			aliasList.add(targetTable);

			List<RelationCondition> paramChildRelationConditions = new ArrayList<>();
			for (RelationCondition childRelationCondition : relationCondition.getChildRelationConditions())
				if (!aliasList.contains(targetTable))
					paramChildRelationConditions.add(childRelationCondition);

			// 找到当前记录的最后一级条件数据
			if (paramChildRelationConditions != null && paramChildRelationConditions.size() > 0)
				setRelyTable(result, relationCondition.getChildRelationConditions(), paramColMap, sourceTableName, aliasList);

				//当源表在条件中出现的时候(左边或者右边)
			else if (checkTargetTable(sourceTableName, relationCondition.getPrimaryTableAlias()))
				setResult(result, paramColMap, relationCondition, relationCondition.getSlaveTableAlias(),
						relationCondition.getPrimarySourceRecordColumns());
			else if (checkTargetTable(sourceTableName, relationCondition.getSlaveTableAlias()))
				setResult(result, paramColMap, relationCondition, relationCondition.getPrimaryTableAlias(),
						relationCondition.getSlaveSourceRecordColumns());
		}
	}

	private String getTargetTable(RelationCondition relationCondition, String sourceTableName) {
		if (checkTargetTable(sourceTableName, relationCondition.getPrimaryTableAlias()))
			return relationCondition.getSlaveTableAlias();
		else if (checkTargetTable(sourceTableName, relationCondition.getSlaveTableAlias()))
			return relationCondition.getPrimaryTableAlias();
		return null;
	}

	private void setResult(Set<String> result, Map<String, String> paramColMap,
						   RelationCondition relationCondition, String relyTableName, String[] sourceRecordColumns) {
		boolean exists = checkColumnRely(sourceRecordColumns, paramColMap);
		//兼容关联表不存在的情况 (StringUtils.isNotBlank(relyTableName))
		if (exists && StringUtils.isNotBlank(relyTableName))
			//这里只处理弱依赖,会被置成强关联,所以注释
//			if (relationCondition.getJoinType() == JoinTypeEnum.LEFT)
			result.add(relyTableName);
	}

	private boolean checkTargetTable(String sourceTableName, String primaryTableAlias) {
		return primaryTableAlias != null && primaryTableAlias.equals(sourceTableName);
	}

	/**
	 * 校验变更的字段是否在关联的字段中
	 * @param conditionCol
	 * @param paramColMap
	 * @return
	 */
	private boolean checkColumnRely(String[] conditionCol, Map<String, String> paramColMap) {
		for (String colName : conditionCol)
			if (StringUtils.equals(colName, paramColMap.get(colName)))
				return true;
		return false;
	}

	/**
	 * 初始化每个目标表的索引字段所依赖的目标表集合
	 *
	 * @author Kim
	 */
	public void initTargetTableRowKeyRely() {
		// 缓存combinationMap
		Map<String, SpecialHandleConfig> combinationMapCache = new HashMap<>();
		for (CombinationMap combinationMap : this.getCombinationMap())
			combinationMapCache.put(combinationMap.getAlias(), combinationMap.getSpecialHandle());

		for (String rowKey : getRowKey()) {
			Parameter paramAnalysis = ParamAnalysis.paramAnalysis(rowKey);
			if (paramAnalysis.getType() != ParamTypeEnum.VARIABLE)
				continue;

			findTableAliasByCombindMap((String) paramAnalysis.getValue(), combinationMapCache);
		}
	}

	/**
	 * 初始化每个目标表的源表字段依赖关系
	 */
	public void initSourceAliasRelyColumns() {
		// 初始化rowKey的表 initRowKeyRely已经初始化rowKey相关的了
		initColumns();
		// 初始化filter的表
		// 初始化where的表
		initFilter();
	}

	private void findTableAliasByCombindMap(String paramValue, Map<String, SpecialHandleConfig> combinationMapCache) {
		if (hasTableAlias(paramValue))
			//初始化的时候加上columnName
			addCache(targetTableRowKeyRely, getTableByAliasByColumn(paramValue), getColumnName(paramValue));
		else {
			// 如果map的直接alias找不到当前属性名,就找遍历Map找子集
			SpecialHandleConfig specialHandleConfig = combinationMapCache.get(paramValue);
			if (specialHandleConfig == null) {
				Set<Entry<String, SpecialHandleConfig>> entrySet = combinationMapCache.entrySet();
				for (Entry<String, SpecialHandleConfig> entry : entrySet) {
					SpecialHandleConfig value = entry.getValue();
					// 便利所有参数,找出列名
					rowKeyAnalysis(value.getParameters(), combinationMapCache);
				}
			} else {
				List<Object> parameters = specialHandleConfig.getParameters();
				rowKeyAnalysis(parameters, combinationMapCache);
			}
		}
	}

	private void rowKeyAnalysis(List<Object> parameters, Map<String, SpecialHandleConfig> combinationMapCache) {
		for (Object object : parameters) {
			Parameter paramAnalysis = ParamAnalysis.paramAnalysis(object);
			if (paramAnalysis.getType() == ParamTypeEnum.VARIABLE) {
				String rowKeyRely = (String) paramAnalysis.getValue();
				findTableAliasByCombindMap(rowKeyRely, combinationMapCache);
			} else if (paramAnalysis.getType() == ParamTypeEnum.HANDLE) {
				SpecialHandleConfig specialHandleConfig = (SpecialHandleConfig) paramAnalysis.getValue();
				rowKeyAnalysis(specialHandleConfig.getParameters(), combinationMapCache);
			}
		}
	}

	private void initColumns() {
		List<Column> columnList = this.getColumnList();
		for (Column column : columnList) {
			String srcColumnName = column.getSrcColumnName();
			String dstColumnName = column.getDstColumnName();
			initColumn(dstColumnName, srcColumnName);
		}
	}

	private void initColumn(String dstColumnName, String srcColumnName) {
		Parameter paramAnalysis = ParamAnalysis.paramAnalysis(srcColumnName);
		ParamTypeEnum type = paramAnalysis.getType();
		Object value = paramAnalysis.getValue();
		if (type == ParamTypeEnum.HANDLE) {
			SpecialHandleConfig specialHandle = (SpecialHandleConfig) value;
			List<Object> parameters = specialHandle.getParameters();

			if (parameters != null && !parameters.isEmpty())
				for (Object param : parameters)
					initColumn(dstColumnName, param.toString());

		} else if (type == ParamTypeEnum.VARIABLE) {
			if(hasTableAlias((String) value)){
				// columnList里面依赖的目标列
				addCache(sourceTableAliasRelyTargetColumns, getTableByAliasByColumn((String) value), dstColumnName);
				// columnList里面依赖的源列
				addCache(sourceTableAliasRelySourceColumns, getTableByAliasByColumn((String) value), getColumnName((String) value));

				this.getColumnByDstColName(dstColumnName).addColRely(getTableByAliasByColumn((String) value), getColumnName((String) value));
			}else{
				//在combinationMap中出现的字段
				CombinationMap item = this.combinationColMap.get((String)value);
				if(item != null){
					SpecialHandleConfig specialHandle = item.getSpecialHandle();
					List<Object> parameters = specialHandle.getParameters();

					if (parameters != null && !parameters.isEmpty())
						for (Object param : parameters)
							initColumn(dstColumnName, param.toString());
				}
			}
		}
	}

	/**
	 * 初始化relation和where里面的过滤条件
	 */
	private void initFilter() {
		List<Relation> relations = this.getRelations();
		for (Relation relation : relations) {
			initConditionCol(relation.getRelationType(), relation.getFilter());
			initConditionCol(relation.getRelationType(), relation.getOn());
		}

		Condition where = this.getWhere();
		initConditionCol(JoinTypeEnum.INNER, where);
	}

	private void initConditionCol(JoinTypeEnum joinType, Condition filter) {
		//DAV提交请勿覆盖
		if (filter==null) {
			return;
		}
		List<ConditionContext> conditionList = filter.getConditionList();
		//DAV提交请勿覆盖
		if (conditionList == null) {
			return;
		}

		for (ConditionContext conditionContext : conditionList) {
			Condition childCondition = conditionContext.getChildCondition();
			if (childCondition != null)
				initConditionCol(joinType, childCondition);
			else {
				SimpleConditionContext simpleConditionContext = conditionContext.getSimpleConditionContext();
				if (simpleConditionContext == null)
					throw new RuntimeException(getTableKey() + "配置的condition错误!");
				Parameter leftConditionParam = simpleConditionContext.getLeftConditionParam();
				Parameter rightConditionParam = simpleConditionContext.getRightConditionParam();
				if (leftConditionParam.getType() == ParamTypeEnum.VARIABLE)
					addCache(joinType, (String)leftConditionParam.getValue());

				if (rightConditionParam.getType() == ParamTypeEnum.VARIABLE)
					addCache(joinType, (String) rightConditionParam.getValue());
			}
		}
	}

	public void addCache(JoinTypeEnum joinType, String leftValue) {
		if (hasTableAlias(leftValue))
			if (joinType == JoinTypeEnum.INNER)
				addCache(targetTableStrongConditionRely, getTableByAliasByColumn(leftValue), getColumnName(leftValue));
			else
				addCache(sourceTableAliasRelySourceColumns, getTableByAliasByColumn(leftValue), getColumnName(leftValue));
	}

	private void addCache(Map<String, Set<String>> cacheMap, String srcColumnTableAlias, String columnName) {
		Set<String> set = cacheMap.get(srcColumnTableAlias);
		if (set == null) {
			set = new HashSet<>();
			cacheMap.put(srcColumnTableAlias, set);
		}
		set.add(columnName);
	}


	/**
	 * 通过源表表名获取所依赖的所有列名
	 *
	 * @param sourceAlias 源表别名

	 * @return
	 */
	public Set<String> getSourceAliasRelyTargetColumns(String sourceAlias) {
		return sourceTableAliasRelyTargetColumns.get(sourceAlias);
	}

	/**
	 * 通过源表表名获取rowKey组成字段
	 *
	 * @param sourceAliasTableName 源表别名
	 * @return
	 */
	public Set<String> getTargetTableRowKeyRelyAlias(String sourceAliasTableName) {
		return targetTableRowKeyRely.get(sourceAliasTableName);
	}

	/**
	 * 通过源表表名获取所依赖的所有列名
	 *
	 * @param sourceAlias
	 *            源表别名
	 * @return
	 */
	public Set<String> getSourceAliasRelySourceColumns(String sourceAlias) {
		return sourceTableAliasRelySourceColumns.get(sourceAlias);
	}

	public Set<String> getTargetTableStrongConditionRely(String sourceAlias){
		return this.targetTableStrongConditionRely.get(sourceAlias);
	}

	// 不做容错
	private String getTableByAliasByColumn(String column) {
		return column.split(Constants.ALIAS_TABLE_SEG_SYMBOL)[0];
	}

	// 不做容错
	private String getColumnName(String column) {
		return column.split(Constants.ALIAS_TABLE_SEG_SYMBOL)[1];
	}

	private boolean hasTableAlias(String column) {
		return column.indexOf(SourceContants.TABLE_SEP) != -1;
	}
	/**
	 * 提取对应强关联的SourcePrimaryTable
	 * @return key;value=别名:sourcePrimaryTable
	 */
	public Map<String,SourcePrimaryTable> getInnerSourcePrimaryTableMap(){
		Map<String,SourcePrimaryTable> map=new HashMap<String,SourcePrimaryTable>();
		Set<String> priTableKeys=this.getPriTableMap().keySet();
		for(String sourceAliasName:priTableKeys){
			SourcePrimaryTable spt=this.getPriTableMap().get(sourceAliasName);
			String joinType=spt.getJoinType().toString();
			if(joinType.equals("INNER")){
				map.put(sourceAliasName,  spt);
			}
		}
		return map;
	}
	
	public Map<String,SourcePrimaryTable> getLeftSourcePrimaryTableMap(){
		Map<String,SourcePrimaryTable> map=new HashMap<String,SourcePrimaryTable>();
		Set<String> priTableKeys=this.getPriTableMap().keySet();
		for(String sourceAliasName:priTableKeys){
			SourcePrimaryTable spt=this.getPriTableMap().get(sourceAliasName);
			String joinType=spt.getJoinType().toString();
			if(joinType.equals("LEFT")||joinType.equals("RIGHT")){
				map.put(sourceAliasName,  spt);
			}
		}
		return map;
	}
	/**
	 * 根据变更的表别名及列查找需要关联的所有表
	 * @param tableAlias
	 * @param changedColNames
	 * @return
	 */
	public Set<String> getRelationTablesByTableAliasColumn(String tableAlias,String [] changedColNames){
//		TODO
		/**
		 * 1、根据别名、变更的列，找到所影响到的目标列
		 * 2、根据目标列找到目标列所依赖的所有源表及列（包括主键）
		 * 3、返回所有的源表别名
		 *
		 * 在查找关系时，如果是update，则所有的关系找完可以返回了
		 *
		 * 问题：有些update可能是insert，可能存在问题，这块先不做了
		 */
		return null;
	}
	
	public void printColumnInfo(){
		//Map<String, Column> columnMap
		if(this.columnMap==null){
			return;
		}
		Set<String> keys=this.columnMap.keySet();
		for(String key:keys){
			Column col=this.columnMap.get(key);
			PrintLogUtil.println(key+"---"+col.getSrcColumnName());
		}
	}

	public Map<String, Relation> getRelationsMap(){
		Map<String, Relation> relationMap = new HashMap<>();
		List<Relation> relationList = this.getRelations();
		for (Relation relation:relationList) {
			String alia = relation.getAlias();
			relationMap.put(alia, relation);
		}
		return relationMap;
	}
	/**
	 * 判断source别名是否出现在where条件中
	 * @param sourceAlia
	 * @return
	 */
	public boolean isWhere(String sourceAlia){
		Condition condition=this.getWhere();
		if(condition==null){
			return false;
		}
		List<ConditionContext> conditionList=condition.getConditionList();
		if(conditionList==null||conditionList.isEmpty()){
			return false;
		}
		for(ConditionContext where:conditionList){
			SimpleConditionContext simpleContext=where.getSimpleConditionContext();
			if(simpleContext==null){
				continue;
			}
			if(simpleContext.getLeftCondition().contains(sourceAlia)){
				return true;
			}
			if(simpleContext.getRightCondition().contains(sourceAlia)){
				return true;
			}
		}
		return false;
	}
	/**
	 * where 中是否包含left
	 * @return
	 */
	public boolean whereHasLeft(){
		Map<String, SourcePrimaryTable> leftSourcePrimaryTable=this.getLeftSourcePrimaryTableMap();
		if(leftSourcePrimaryTable==null||leftSourcePrimaryTable.isEmpty()){
			return false;
		}
		for(String sourceAlia:leftSourcePrimaryTable.keySet()){
			boolean isWhere=this.isWhere(sourceAlia);
			if(isWhere){
				return true;
			}
		}
		return false;
	}
	/**
	 * 提取where中包含left的场景
	 * @return
	 */
	public Set<String> getWhereHasLeftAlia(){
		Set<String> alias=new HashSet<String>();
		Map<String, SourcePrimaryTable> leftSourcePrimaryTable=this.getLeftSourcePrimaryTableMap();
		if(leftSourcePrimaryTable==null||leftSourcePrimaryTable.isEmpty()){
			return alias;
		}
		for(String sourceAlia:leftSourcePrimaryTable.keySet()){
			boolean isWhere=this.isWhere(sourceAlia);
			if(isWhere){
				alias.add(sourceAlia);
			}
		}
		return alias;
	}
 
	public boolean whereAndLeft(String alia){
		Set<String> alias=this.getWhereHasLeftAlia();
		if(alias.contains(alia)){
			return true;
		}
		return false;
	}
	
}
