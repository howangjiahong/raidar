package com.fulan.dwd.service.impl;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;

import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.json.enumeration.ConditionTypeEnum;
import com.fulan.dwd.json.model.CombinationMap;
import com.fulan.dwd.json.model.Condition;
import com.fulan.dwd.json.model.ConditionContext;
import com.fulan.dwd.json.model.SourcePrimaryTable;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.service.IPhysicalFallbackService;
/**
 * 物理数据层(明细数据层)回退操作的相关抽象类
 * @author Administrator
 *
 */
public abstract class AbstractPhysicalFallbackService implements IPhysicalFallbackService{
	
	private static final long serialVersionUID = -486607305258848267L;

	/**
     * 获取物理表的主键的组成字段
     * @return map<物理表表名, [names]>
     */
	protected Map<String, List<String>> getPhysicalKey(String sysCode, String tableName) {
        Map<String, List<String>> physicalKeyMap = new HashMap<String, List<String>>();
        List<TargetTableInfo> targetTableInfoList = ConfigCache.getTargetRelations(sysCode, tableName);
        for (TargetTableInfo targetTableInfo : targetTableInfoList) {
            List<String> phy_list = physicalKeyMap.get(targetTableInfo.getTargetTableName() + "_" + targetTableInfo.getOrder());
            if(phy_list==null){
                phy_list = new ArrayList<>();
            }
            Map<String, List<String>> rowkeyMap = getPhysicalKey(targetTableInfo);
            // 只拿出来源数据的字段
            for (String name : rowkeyMap.keySet()) {
                if (name.equals(sysCode + "." + tableName)) {
                    phy_list.addAll(rowkeyMap.get(name));
                }
            }
            physicalKeyMap.put(targetTableInfo.getTargetTableName() + "_" + targetTableInfo.getOrder(), phy_list);
        }
        return physicalKeyMap;
    }
	
    /**
     * 拿到物理表主键字段
     * @param targetTableInfo 物理表配置信息
     * @return  "sysCode.tableName(不是别名), col1",
     */
    protected static Map<String, List<String>> getPhysicalKey(TargetTableInfo targetTableInfo) {
        Map<String, List<String>> resultMap = new HashMap<>();
        // 所有表的配置
        Map<String, SourcePrimaryTable> primaryTableMap = targetTableInfo.getPriTableMap();
        for (String key : primaryTableMap.keySet()) {
            String sourceTable = primaryTableMap.get(key).getTableName();
            // 获得主键相关的表字段(无需递归 解析源字段)
            Set<String> set = targetTableInfo.getTargetTableRowKeyRelyAlias(key);
            if (set == null || set.isEmpty()) {
                continue;
            }
            List<String> tmp = new ArrayList<>();
            Collections.addAll(tmp, set.toArray(new String[set.size()]));
            resultMap.put(sourceTable.toUpperCase(), tmp);
        }
        return resultMap;
    }
    /**
     * 获取物理表的过滤条件的组成字段
     * @return map<物理表表名, [names]>
     */
    protected Map<String, List<String>> getPhysicalFilter(String sysCode, String tableName) {
        Map<String, List<String>> physicalFilterMap = new HashMap<>();
        List<TargetTableInfo> targetTableInfoList = ConfigCache.getTargetRelations(sysCode, tableName);
        for (TargetTableInfo targetTableInfo : targetTableInfoList) {
            List<String> phy_list = physicalFilterMap.get(targetTableInfo.getTargetTableName() + "_" + targetTableInfo.getOrder());
            if(phy_list==null){
                phy_list = new ArrayList<>();
            }
            Map<String, List<String>> filters = getPhysicalFilter(targetTableInfo);
            for (String name : filters.keySet()) {
                if (name.equals(sysCode + "." + tableName)) {
                    phy_list.addAll(filters.get(name));
                }
            }
            physicalFilterMap.put(targetTableInfo.getTargetTableName() + "." + targetTableInfo.getOrder(), phy_list);
        }
        return physicalFilterMap;
    }
    /**
     * 获取过滤字段 filter 和 where 中的字段
     * @param targetTableInfo 物理表配置
     * @return <source表表名, [相关过滤字段]>
     */
    protected static Map<String, List<String>> getPhysicalFilter(TargetTableInfo targetTableInfo) {
        Map<String, List<String>> resultMap = new HashMap<>();
        // 所有表的配置
        Map<String, SourcePrimaryTable> primaryTableMap = targetTableInfo.getPriTableMap();
        // 所有的特殊处理
        Map<String, CombinationMap> combinationMap = targetTableInfo.getCombinationColMap();
//        filter
        for (String alias : primaryTableMap.keySet()) {

            Condition filter = primaryTableMap.get(alias).getFilter();
            if (filter == null) {
                continue;
            }
            List<ConditionContext> conditions = filter.getConditionList();
            if(conditions == null){
                continue;
            }
            addFilterResultMap(resultMap, conditions,combinationMap,primaryTableMap);
        }
        // where
        Condition whereCondition = targetTableInfo.getWhere();
        if (whereCondition == null) {
            return resultMap;
        }
        List<ConditionContext> whereConditions = whereCondition.getConditionList();
        if(whereConditions ==null){
            return resultMap;
        }
        addFilterResultMap(resultMap, whereConditions,combinationMap,primaryTableMap);
        return resultMap;
    }
    /**
     * 获取filter的所有字段
     * @param resultMap 返回的结果map < source表名, 对应的filter字段 >
     * @param conditions 关联条件的配置
     * @param combinationMap 特殊handler的配置
     * @param primaryTableMap 物理表相关所有的配置
     */
    protected static void addFilterResultMap(
            Map<String, List<String>> resultMap,
            List<ConditionContext> conditions,
            Map<String, CombinationMap> combinationMap,
            Map<String, SourcePrimaryTable> primaryTableMap){
        for (ConditionContext condition : conditions) {
            if (condition.getConditionType().equals(ConditionTypeEnum.GROUP)) {
                // 分组操作
                List<ConditionContext> groupConditions = condition.getChildCondition().getConditionList();
                addFilterResultMap(resultMap, groupConditions, combinationMap, primaryTableMap);
            } else {
                // 普通
                List<String> allValues = new ArrayList<>();
                String leftValue="";
                String rightValue="";
                // 数组类型过滤
                if (condition.getSimpleConditionContext().getLeftConditionParam().getValue() instanceof String) {
                    leftValue = (String) condition.getSimpleConditionContext().getLeftConditionParam().getValue();
                }
                if (condition.getSimpleConditionContext().getRightConditionParam().getValue() instanceof String) {
                    rightValue = (String) condition.getSimpleConditionContext().getRightConditionParam().getValue();
                }
                if (combinationMap.get(leftValue) != null) {
                    allValues = getCombination(combinationMap, condition.getSimpleConditionContext().getLeftCondition());
                }
                allValues.add(leftValue);
                if (combinationMap.get(rightValue) != null) {
                    allValues = getCombination(combinationMap, condition.getSimpleConditionContext().getRightCondition());
                }
                allValues.add(rightValue);
                for (String value:allValues) {
                    String[] splitValue = value.split("\\.");
                    if(splitValue.length > 1){
                        if (primaryTableMap.get(splitValue[0]) == null) {
                            continue;
                        }
                        String sourceTableName = primaryTableMap.get(splitValue[0]).getTableName();
                        if (StringUtils.isBlank(sourceTableName)){
                            continue;
                        }
                        if(resultMap.get(sourceTableName) == null) {
                            List<String> filters = new ArrayList<>();
                            filters.add(splitValue[1]);
                            resultMap.put(sourceTableName,filters);
                        } else {
                            resultMap.get(sourceTableName).add(splitValue[1]);
                        }
                    }
                }
            }
        }
    }
    
    protected static List<String> getCombination(Map<String, CombinationMap> combinationMap, String value) {
        List<String> resultList = new ArrayList<>();
        // 类似 "$${PTY_NET_ADDR.NET_ADDRTYPE.EMAIL}" 的常量
        if (value.startsWith("$$")) {
            return resultList;
        }
        // 类似 "SYS0001" 的常量
        if (!value.startsWith("$")) {
            return resultList;
        }
        // "${agmt}" "${POLICY.id}" 这样的变量
        String newValue = value.substring(2, value.length() - 1);
        String[] splits = newValue.split("\\.");
        if (splits.length > 1) {
            resultList.add(newValue);
            return resultList;
        }
        // agmt 继续递归处理
        CombinationMap combination = combinationMap.get(newValue);
        if (combination == null) {
            return resultList;
        }
        List<Object> parameters = combination.getSpecialHandle().getParameters();
        for (Object parameter : parameters) {
            if (StringUtils.isBlank(parameter.toString())) {
                continue;
            }
            resultList.addAll(getCombination(combinationMap, parameter.toString()));
        }
        return resultList;
    }


}
