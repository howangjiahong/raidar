package com.fulan.ads.addition.chain;

import com.fulan.core.base.constants.Constants;
import com.fulan.kafka.addition.chain.AbstractChainHandler;
import java.math.BigDecimal;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * @CLASSNAME AbstractFiledFilterProcessHandler
 * @DESCRIPTION 针对对外供数进行数据
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/10/26 22:28
 * @VSERSION 1.0
 **/
public abstract class AbstractFiledFilterProcessHandler extends AbstractChainHandler {
    /**
     * 过滤操作限制的表名
     */
    protected Set filterTableNameSet = new HashSet();

    @Override
    protected void handler(String topic, String tableName,String rowKey, Map<String, String> context, Map<String, Object> result) {
        if(topic.contains("_DEV")){
            topic = topic.substring(0,topic.indexOf("_DEV"));
        }
        String filterName = topic + Constants.SPLIC_TABLENAME + tableName.toUpperCase();
        if (!filterTableNameSet.contains(filterName)) {
            return;
        }
        //进行条件判定并过滤数据
        String operationType = context.get(Constants.OP_TYPE_DSG);
        boolean isFilter = filterHandler(topic, tableName,rowKey, context);
        if (isFilter == false || "D".equals(operationType)){
            operationType = "D";
        }else{
            operationType = "U";
        }
        removeHandler(topic, tableName,rowKey, context);
        String lastTableName = transforTableNameHandler(topic,tableName,rowKey, context);
        Map<String, String> transForDataMap = transforDataHandler(topic,lastTableName,rowKey, context,operationType);
        transForDataMap.put(Constants.OP_TYPE_DSG,operationType);
        result.put(Constants.TABLENAME, lastTableName);
        result.put(Constants.SEND_COLUMN_MAP, transForDataMap);
        result.put(Constants.HAS_FILTER,true);
        /**
         *针对特定条件下的数据不进行投递动作
         */
        boolean isReturn = returnEmpty(lastTableName,transForDataMap, context);
        if(isReturn){
            result.put(Constants.RETURN_EMPTY,true);
        }
    }

    /**
     * 执行过滤 判断哪些集合数据符合条件
     *
     * @param
     * @return
     */
    public abstract Boolean filterHandler(String topic, String tableName,String rowKey, Map<String, String> context);

    /**
     * 将数据集合进行转换
     *
     * @param
     * @return
     */
    public abstract  Map<String, String> transforDataHandler(String topic, String tableName,String rowKey, Map<String, String> context,String operationType);

    /**
     *将表名进行转化
     *
     * @param
     * @return
     */
    public abstract String transforTableNameHandler(String topic, String tableName,String rowKey, Map<String, String> context);
    /**
     * 将数据集合中不需要的字段移除
     *
     * @param
     * @return
     */
    public abstract void removeHandler(String topic, String tableName,String rowKey, Map<String, String> context);

    /**
     * 将D操作过滤，不投递给指定topic
     *
     * @param
     * @return
     */
    public abstract boolean returnEmpty(String lastTableName,Map<String,String> transForDataMap, Map<String, String> context);


    /**
     * String num sum
     */
    public String stringSum(String str1,String str2){

        BigDecimal num1 = new BigDecimal(str1);
        BigDecimal num2 = new BigDecimal(str2);
        String result = num1.add(num2).toString();
        return result;
    }
}

