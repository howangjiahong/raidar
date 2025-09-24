package com.fulan.ods.source.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.source.service.AbstractScnGenerateService;

import org.apache.commons.lang3.StringUtils;

import scala.Tuple2;

import java.util.Map;

/**
 * 创建SCN号的规则
 * @author Administrator
 *
 */
public class ScnGenerateServiceImpl extends AbstractScnGenerateService{
	private static final long serialVersionUID = 86176736475324040L;
	public enum Type{
		/**
		 * DSG实时处理
		 */
		DSG,
		/**
		 * 历史存量数据
		 */
		HISTORY,
		/**
		 * 非DSG 其他方式的准实时
		 */
		NO_DSG_NEARREALTIME
	}
	/**
	 * 创建SCN号
	 * @param sysCode
	 * @param tableName
	 * @param oriScn
	 * @param oriSeqid
	 * @param oriPriority
	 * @param colValueMap
	 * @return
	 */
	public Tuple2<String, String> createScn(String sysCode,String tableName,
			String oriScn,String oriSeqid,String oriPriority,Map<String,String> colValueMap,String defaultTime,ScnGenerateServiceImpl.Type type) throws BusinessException{
		if(type.equals(Type.DSG)){
			return this.createScn_general(oriScn, oriSeqid, oriPriority);
		}
		if(type.equals(Type.HISTORY)){
			return this.createScn_history(sysCode, tableName, colValueMap, defaultTime);
		}
		if(type.equals(Type.NO_DSG_NEARREALTIME)){
			return this.createScn_nearRealTime_NoDsg(sysCode, tableName, colValueMap, defaultTime);
		}
		return null;
	}
	/**
	 * 标准SCN号生成的规则
	 * 优先级字段+SCN+SEQID
	 * 如果优先级字段为空设置数据为A01
	 */
	public Tuple2<String, String> createScn_general(String oriScn,String oriSeqid,String oriPriority){
		if(StringUtil.isEmpty(oriPriority)){
			oriPriority="A00";
		}
		String scn_temp = StringUtil.maskNumString(oriScn, 15);
		String seqId_temp = StringUtil.maskNumString(oriSeqid, 10);
		String scn = oriPriority+scn_temp+seqId_temp;
		return new Tuple2<String, String>(oriPriority, scn);
	}
	/**
	 * 历史存量的数据SCN号生成方式!A00+业务时间对于的时间序列
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @param colValueMap 字段值列表
	 * @param defaultTime 默认时间 可以为空
	 * @return
	 * @throws BusinessException
	 */
	private Tuple2<String, String> createScn_history(String sysCode,String tableName,Map<String,String> colValueMap,String defaultTime) throws BusinessException{
		String priority="!A00";
		String scn_temp=this.getBussniessTime(tableName, sysCode, colValueMap,defaultTime);
		scn_temp=StringUtil.maskNumString(scn_temp, 15);
		String seqId_temp = StringUtil.maskNumString("0", 10);
		String scn=priority+scn_temp+seqId_temp;
		return new Tuple2<String, String>(priority,scn);
	}
	/**
	 * 通过非DSG方式生成的 准实时的数据SCN号生成方式
	 * @param sysCode 系统号
	 * @param tableName 表名
	 * @param colValueMap 字段值列表
	 * @param defaultTime 默认时间 可以为空
	 * @return
	 * @throws BusinessException
	 */
	private Tuple2<String, String> createScn_nearRealTime_NoDsg(String sysCode,String tableName,Map<String,String> colValueMap,String defaultTime) throws BusinessException{
		String priority="!A00";
		String scn_temp=this.getBussniessTime(tableName, sysCode, colValueMap,defaultTime);
		scn_temp=StringUtil.maskNumString(scn_temp, 15);
		String seqId_temp = StringUtil.maskNumString("0", 10);
		String scn=priority+scn_temp+seqId_temp;
		return new Tuple2<String, String>(priority,scn);
	}
	/**
	 * 判断maxscn的优先级字段是否是标准格式
	 *
	 */
	public boolean judgmentMacScnPriorityIsTrue(String maxScn){
		if (StringUtils.isBlank(maxScn)) {
			return false;
		}
		String[] maxScnSplitArray = maxScn.split("\\_");
		if (maxScnSplitArray==null||maxScnSplitArray.length==0) {
			return false;
		}
		String maxScnPriority = maxScnSplitArray[0];
		if (Constants.maxScnPriorityList.contains(maxScnPriority)) {
			return true;
		}else {
			return false;
		}
	}
}
