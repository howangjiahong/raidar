package com.fulan.ods.source.service;

import java.io.Serializable;
import java.text.ParseException;
import java.util.Date;
import java.util.Map;

import org.apache.commons.lang.StringUtils;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
/**
 * 创建SCN号的抽象类
 * @author Administrator
 *
 */
public abstract class AbstractScnGenerateService implements Serializable{
	/**
	 * 获取业务处理的时间
	 * @param tableName 表名
	 * @param sysCode  系统代码
	 * @param colValueMap 字段组成
	 * @param defaultTime 默认时间 可以为空，但是必须是 yyyy-MM-dd HH:mm:ss.SSS标准格式
	 * @return 如果修改时间不为空 返回修改时间，如果修改时间为空返回创建时间，如果创建时间为空 返回默认时间，如果默认时间为空返回1990-01-01 00:00:00
	 * @throws BusinessException
	 */
	public String getBussniessTime(String tableName,String sysCode,Map<String,String> colValueMap,String defaultTime) throws BusinessException{
		if(StringUtil.isEmpty(defaultTime)){
			defaultTime="631123200000";//defaultTime是19900101000000对应的时间戳631123200000(GMT+8)
		}
		else{
			defaultTime=String.valueOf(DateUtil.dateUnified(defaultTime).getTime());
		}
		if(StringUtil.isEmpty(tableName)){
			return defaultTime;
		}
		if(StringUtil.isEmpty(sysCode)){
			return defaultTime;
		}
		String oriUpdateTime = "";
		String oriCreateTime = "";
		if (StringUtils.isNotBlank(oriUpdateTime)){
			return oriUpdateTime;
		}
		if (StringUtils.isNotBlank(oriCreateTime)){
			return oriCreateTime;
		}
		
		return defaultTime;
	}
	

}
