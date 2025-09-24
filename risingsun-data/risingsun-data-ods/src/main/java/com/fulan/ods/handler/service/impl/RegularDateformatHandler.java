package com.fulan.ods.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.handler.service.ISourceSpecialHandler;
import com.fulan.ods.source.config.enumeration.SpecialHandlerTypeEnum;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;
import org.apache.commons.lang3.StringUtils;

import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Map;

/**
 * 标准日期执行日期格式化
 * wz
 * 配置样例:
 *{
 *     "specialConfigs": [
 *       {
 *         "handlerName": "regularDateformat",
 *         "cols": [
 *           "小写的字段名字,可以配置多个"
 *         ]
 *       }
 *     ],
 *     "tableName": "大写不带系统的表名"
 * }
 */
public class RegularDateformatHandler implements ISourceSpecialHandler {
	@Override
	public String getHandlerName() {
		return SpecialHandlerTypeEnum.REGULAR_DATEFORMAT.getSpecialHandlerNameStr();
	}

	@Override
	public void execute(SourceTableSpecialHandlerConfig sourceTableSpecialHandlerConfig, Map<String, String> oriMap) {
		String[] configCols = sourceTableSpecialHandlerConfig.getCols();
		if (configCols==null||configCols.length==0) {
			return;
		}

		SimpleDateFormat simpleDateFormat = new SimpleDateFormat(DateUtil.DEFAULT_DATE_FORMAT3);
		DateUtil.setTimeZone(simpleDateFormat);
		Arrays.stream(configCols).forEach(dateColName -> {
			String dateColVal = oriMap.get(dateColName.toLowerCase());
			/*
			 1. 待日期格式化的字段的值为空,直接返回原值
			 */
			if (StringUtils.isBlank(dateColVal)) {
				oriMap.put(dateColName.toLowerCase(),dateColVal);
			}
			/*
			 * 2.将日期中的星期几进行删除
			 */
			if(StringUtil.isContainChinese(dateColVal)){
				dateColVal=dateColVal
						.replace(" 星期一","")
						.replace(" 星期二","")
						.replace(" 星期三","")
						.replace(" 星期四","")
						.replace(" 星期五","")
						.replace(" 星期六","")
						.replace(" 星期七","")
						.replace(" 星期日","")
						.replace(" 星期天","");
			}
			/*
			 * 3.将日期中的 \替换为/
			 */
			dateColVal=dateColVal.replaceAll("\\\\", "/");
			/*
			 * 4.特殊据处理
			 */
			if(dateColVal.startsWith("0000")){
				dateColVal = Constants.EMPTY_STR;
				oriMap.put(dateColName.toLowerCase(), dateColVal);
				return;
			}else if(dateColVal.startsWith("9999")){
				dateColVal = "9999-12-31 00:00:00.000";
				oriMap.put(dateColName.toLowerCase(), dateColVal);
				return;
			}
			/*
			 * 5.日期格式化 当日期不是合法格式时,返回原值
			 */
			try{
				oriMap.put(dateColName.toLowerCase(), simpleDateFormat.format(DateUtil.dateUnified(dateColVal)));
			}catch(Exception e){
				oriMap.put(dateColName.toLowerCase(), dateColVal);
			}
		});
	}

}
