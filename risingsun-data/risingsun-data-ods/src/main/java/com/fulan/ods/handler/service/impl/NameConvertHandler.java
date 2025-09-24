package com.fulan.ods.handler.service.impl;



import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.handler.service.ISourceSpecialHandler;
import com.fulan.ods.source.config.enumeration.SpecialHandlerTypeEnum;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;

import java.util.Arrays;
import java.util.Map;

/**
 * 姓名去空格
 * 配置样例:
 *{
 *     "specialConfigs": [
 *       {
 *         "handlerName": "nameconvert",
 *         "cols": [
 *           "小写的字段名字,可以配置多个"
 *         ]
 *       }
 *     ],
 *     "tableName": "大写不带系统号的表名"
 * }
 *wz
 */
public class NameConvertHandler implements ISourceSpecialHandler {

	@Override
	public void execute(SourceTableSpecialHandlerConfig sourceTableSpecialHandlerConfig, Map<String,String> oriMap) {

		/*
		1.过滤handler配置字段为空的垃圾数据
		 */
		String[] configCols = sourceTableSpecialHandlerConfig.getCols();
		if (configCols==null||configCols.length==0) {
			return;
		}
		/*
		2.遍历所有的姓名字段,执行去空格操作
		 */
		Arrays.stream(configCols).forEach(nameColName -> {
			String nameColValue = oriMap.get(nameColName.toLowerCase());
			oriMap.put(nameColName.toLowerCase(),StringUtil.removeAllSpace(nameColValue));
		});

	}

	@Override
	public String getHandlerName() {
		return SpecialHandlerTypeEnum.HANDLER_NAMECONVERT.getSpecialHandlerNameStr();
	}

}
