package com.fulan.ods.handler.service.impl;


import com.fulan.core.base.constants.Constants;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.handler.service.ISourceSpecialHandler;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.enumeration.SpecialHandlerTypeEnum;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;
import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;
import java.util.Map;

/**
 * 枚举值转换
 * wz
 * 样例配置:
 * {
 *     "specialConfigs": [
 *       {
 *         "handlerName": "enum",
 *         "cols": [小写枚举值字段名字,可以配置多个]
 *       }
 *     ],
 *     "tableName": "CIF_CUS_INFO"
 * }
 *
 */
public class EnumHandler implements ISourceSpecialHandler {
	@Override
	public void execute(SourceTableSpecialHandlerConfig sourceTableSpecialHandlerConfig, Map<String, String> oriMap) {
		/*
		1.过滤 handler字段为空的垃圾数据
		 */
		String[] configCols = sourceTableSpecialHandlerConfig.getCols();
		if (configCols==null||configCols.length==0) {
			return ;
		}

		StringBuffer enumOutColNames=new StringBuffer();//枚举值溢出的字段名
		StringBuffer enumOutColValues=new StringBuffer();//枚举值溢出的字段值
		Map<String, Map<String, String>> map = SourceTableConfigCache.getSourceList(); //ENUM_sftp-to-hdfs.json 的转换结果
		String systemCode = oriMap.get(JsonParsingConstants.SOURCESYSTEM);
		String tableName = oriMap.get(JsonParsingConstants.TABLE);
		/*
		2.遍历所有枚举值字段 执行枚举值转换
		 */
		Arrays.stream(configCols).forEach(eunmColName -> {
			String  eunmColValBeforeTransfer= oriMap.get(eunmColName);
			Map<String, String> enumMap = map.get(systemCode + Constants.SPLIC_TOPIC + tableName + Constants.SPLIC_TOPIC + eunmColName.toUpperCase());
			//成功转换
			if (enumMap.containsKey(eunmColValBeforeTransfer)) {
				oriMap.put(eunmColName,enumMap.get(eunmColValBeforeTransfer));
				return;
			}
			//空字符不转换 返回原值
			if (StringUtils.isEmpty(eunmColValBeforeTransfer)) {
				oriMap.put(eunmColName,eunmColValBeforeTransfer);
				return;
			}
			oriMap.put(eunmColName,systemCode + Constants.PERIOD + tableName + Constants.PERIOD + eunmColName.toUpperCase() +Constants.PERIOD + eunmColValBeforeTransfer);
			//转换失败 枚举值溢出
			enumOutColNames.append(eunmColName).append(Constants.ROWKEY_DEMILITER);
			enumOutColValues.append(eunmColValBeforeTransfer).append(Constants.ROWKEY_DEMILITER);
			// TODO: 2020/8/24 此处需抛出异常 但不能影响该循环执行 在sourceRecord对抛出的异常做处理
//			SourceErrorUtil.setSourceErrorCode_continue(originalMessage,"EnumHandler", "SOURCE-ENUM-1001",null, null,
//					"errColName:" + enumOutColNames.toString()+";errColValue:"+ enumOutColValues.toString());
		});
	}


	@Override
	public String getHandlerName() {
		return SpecialHandlerTypeEnum.HANDLER_ENUM.getSpecialHandlerNameStr();
	}
}
