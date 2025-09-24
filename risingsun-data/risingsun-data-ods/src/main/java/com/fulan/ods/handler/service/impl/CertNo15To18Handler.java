package com.fulan.ods.handler.service.impl;

import com.fulan.core.base.util.CheckIDCard;
import com.fulan.core.base.util.IDCardUtil;
import com.fulan.ods.handler.service.ISourceSpecialHandler;
import com.fulan.ods.source.config.enumeration.SpecialHandlerTypeEnum;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;
import java.util.Arrays;
import java.util.Map;

/**
 * 身份证号码执行15转18操作
 *
 * 配置样例:
 * {
 *     "specialConfigs": [
 *       {
 *         "handlerName": "certno15to18",
 *         "cols": [
 *           "小写证件号码字段名字"
 *         ]
 *       }
 *     ],
 *     "tableName": "大写表名不加系统号"
 *   }
 *   wz
 */
public class CertNo15To18Handler implements ISourceSpecialHandler {
	@Override
	public void execute(SourceTableSpecialHandlerConfig sourceTableSpecialHandlerConfig, Map<String, String> oriMap) {
		/*
		1.过滤 handler字段为空的垃圾数据
		 */
		String[] configCols = sourceTableSpecialHandlerConfig.getCols();
		if (configCols==null||configCols.length==0) {
			return ;
		}
		/*
		2.遍历为所有的证件号码字段执行 15转18 操作
		 */
		Arrays.stream(configCols).forEach(certNoColumnName -> {
			String certNoValue = oriMap.get(certNoColumnName);
			if (IDCardUtil.isValid(certNoValue)) {
				oriMap.put(certNoColumnName,CheckIDCard.evaluate(certNoValue));
			}
		});
	}

	@Override
	public String getHandlerName() {
		return SpecialHandlerTypeEnum.HANDLER_CERTNO15TO18.getSpecialHandlerNameStr();
	}

}
