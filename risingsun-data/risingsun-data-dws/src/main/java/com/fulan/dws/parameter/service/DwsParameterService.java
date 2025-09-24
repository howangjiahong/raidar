package com.fulan.dws.parameter.service;


import com.fulan.dws.model.SummaryRecord;
/**
 * 轻度汇总层的组合字段的提取逻辑
 * @author Administrator
 *
 */
public interface DwsParameterService {
	public String [] getParaValue(SummaryRecord summaryRecord , Object param);
}
