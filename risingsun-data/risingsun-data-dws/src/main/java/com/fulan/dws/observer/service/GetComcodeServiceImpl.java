package com.fulan.dws.observer.service;

import com.fulan.dwd.common.service.impl.GetMultiLevelComCodeHandler;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.observer.chain.AbstractChainHandler;
import java.util.Map;

/**
 * @CLASSNAME getComcodeServiceImpl
 * @DESCRIPTION 对汇总数据进行机构代码赋值
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/16 17:05
 * @VSERSION 1.0
 **/
public class GetComcodeServiceImpl extends AbstractChainHandler {
    private GetMultiLevelComCodeHandler comCodeService;

    public GetComcodeServiceImpl(){
        comCodeService = new GetMultiLevelComCodeHandler();
    }

    @Override
    protected void handler(SummaryRecord summaryRecord) {
        Map<String,String> comcodeMap =comCodeService.getComcode(summaryRecord.getTableName(),summaryRecord.getBusinessColumnMap());
        summaryRecord.getBusinessColumnMap().putAll(comcodeMap);
    }
}
