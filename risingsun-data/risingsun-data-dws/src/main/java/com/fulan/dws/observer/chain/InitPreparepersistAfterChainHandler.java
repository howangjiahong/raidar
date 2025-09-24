package com.fulan.dws.observer.chain;

import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.observer.service.GetComcodeServiceImpl;
/**
 * @CLASSNAME InitPreparepersistAfterChainHandler
 * @DESCRIPTION 汇总对象生成后进行想过的转换或者特殊处理
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/16 16:53
 * @VSERSION 1.0
 **/
public class InitPreparepersistAfterChainHandler extends AbstractChainHandler {

    private GetComcodeServiceImpl comcodeService = new GetComcodeServiceImpl();

    public InitPreparepersistAfterChainHandler(){initChain();}
    public void initChain(){
        this.linkWith(comcodeService);
    }
    @Override
    protected void handler(SummaryRecord summaryRecord) {
    }
}
