package com.fulan.dwd.observer.chain;

import com.fulan.dwd.observer.service.GetComcodeServiceImpl;
import java.util.Map;

/**
 * @CLASSNAME InitPreparepersistAfterChainHandler
 * @DESCRIPTION 待保存物理对象生成后进行相关处理
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/16 15:57
 * @VSERSION 1.0
 **/
public class InitPreparepersistAfterChainHandler  extends AbstractChainHandler {

    private GetComcodeServiceImpl getComcodeService = new GetComcodeServiceImpl();

    public InitPreparepersistAfterChainHandler(){initHandlerChain();}

    private void initHandlerChain(){
		this.linkWith(getComcodeService);
    }

    @Override
    protected void handler(Map<String, Object> context, Map<String, Object> result) {

    }
}
