package com.fulan.ads.addition.chain;

import com.fulan.ods.addition.chain.AbstractChainHandler;

import java.util.Map;

/**
 * @CLASSNAME InitMainExceptionHandler
 * @DESCRIPTION 异常保存重投
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/5/6 13:25
 * @VSERSION 1.0
 **/
public class InitMainExceptionHandler  extends AbstractChainHandler {
    protected MainAfterExceptionHandler exceptionHandler;

    public InitMainExceptionHandler(){
        exceptionHandler = new MainAfterExceptionHandler();
        initHandlerChain();
    }

    private void initHandlerChain(){
        this.linkWith(exceptionHandler);
    }

    @Override
    protected void handler(Map<String, Object> context, Map<String, Object> result) {
    }
}
