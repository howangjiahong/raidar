package com.fulan.ods.exception.service;

import com.fulan.ods.model.SourceRecord;

import java.util.List;

/**
 * @CLASSNAME SourceExceptionServiceImpl
 * @DESCRIPTION ods异常数据处理
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/30 17:51
 * @VSERSION 1.0
 **/
public interface ISourceExceptionService {

    public void saveExceptionInfo(List<SourceRecord> sourceRecordList);

    public void cleanUpException(List<SourceRecord> sourceRecordList);
}
