package com.fulan.dwd.exception.service;

import com.fulan.ods.model.SourceRecord;

import java.util.List;

/**
 * @CLASSNAME IPhysicalExceptionService
 * @DESCRIPTION 物理异常处理
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/30 18:32
 * @VSERSION 1.0
 **/
public interface IPhysicalExceptionService {

     void saveExceptionInfo(List<SourceRecord> sourceRecordList);
     void saveExceptionInfo_dws(List<SourceRecord> sourceRecordList);

     String dealJson(String json, String erroCode, String exceptionRowKey);

     boolean checkCtNum(String json,int ctNum);

     void cleanUpException(List<SourceRecord> sourceRecordList);
     public void cleanUpException_dws(List<SourceRecord> sourceRecordList);
}
